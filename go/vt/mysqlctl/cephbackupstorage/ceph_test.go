/*
Copyright 2026 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cephbackupstorage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	minio "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
)

const testMiB = 1024 * 1024

func newTestCephStorage(t *testing.T, handler http.HandlerFunc) *CephBackupStorage {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	endpoint := strings.TrimPrefix(srv.URL, "http://")
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV2("test-access", "test-secret", ""),
		Secure: false,
	})
	require.NoError(t, err)
	return &CephBackupStorage{_client: client}
}

func writeLocationResponse(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/xml")
	_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><LocationConstraint>us-east-1</LocationConstraint>`))
}

func writeListBucketResult(w http.ResponseWriter, bucket, prefix string, keys []string) {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>`)
	fmt.Fprintf(&b, `<Name>%s</Name><Prefix>%s</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>`, bucket, prefix)
	for _, key := range keys {
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><LastModified>2026-12-25T00:00:00.000Z</LastModified><ETag>"abc"</ETag><Size>12</Size></Contents>`, key)
	}
	b.WriteString(`</ListBucketResult>`)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = w.Write([]byte(b.String()))
}

// TestCalculatePartSize checks part size scaling and clamping.
func TestCalculatePartSize(t *testing.T) {
	const testGiB = 1024 * testMiB
	const testTiB = 1024 * testGiB

	tests := []struct {
		name     string
		filesize int64
		want     uint64
	}{
		{name: "unknown negative", filesize: -1, want: minUploadPartSize},
		{name: "zero", filesize: 0, want: singlePutThreshold},
		{name: "small file", filesize: 10 * testMiB, want: singlePutThreshold},
		{name: "just under 64MiB", filesize: minUploadPartSize - 1, want: singlePutThreshold},
		{name: "100MiB estimate", filesize: 100 * testMiB, want: minUploadPartSize},
		{name: "1TiB estimate", filesize: testTiB, want: uint64((testTiB-1)/targetUploadParts + 1)},
		{name: "clamped at 5GiB", filesize: 50 * testTiB, want: maxUploadPartSize},
		{name: "MaxInt64 estimate", filesize: math.MaxInt64, want: maxUploadPartSize},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, calculatePartSize(tt.filesize))
		})
	}
}

// TestAddFileApproximateSize checks uploads that are shorter or longer than
// the estimated filesize, including multiples of 16MiB.
func TestAddFileApproximateSize(t *testing.T) {
	tests := []struct {
		name     string
		declared int64
		actual   int64
	}{
		{name: "100MiB declared, 40MiB actual", declared: 100 * testMiB, actual: 40 * testMiB},
		{name: "100MiB declared, 103MiB actual", declared: 100 * testMiB, actual: 103 * testMiB},
		{name: "128MiB declared, 130MiB actual", declared: 128 * testMiB, actual: 130 * testMiB},
		{name: "10MiB declared, 5MiB actual", declared: 10 * testMiB, actual: 5 * testMiB},
		{name: "10MiB declared, 6MiB actual", declared: 10 * testMiB, actual: 6 * testMiB},
	}

	chunk := make([]byte, testMiB)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				mu             sync.Mutex
				partSizes      = map[int]int64{}
				completedBytes int64
				completed      bool
				singlePut      bool
				gotHash        = sha256.New()
			)

			bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				switch {
				case r.Method == http.MethodGet && q.Has("location"):
					writeLocationResponse(w)
				case r.Method == http.MethodPost && q.Has("uploads"):
					w.Header().Set("Content-Type", "application/xml")
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>keyspace</Bucket><Key>keyspace/0/backup1/data</Key><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>`))
				case r.Method == http.MethodPut && !q.Has("partNumber"):
					mu.Lock()
					n, err := io.Copy(gotHash, r.Body)
					completedBytes = n
					completed = true
					singlePut = true
					mu.Unlock()
					if err != nil {
						http.Error(w, err.Error(), http.StatusInternalServerError)
						return
					}
					w.Header().Set("ETag", `"single"`)
					w.WriteHeader(http.StatusOK)
				case r.Method == http.MethodPut && q.Has("partNumber"):
					partNum, err := strconv.Atoi(q.Get("partNumber"))
					if err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					mu.Lock()
					expectedPart := len(partSizes) + 1
					n, err := io.Copy(gotHash, r.Body)
					if err == nil && partNum == expectedPart {
						partSizes[partNum] = n
					}
					mu.Unlock()
					if err != nil {
						http.Error(w, err.Error(), http.StatusInternalServerError)
						return
					}
					if partNum != expectedPart {
						http.Error(w, fmt.Sprintf("unexpected part order: got %d, want %d", partNum, expectedPart), http.StatusBadRequest)
						return
					}
					w.Header().Set("ETag", fmt.Sprintf(`"part-%d"`, partNum))
					w.WriteHeader(http.StatusOK)
				case r.Method == http.MethodPost && q.Has("uploadId"):
					var req struct {
						Parts []struct {
							PartNumber int `xml:"PartNumber"`
						} `xml:"Part"`
					}
					if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					mu.Lock()
					var total int64
					for _, p := range req.Parts {
						total += partSizes[p.PartNumber]
					}
					completedBytes = total
					completed = true
					mu.Unlock()
					w.Header().Set("Content-Type", "application/xml")
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Bucket>keyspace</Bucket><Key>keyspace/0/backup1/data</Key><ETag>"done"</ETag></CompleteMultipartUploadResult>`))
				case r.Method == http.MethodDelete && q.Has("uploadId"):
					w.WriteHeader(http.StatusNoContent)
				default:
					http.Error(w, "unexpected request: "+r.Method+" "+r.URL.String(), http.StatusInternalServerError)
				}
			})

			bh := &CephBackupHandle{
				client: bs._client,
				bs:     bs,
				dir:    "keyspace/0",
				name:   "backup1",
			}

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			wc, err := bh.AddFile(ctx, "data", tt.declared)
			require.NoError(t, err)
			stop := context.AfterFunc(ctx, func() {
				if pw, ok := wc.(*io.PipeWriter); ok {
					_ = pw.CloseWithError(ctx.Err())
				} else {
					_ = wc.Close()
				}
			})
			defer stop()

			wantHash := sha256.New()
			remaining := tt.actual
			var mibIdx byte
			for remaining > 0 {
				toWrite := min(remaining, int64(len(chunk)))
				for i := range chunk[:toWrite] {
					chunk[i] = mibIdx + byte(i%251)
				}
				n, writeErr := wc.Write(chunk[:toWrite])
				require.NoError(t, writeErr)
				_, _ = wantHash.Write(chunk[:n])
				remaining -= int64(n)
				mibIdx++
			}
			require.NoError(t, wc.Close())
			require.NoError(t, bh.EndBackup(ctx))

			mu.Lock()
			assert.True(t, completed)
			assert.Equal(t, tt.actual, completedBytes)
			assert.Equal(t, tt.actual <= singlePutThreshold, singlePut)
			if !singlePut {
				wantPart := int64(minUploadPartSize)
				if tt.declared < minUploadPartSize {
					wantPart = singlePutThreshold
				}
				assert.Equal(t, min(tt.actual, wantPart), partSizes[1])
				if tt.declared < minUploadPartSize && tt.actual > wantPart {
					assert.Equal(t, tt.actual-wantPart, partSizes[2])
				}
			}
			assert.Equal(t, wantHash.Sum(nil), gotHash.Sum(nil))
			mu.Unlock()
		})
	}
}

// TestAddFileCloseWaitsForSmallUpload checks that Close() waits for small
// uploads (<64MiB) so callers bound in-flight buffers, and does not wait for
// estimates of 64MiB or more.
func TestAddFileCloseWaitsForSmallUpload(t *testing.T) {
	tests := []struct {
		name         string
		declared     int64
		actual       int64
		holdComplete bool
		waitClose    bool
	}{
		{name: "single-PUT 1MiB", declared: testMiB, actual: testMiB, waitClose: true},
		{name: "multipart 6MiB", declared: 6 * testMiB, actual: 6 * testMiB, holdComplete: true, waitClose: true},
		{name: "large estimate 64MiB writing 1MiB", declared: minUploadPartSize, actual: testMiB, waitClose: false},
		{name: "unknown size writing 1MiB", declared: backupstorage.FileSizeUnknown, actual: testMiB, waitClose: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uploadHeld := make(chan struct{})
			releaseUpload := make(chan struct{})
			var heldOnce, releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseUpload) }) }
			defer release()

			waitForRelease := func(r *http.Request) bool {
				heldOnce.Do(func() { close(uploadHeld) })
				select {
				case <-releaseUpload:
					return true
				case <-r.Context().Done():
					return false
				case <-t.Context().Done():
					return false
				}
			}

			bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Query().Has("location") {
					writeLocationResponse(w)
					return
				}
				if r.Method == http.MethodPost && r.URL.Query().Has("uploads") {
					w.Header().Set("Content-Type", "application/xml")
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>keyspace</Bucket><Key>keyspace/0/backup1/data</Key><UploadId>test-upload</UploadId></InitiateMultipartUploadResult>`))
					return
				}
				if r.Method == http.MethodPut {
					_, _ = io.Copy(io.Discard, r.Body)
					if !tt.holdComplete && !waitForRelease(r) {
						return
					}
					w.Header().Set("ETag", `"etag-1"`)
					w.WriteHeader(http.StatusOK)
					return
				}
				if r.Method == http.MethodPost && r.URL.Query().Has("uploadId") {
					if tt.holdComplete && !waitForRelease(r) {
						return
					}
					w.Header().Set("Content-Type", "application/xml")
					_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Bucket>keyspace</Bucket><Key>keyspace/0/backup1/data</Key><ETag>"done"</ETag></CompleteMultipartUploadResult>`))
					return
				}
				http.Error(w, "unexpected request", http.StatusInternalServerError)
			})
			bh := &CephBackupHandle{client: bs._client, bs: bs, dir: "keyspace/0", name: "backup1"}

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			wc, err := bh.AddFile(ctx, "data", tt.declared)
			require.NoError(t, err)

			_, err = wc.Write(make([]byte, tt.actual))
			require.NoError(t, err)

			closed := make(chan struct{})
			var closeErr error
			go func() {
				defer close(closed)
				closeErr = wc.Close()
			}()

			select {
			case <-uploadHeld:
			case <-ctx.Done():
				t.Fatal("timed out waiting for server to hold upload")
			}

			if tt.waitClose {
				assert.Never(t, func() bool {
					select {
					case <-closed:
						return true
					default:
						return false
					}
				}, 100*time.Millisecond, 10*time.Millisecond, "Close() returned before in-flight upload finished")
			} else {
				select {
				case <-closed:
					require.NoError(t, closeErr)
				case <-ctx.Done():
					t.Fatal("Close() waited for large-estimate upload to finish")
				}
			}

			release()

			select {
			case <-closed:
			case <-ctx.Done():
				t.Fatal("timed out waiting for Close() after releasing upload")
			}
			require.NoError(t, closeErr)
			require.NoError(t, bh.EndBackup(ctx))
		})
	}
}

// TestAddFileSinglePutErrorReportedByEndBackup checks that a gateway error on
// a single-PUT upload is surfaced through EndBackup even though Close only
// returns the pipe error.
func TestAddFileSinglePutErrorReportedByEndBackup(t *testing.T) {
	bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Has("location") {
			writeLocationResponse(w)
			return
		}
		if r.Method == http.MethodPut {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`))
			return
		}
		http.Error(w, "unexpected request", http.StatusInternalServerError)
	})
	bh := &CephBackupHandle{client: bs._client, bs: bs, dir: "keyspace/0", name: "backup1"}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	wc, err := bh.AddFile(ctx, "data", testMiB)
	require.NoError(t, err)

	_, err = wc.Write(make([]byte, testMiB))
	require.NoError(t, err)
	require.NoError(t, wc.Close())

	err = bh.EndBackup(ctx)
	require.ErrorContains(t, err, "Access Denied")
}

// TestAddFileCancelUnblocksPrefixRead checks that canceling ctx unblocks an idle prefix read.
func TestAddFileCancelUnblocksPrefixRead(t *testing.T) {
	bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unexpected request", http.StatusInternalServerError)
	})
	bh := &CephBackupHandle{client: bs._client, bs: bs, dir: "keyspace/0", name: "backup1"}

	ctx, cancel := context.WithCancel(t.Context())
	wc, err := bh.AddFile(ctx, "data", 10*testMiB)
	require.NoError(t, err)
	t.Cleanup(func() {
		cancel()
		if pw, ok := wc.(interface{ CloseWithError(error) error }); ok {
			_ = pw.CloseWithError(context.Canceled)
			return
		}
		_ = wc.Close()
	})

	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()

	done := make(chan error, 1)
	go func() {
		// Writing one byte blocks until the prefix read has started consuming the pipe.
		if _, writeErr := wc.Write([]byte{1}); writeErr != nil {
			done <- writeErr
			return
		}
		cancel()
		done <- bh.EndBackup(ctx)
	}()

	select {
	case endErr := <-done:
		require.ErrorContains(t, endErr, context.Canceled.Error())
	case <-timer.C:
		t.Fatal("AddFile did not unblock after context cancellation")
	}
}

// TestClientUsesSigV2AndListObjectsV1 checks request signing and listing version via client().
func TestClientUsesSigV2AndListObjectsV1(t *testing.T) {
	var (
		mu      sync.Mutex
		authHdr string
		hasV2   bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("location") {
			writeLocationResponse(w)
			return
		}
		mu.Lock()
		authHdr = r.Header.Get("Authorization")
		hasV2 = r.URL.Query().Has("list-type")
		mu.Unlock()
		writeListBucketResult(w, "keyspace", "keyspace/0/", nil)
	}))
	t.Cleanup(srv.Close)

	cfgPath := filepath.Join(t.TempDir(), "ceph.json")
	cfgData, err := json.Marshal(map[string]any{
		"accessKey": "test-access",
		"secretKey": "test-secret",
		"endPoint":  strings.TrimPrefix(srv.URL, "http://"),
		"useSSL":    false,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(cfgPath, cfgData, 0o600))

	prevPath := configFilePath
	prevCfg := storageConfig
	configFilePath = cfgPath
	t.Cleanup(func() {
		configFilePath = prevPath
		storageConfig = prevCfg
	})

	bs := &CephBackupStorage{}
	_, err = bs.ListBackups(t.Context(), "keyspace/0")
	require.NoError(t, err)

	mu.Lock()
	assert.True(t, strings.HasPrefix(authHdr, "AWS test-access:"), "expected SigV2 Authorization header, got %q", authHdr)
	assert.False(t, hasV2, "expected ListObjects V1 without list-type query parameter")
	mu.Unlock()
}

// TestListBackupsErrorHandling checks that only XML NoSuchBucket returns empty.
func TestListBackupsErrorHandling(t *testing.T) {
	t.Run("XML NoSuchBucket returns empty result", func(t *testing.T) {
		bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Has("location") {
				writeLocationResponse(w)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message><BucketName>keyspace</BucketName><RequestId>req</RequestId></Error>`))
		})

		bhs, err := bs.ListBackups(t.Context(), "keyspace/0")
		require.NoError(t, err)
		assert.Empty(t, bhs)
	})

	t.Run("plain HTTP 404 returns error", func(t *testing.T) {
		bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Has("location") {
				writeLocationResponse(w)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		})

		bhs, err := bs.ListBackups(t.Context(), "keyspace/0")
		require.Error(t, err)
		assert.Nil(t, bhs)
	})

	t.Run("HTTP 403 returns error", func(t *testing.T) {
		bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Has("location") {
				writeLocationResponse(w)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message><BucketName>keyspace</BucketName><RequestId>req</RequestId></Error>`))
		})

		bhs, err := bs.ListBackups(t.Context(), "keyspace/0")
		require.Error(t, err)
		assert.Equal(t, "AccessDenied", minio.ToErrorResponse(err).Code)
		assert.Nil(t, bhs)
	})

	t.Run("canceled context returns error", func(t *testing.T) {
		bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "unexpected request", http.StatusInternalServerError)
		})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		bhs, err := bs.ListBackups(ctx, "keyspace/0")
		require.ErrorIs(t, err, context.Canceled)
		assert.Nil(t, bhs)
	})
}

// TestAbortBackupCanceledContext checks detached retry on cancellation.
func TestAbortBackupCanceledContext(t *testing.T) {
	manifestKey := objName("keyspace/0", "backup1", backupstorage.ManifestFileName)
	payloadKey := objName("keyspace/0", "backup1", "001")

	t.Run("already canceled context still deletes objects", func(t *testing.T) {
		var (
			mu      sync.Mutex
			deleted []string
		)
		bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Query().Has("location"):
				writeLocationResponse(w)
			case r.Method == http.MethodGet:
				writeListBucketResult(w, "keyspace", "keyspace/0/backup1/", []string{payloadKey, manifestKey})
			case r.Method == http.MethodDelete:
				mu.Lock()
				deleted = append(deleted, r.URL.Path)
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			default:
				http.Error(w, "unexpected request", http.StatusInternalServerError)
			}
		})

		bh := &CephBackupHandle{client: bs._client, bs: bs, dir: "keyspace/0", name: "backup1"}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		require.NoError(t, bh.AbortBackup(ctx))
		mu.Lock()
		assert.Equal(t, []string{"/keyspace/" + manifestKey, "/keyspace/" + payloadKey}, deleted)
		mu.Unlock()
	})

	t.Run("canceled mid-cleanup retries with detached context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		var (
			mu      sync.Mutex
			deleted []string
			listed  int
		)
		bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Query().Has("location"):
				writeLocationResponse(w)
			case r.Method == http.MethodGet:
				mu.Lock()
				listed++
				attempt := listed
				mu.Unlock()
				if attempt == 1 {
					writeListBucketResult(w, "keyspace", "keyspace/0/backup1/", []string{manifestKey, payloadKey})
				} else {
					writeListBucketResult(w, "keyspace", "keyspace/0/backup1/", []string{payloadKey})
				}
			case r.Method == http.MethodDelete:
				mu.Lock()
				deleted = append(deleted, r.URL.Path)
				mu.Unlock()
				if r.URL.Path == "/keyspace/"+manifestKey {
					cancel()
				}
				w.WriteHeader(http.StatusNoContent)
			default:
				http.Error(w, "unexpected request", http.StatusInternalServerError)
			}
		})

		bh := &CephBackupHandle{client: bs._client, bs: bs, dir: "keyspace/0", name: "backup1"}
		require.NoError(t, bh.AbortBackup(ctx))
		mu.Lock()
		assert.Equal(t, 2, listed)
		assert.Equal(t, []string{"/keyspace/" + manifestKey, "/keyspace/" + payloadKey}, deleted)
		mu.Unlock()
	})

	t.Run("non-context error is returned without retrying", func(t *testing.T) {
		var (
			mu     sync.Mutex
			listed int
		)
		bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Query().Has("location"):
				writeLocationResponse(w)
			case r.Method == http.MethodGet:
				mu.Lock()
				listed++
				mu.Unlock()
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message><BucketName>keyspace</BucketName><RequestId>req</RequestId></Error>`))
			default:
				http.Error(w, "unexpected request", http.StatusInternalServerError)
			}
		})

		bh := &CephBackupHandle{client: bs._client, bs: bs, dir: "keyspace/0", name: "backup1"}
		err := bh.AbortBackup(t.Context())
		require.Error(t, err)
		assert.Equal(t, "AccessDenied", minio.ToErrorResponse(err).Code)
		mu.Lock()
		assert.Equal(t, 1, listed)
		mu.Unlock()
	})

	t.Run("non-context error with concurrent cancellation is returned without retrying", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		sentinel := minio.ErrorResponse{Code: "AccessDenied"}
		calls := 0
		err := abortWithCleanup(ctx, func(context.Context) error {
			calls++
			cancel()
			return sentinel
		})
		require.ErrorIs(t, err, sentinel)
		assert.Equal(t, 1, calls)
	})
}

// TestRemoveBackupDeletesManifestFirst checks MANIFEST-first deletion order.
func TestRemoveBackupDeletesManifestFirst(t *testing.T) {
	manifestKey := objName("keyspace/0", "backup1", backupstorage.ManifestFileName)
	payload1 := objName("keyspace/0", "backup1", "001")
	payload2 := objName("keyspace/0", "backup1", "002")

	t.Run("deletes MANIFEST before payloads", func(t *testing.T) {
		var (
			mu      sync.Mutex
			deleted []string
		)
		bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Query().Has("location"):
				writeLocationResponse(w)
			case r.Method == http.MethodGet:
				writeListBucketResult(w, "keyspace", "keyspace/0/backup1/", []string{payload1, payload2, manifestKey})
			case r.Method == http.MethodDelete:
				mu.Lock()
				deleted = append(deleted, r.URL.Path)
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			default:
				http.Error(w, "unexpected request", http.StatusInternalServerError)
			}
		})

		require.NoError(t, bs.RemoveBackup(t.Context(), "keyspace/0", "backup1"))
		mu.Lock()
		assert.Equal(t, []string{
			"/keyspace/" + manifestKey,
			"/keyspace/" + payload1,
			"/keyspace/" + payload2,
		}, deleted)
		mu.Unlock()
	})

	t.Run("stops if MANIFEST delete fails", func(t *testing.T) {
		var (
			mu      sync.Mutex
			deleted []string
		)
		bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Query().Has("location"):
				writeLocationResponse(w)
			case r.Method == http.MethodGet:
				writeListBucketResult(w, "keyspace", "keyspace/0/backup1/", []string{payload1, manifestKey})
			case r.Method == http.MethodDelete:
				mu.Lock()
				deleted = append(deleted, r.URL.Path)
				mu.Unlock()
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message><BucketName>keyspace</BucketName><RequestId>req</RequestId></Error>`))
			default:
				http.Error(w, "unexpected request", http.StatusInternalServerError)
			}
		})

		err := bs.RemoveBackup(t.Context(), "keyspace/0", "backup1")
		require.Error(t, err)
		assert.Equal(t, "AccessDenied", minio.ToErrorResponse(err).Code)
		mu.Lock()
		assert.Equal(t, []string{"/keyspace/" + manifestKey}, deleted)
		mu.Unlock()
	})

	t.Run("canceled context returns error without deleting", func(t *testing.T) {
		var (
			mu      sync.Mutex
			deleted []string
		)
		bs := newTestCephStorage(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete {
				mu.Lock()
				deleted = append(deleted, r.URL.Path)
				mu.Unlock()
			}
			w.WriteHeader(http.StatusOK)
		})

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := bs.RemoveBackup(ctx, "keyspace/0", "backup1")
		require.ErrorIs(t, err, context.Canceled)
		mu.Lock()
		assert.Empty(t, deleted)
		mu.Unlock()
	})
}
