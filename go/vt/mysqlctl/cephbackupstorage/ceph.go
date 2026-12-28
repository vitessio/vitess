/*
Copyright 2019 The Vitess Authors.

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

// Package cephbackupstorage implements the BackupStorage interface
// for Ceph Cloud Storage.
package cephbackupstorage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	minio "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/spf13/pflag"

	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
	"vitess.io/vitess/go/vt/utils"

	"vitess.io/vitess/go/vt/log"
	errorsbackup "vitess.io/vitess/go/vt/mysqlctl/errors"
	"vitess.io/vitess/go/vt/servenv"
)

const (
	// abortBackupTimeout bounds AbortBackup cleanup after caller cancellation.
	abortBackupTimeout = 1 * time.Minute
	minUploadPartSize  = 64 * 1024 * 1024       // 64MiB
	maxUploadPartSize  = 5 * 1024 * 1024 * 1024 // 5GiB
	singlePutThreshold = 5 * 1024 * 1024        // 5MiB
	targetUploadParts  = 5000                   // 2x headroom below S3's 10,000-part limit
)

// configFilePath is where the configs/credentials for backups will be stored.
var configFilePath string

func registerFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringVar(fs, &configFilePath, "ceph-backup-storage-config", "ceph_backup_config.json",
		"Path to JSON config file for ceph backup storage.")
}

func init() {
	servenv.OnParseFor("vtbackup", registerFlags)
	servenv.OnParseFor("vtctl", registerFlags)
	servenv.OnParseFor("vtctld", registerFlags)
	servenv.OnParseFor("vttablet", registerFlags)
}

var storageConfig struct {
	AccessKey string `json:"accessKey"`
	SecretKey string `json:"secretKey"`
	EndPoint  string `json:"endPoint"`
	UseSSL    bool   `json:"useSSL"`
}

// CephBackupHandle implements BackupHandle for Ceph Cloud Storage.
type CephBackupHandle struct {
	client    *minio.Client
	bs        *CephBackupStorage
	dir       string
	name      string
	readOnly  bool
	waitGroup sync.WaitGroup
	errorsbackup.PerFileErrorRecorder
}

// Directory implements BackupHandle.
func (bh *CephBackupHandle) Directory() string {
	return bh.dir
}

// Name implements BackupHandle.
func (bh *CephBackupHandle) Name() string {
	return bh.name
}

// waitCloseWriter wraps an io.PipeWriter and waits for the upload goroutine
// in Close so concurrent uploads stay bounded by caller concurrency.
type waitCloseWriter struct {
	*io.PipeWriter
	done <-chan struct{}
}

func (w *waitCloseWriter) Close() error {
	err := w.PipeWriter.Close()
	<-w.done
	return err
}

// AddFile implements BackupHandle.
func (bh *CephBackupHandle) AddFile(ctx context.Context, filename string, filesize int64) (io.WriteCloser, error) {
	if bh.readOnly {
		return nil, errors.New("AddFile cannot be called on read-only backup")
	}
	reader, writer := io.Pipe()
	done := make(chan struct{})
	bh.waitGroup.Go(func() {
		defer close(done)
		stop := context.AfterFunc(ctx, func() {
			reader.CloseWithError(ctx.Err())
		})
		defer stop()

		// ceph bucket name is where the backups will go
		// backup handle dir field contains keyspace/shard value
		bucket := alterBucketName(bh.dir)

		// Give PutObject() the read end of the pipe.
		object := objName(bh.dir, bh.name, filename)
		var buf bytes.Buffer
		n, err := io.Copy(&buf, io.LimitReader(reader, singlePutThreshold+1))
		if err == nil {
			if n <= singlePutThreshold {
				_, err = bh.client.PutObject(ctx, bucket, object, bytes.NewReader(buf.Bytes()), n, minio.PutObjectOptions{
					ContentType: "application/octet-stream",
				})
			} else {
				// Pass -1 because filesize is only an estimate; v7 otherwise enforces exact
				// length for >=16MiB uploads. PartSize avoids v7's ~537MiB default buffer.
				stream := io.MultiReader(bytes.NewReader(buf.Bytes()), reader)
				_, err = bh.client.PutObject(ctx, bucket, object, stream, -1, minio.PutObjectOptions{
					ContentType: "application/octet-stream",
					PartSize:    calculatePartSize(filesize),
				})
			}
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, io.ErrClosedPipe) {
				err = ctxErr
			}
			// Signal the writer that an error occurred, in case it's not done writing yet.
			reader.CloseWithError(err)
			// In case the error happened after the writer finished, we need to remember it.
			bh.RecordError(filename, err)
		}
	})
	if filesize >= 0 && filesize < minUploadPartSize {
		return &waitCloseWriter{PipeWriter: writer, done: done}, nil
	}
	// Give our caller the write end of the pipe.
	return writer, nil
}

// Wait implements BackupHandle.
func (bh *CephBackupHandle) Wait() {
	bh.waitGroup.Wait()
}

// EndBackup implements BackupHandle.
func (bh *CephBackupHandle) EndBackup(ctx context.Context) error {
	if bh.readOnly {
		return errors.New("EndBackup cannot be called on read-only backup")
	}
	bh.Wait()
	// Return the saved PutObject() errors, if any.
	return bh.Error()
}

// AbortBackup implements BackupHandle.
func (bh *CephBackupHandle) AbortBackup(ctx context.Context) error {
	if bh.readOnly {
		return errors.New("AbortBackup cannot be called on read-only backup")
	}
	return abortWithCleanup(ctx, func(rmCtx context.Context) error {
		return bh.bs.RemoveBackup(rmCtx, bh.dir, bh.name)
	})
}

func abortWithCleanup(ctx context.Context, remove func(context.Context) error) error {
	if ctx.Err() == nil {
		err := remove(ctx)
		if err == nil {
			return nil
		}
		if ctxErr := ctx.Err(); ctxErr == nil || !errors.Is(err, ctxErr) {
			return err
		}
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abortBackupTimeout)
	defer cancel()
	return remove(cleanupCtx)
}

// ReadFile implements BackupHandle.
func (bh *CephBackupHandle) ReadFile(ctx context.Context, filename string) (io.ReadCloser, error) {
	if !bh.readOnly {
		return nil, errors.New("ReadFile cannot be called on read-write backup")
	}
	// ceph bucket name
	bucket := alterBucketName(bh.dir)
	object := objName(bh.dir, bh.name, filename)
	return bh.client.GetObject(ctx, bucket, object, minio.GetObjectOptions{})
}

// CephBackupStorage implements BackupStorage for Ceph Cloud Storage.
type CephBackupStorage struct {
	// client is the instance of the Ceph Cloud Storage Go client.
	// Once this field is set, it must not be written again/unset to nil.
	_client *minio.Client
	// mu guards all fields.
	mu sync.Mutex
}

// ListBackups implements BackupStorage.
func (bs *CephBackupStorage) ListBackups(ctx context.Context, dir string) ([]backupstorage.BackupHandle, error) {
	c, err := bs.client()
	if err != nil {
		return nil, err
	}
	// ceph bucket name
	bucket := alterBucketName(dir)

	// List prefixes that begin with dir (i.e. list subdirs).
	var subdirs []string
	searchPrefix := objName(dir, "")

	var listErr error
	for object := range c.ListObjects(ctx, bucket, minio.ListObjectsOptions{
		Prefix:    searchPrefix,
		Recursive: false,
		UseV1:     true,
	}) {
		if object.Err != nil {
			if listErr == nil {
				listErr = object.Err
			}
			continue
		}
		if listErr != nil {
			continue
		}
		subdir := strings.TrimPrefix(object.Key, searchPrefix)
		subdir = strings.TrimSuffix(subdir, "/")
		subdirs = append(subdirs, subdir)
	}
	if listErr != nil {
		// Only treat an explicit S3/Ceph XML NoSuchBucket error as an empty
		// backup list; minio-go synthesizes NoSuchBucket from a plain HTTP 404
		// (e.g. a proxy routing failure) with an empty XMLName.
		errResp := minio.ToErrorResponse(listErr)
		if ctx.Err() == nil && errResp.XMLName.Local == "Error" && errResp.Code == minio.NoSuchBucket {
			return nil, nil
		}
		return nil, listErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Backups must be returned in order, oldest first.
	sort.Strings(subdirs)

	result := make([]backupstorage.BackupHandle, 0, len(subdirs))
	for _, subdir := range subdirs {
		result = append(result, &CephBackupHandle{
			client:   c,
			bs:       bs,
			dir:      dir,
			name:     subdir,
			readOnly: true,
		})
	}
	return result, nil
}

// StartBackup implements BackupStorage.
func (bs *CephBackupStorage) StartBackup(ctx context.Context, dir, name string) (backupstorage.BackupHandle, error) {
	c, err := bs.client()
	if err != nil {
		return nil, err
	}
	// ceph bucket name
	bucket := alterBucketName(dir)

	found, err := c.BucketExists(ctx, bucket)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
			return nil, ctxErr
		}
		log.Info("Error from BucketExists, quitting", slog.String("bucket", bucket))
		return nil, errors.New("Error checking whether bucket exists: " + bucket)
	}
	if !found {
		log.Info("Bucket doesn't exist, creating new bucket with the required name", slog.String("bucket", bucket))
		err = c.MakeBucket(ctx, bucket, minio.MakeBucketOptions{})
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
				return nil, ctxErr
			}
			log.Info("Error creating Bucket, quitting", slog.String("bucket", bucket))
			return nil, errors.New("Error creating new bucket: " + bucket)
		}
	}

	return &CephBackupHandle{
		client:   c,
		bs:       bs,
		dir:      dir,
		name:     name,
		readOnly: false,
	}, nil
}

// RemoveBackup implements BackupStorage.
func (bs *CephBackupStorage) RemoveBackup(ctx context.Context, dir, name string) error {
	c, err := bs.client()
	if err != nil {
		return err
	}
	// ceph bucket name
	bucket := alterBucketName(dir)

	fullName := objName(dir, name, "")
	manifestKey := objName(dir, name, backupstorage.ManifestFileName)
	var manifestFound bool
	var arr []string
	var listErr error
	for object := range c.ListObjects(ctx, bucket, minio.ListObjectsOptions{
		Prefix:    fullName,
		Recursive: true,
		UseV1:     true,
	}) {
		if object.Err != nil {
			if listErr == nil {
				listErr = object.Err
			}
			continue
		}
		if listErr != nil {
			continue
		}
		if object.Key == manifestKey {
			manifestFound = true
			continue
		}
		arr = append(arr, object.Key)
	}
	if listErr != nil {
		return listErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Delete MANIFEST first so a canceled or partially failed removal cannot
	// leave an incomplete backup selectable by FindBackupToRestore.
	if manifestFound {
		if err = c.RemoveObject(ctx, bucket, manifestKey, minio.RemoveObjectOptions{}); err != nil {
			return err
		}
	}
	for _, obj := range arr {
		err = c.RemoveObject(ctx, bucket, obj, minio.RemoveObjectOptions{})
		if err != nil {
			return err
		}
	}
	return nil
}

// Close implements BackupStorage.
func (bs *CephBackupStorage) Close() error {
	bs.mu.Lock()
	defer bs.mu.Unlock()

	if bs._client != nil {
		// a new client the next time one is needed.
		bs._client = nil
	}
	return nil
}

func (bs *CephBackupStorage) WithParams(params backupstorage.Params) backupstorage.BackupStorage {
	// TODO(maxeng): return a new CephBackupStorage that uses params.
	return bs
}

// client returns the Ceph Storage client instance.
// If there isn't one yet, it tries to create one.
func (bs *CephBackupStorage) client() (*minio.Client, error) {
	bs.mu.Lock()
	defer bs.mu.Unlock()

	if bs._client == nil {
		configFile, err := os.Open(configFilePath)
		if err != nil {
			return nil, fmt.Errorf("file not present : %v", err)
		}
		defer configFile.Close()
		jsonParser := json.NewDecoder(configFile)
		if err = jsonParser.Decode(&storageConfig); err != nil {
			return nil, fmt.Errorf("error parsing the json file : %v", err)
		}

		accessKey := storageConfig.AccessKey
		secretKey := storageConfig.SecretKey
		url := storageConfig.EndPoint
		useSSL := storageConfig.UseSSL

		client, err := minio.New(url, &minio.Options{
			Creds:  credentials.NewStaticV2(accessKey, secretKey, ""),
			Secure: useSSL,
		})
		if err != nil {
			return nil, err
		}
		bs._client = client
	}
	return bs._client, nil
}

func init() {
	backupstorage.BackupStorageMap["ceph"] = &CephBackupStorage{}
}

// calculatePartSize returns 5MiB for known estimates under 64MiB so uploads
// stream earlier, and otherwise clamps ceil(filesize/5000) to [64MiB, 5GiB].
func calculatePartSize(filesize int64) uint64 {
	if filesize >= 0 && filesize < minUploadPartSize {
		return singlePutThreshold
	}
	partSize := int64(minUploadPartSize)
	if filesize > 0 {
		estimated := (filesize-1)/targetUploadParts + 1
		if estimated > partSize {
			partSize = estimated
		}
	}
	if partSize > maxUploadPartSize {
		partSize = maxUploadPartSize
	}
	return uint64(partSize)
}

// objName joins path parts into an object name.
// Unlike path.Join, it doesn't collapse ".." or strip trailing slashes.
func objName(parts ...string) string {
	return strings.Join(parts, "/")
}

// keeping in view the bucket naming conventions for ceph
// only keyspace informations is extracted and used for bucket name
func alterBucketName(dir string) string {
	bucket := strings.ToLower(dir)
	bucket = strings.Split(bucket, "/")[0]
	bucket = strings.ReplaceAll(bucket, "_", "-")
	return bucket
}
