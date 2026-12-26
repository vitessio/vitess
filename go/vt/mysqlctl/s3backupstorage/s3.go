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

// Package s3backupstorage implements the BackupStorage interface for AWS S3.
//
// AWS access credentials are configured via standard AWS means, such as:
// - AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY environment variables
// - credentials file at ~/.aws/credentials
// - if running on an EC2 instance, an IAM role
// See details at http://blogs.aws.amazon.com/security/post/Tx3D6U6WSFGOK2H/A-New-and-Standardized-Way-to-Manage-Credentials-in-the-AWS-SDKs
package s3backupstorage

import (
	"bufio"
	"context"
	"crypto/md5"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	tmtypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	transport "github.com/aws/smithy-go/endpoints"
	smithymiddleware "github.com/aws/smithy-go/middleware"
	"github.com/dustin/go-humanize"
	"github.com/spf13/pflag"

	errorsbackup "vitess.io/vitess/go/vt/mysqlctl/errors"
	"vitess.io/vitess/go/vt/utils"

	"vitess.io/vitess/go/vt/log"
	stats "vitess.io/vitess/go/vt/mysqlctl/backupstats"
	"vitess.io/vitess/go/vt/mysqlctl/backupstorage"
	"vitess.io/vitess/go/vt/servenv"
)

const (
	sseCustomerPrefix = "sse_c:"
	MaxPartSize       = 1024 * 1024 * 1024 * 5 // 5GiB - limited by AWS https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html

	// maxPerFileMemory is a misconfiguration guard that caps the transfer-manager
	// buffer per open file. Actual concurrency depends on the engine and stripe
	// count, so total memory usage can exceed this × 4.
	maxPerFileMemory int64 = 1024 * 1024 * 1024 // 1 GiB
)

var (
	// AWS API region
	region string

	// AWS request retries
	retryCount int

	// AWS endpoint, defaults to amazonaws.com but appliances may use a different location
	endpoint string

	// bucket is where the backups will go.
	bucket string

	// root is a prefix added to all object names.
	root string

	// forcePath is used to ensure that the certificate and path used match the endpoint + region
	forcePath bool

	tlsSkipVerifyCert bool

	// verboseLogging provides more verbose logging of AWS actions
	requiredLogLevel string

	// sse is the server-side encryption algorithm used when storing this object in S3
	sse string

	// path component delimiter
	delimiter = "/"

	// minimum part size
	minPartSize int64 = 5 * 1024 * 1024 // 5MiB - AWS requirement

	// minimum download part size — separate from upload so the two can be configured independently
	minDownloadPartSize int64 = 5 * 1024 * 1024 // 5MiB - S3 minimum for byte-range requests

	// download part size and concurrency for parallel downloads via transfer manager
	downloadPartSize    int64 = 8 * 1024 * 1024 // 8MiB - transfer manager default
	downloadConcurrency int   = 1               // default preserves old single-stream GetObject path

	ErrPartSize = errors.New("minimum S3 part size must be between 5MiB and 5GiB")
)

func registerFlags(fs *pflag.FlagSet) {
	utils.SetFlagStringVar(fs, &region, "s3-backup-aws-region", "us-east-1", "AWS region to use.")
	utils.SetFlagIntVar(fs, &retryCount, "s3-backup-aws-retries", -1, "AWS request retries.")
	utils.SetFlagStringVar(fs, &endpoint, "s3-backup-aws-endpoint", "", "endpoint of the S3 backend (region must be provided).")
	utils.SetFlagStringVar(fs, &bucket, "s3-backup-storage-bucket", "", "S3 bucket to use for backups.")
	utils.SetFlagStringVar(fs, &root, "s3-backup-storage-root", "", "root prefix for all backup-related object names.")
	utils.SetFlagBoolVar(fs, &forcePath, "s3-backup-force-path-style", false, "force the s3 path style.")
	utils.SetFlagBoolVar(fs, &tlsSkipVerifyCert, "s3-backup-tls-skip-verify-cert", false, "skip the 'certificate is valid' check for SSL connections.")
	utils.SetFlagStringVar(fs, &requiredLogLevel, "s3-backup-log-level", "LogOff", "determine the S3 loglevel to use from LogOff, LogDebug, LogDebugWithSigning, LogDebugWithHTTPBody, LogDebugWithRequestRetries, LogDebugWithRequestErrors.")
	utils.SetFlagStringVar(fs, &sse, "s3-backup-server-side-encryption", "", "server-side encryption algorithm (e.g., AES256, aws:kms, sse_c:/path/to/key/file).")
	utils.SetFlagInt64Var(fs, &minPartSize, "s3-backup-aws-min-partsize", minPartSize, "Minimum part size to use, defaults to 5MiB but can be increased due to the dataset size.")
	utils.SetFlagInt64Var(fs, &downloadPartSize, "s3-backup-download-part-size", 8*1024*1024, "Part size in bytes for parallel S3 downloads via transfer manager.")
	utils.SetFlagIntVar(fs, &downloadConcurrency, "s3-backup-download-concurrency", 1, "Number of parallel goroutines for S3 downloads. Set > 1 to enable parallel byte-range GETs via the transfer manager (recommended: 2-10).")
}

func init() {
	servenv.OnParseFor("vtbackup", registerFlags)
	servenv.OnParseFor("vtctl", registerFlags)
	servenv.OnParseFor("vtctld", registerFlags)
	servenv.OnParseFor("vttablet", registerFlags)
}

type logNameToLogLevel map[string]aws.ClientLogMode

var logNameMap logNameToLogLevel

type endpointResolver struct {
	r        s3.EndpointResolverV2
	endpoint *string
}

func (er *endpointResolver) ResolveEndpoint(ctx context.Context, params s3.EndpointParameters) (transport.Endpoint, error) {
	params.Endpoint = er.endpoint
	return er.r.ResolveEndpoint(ctx, params)
}

func newEndpointResolver() *endpointResolver {
	return &endpointResolver{
		r:        s3.NewDefaultEndpointResolverV2(),
		endpoint: &endpoint,
	}
}

type timedS3Client struct {
	client    *s3.Client
	sendStats stats.Stats
}

func (c *timedS3Client) appendTimingOption(optFns []func(*s3.Options)) []func(*s3.Options) {
	timedOptions := make([]func(*s3.Options), 0, len(optFns)+1)
	timedOptions = append(timedOptions, optFns...)
	timedOptions = append(timedOptions, withRequestTiming(c.sendStats))
	return timedOptions
}

func (c *timedS3Client) PutObject(ctx context.Context, input *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	return c.client.PutObject(ctx, input, c.appendTimingOption(optFns)...)
}

func (c *timedS3Client) UploadPart(ctx context.Context, input *s3.UploadPartInput, optFns ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	return c.client.UploadPart(ctx, input, c.appendTimingOption(optFns)...)
}

func (c *timedS3Client) CreateMultipartUpload(ctx context.Context, input *s3.CreateMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	return c.client.CreateMultipartUpload(ctx, input, c.appendTimingOption(optFns)...)
}

func (c *timedS3Client) CompleteMultipartUpload(ctx context.Context, input *s3.CompleteMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	return c.client.CompleteMultipartUpload(ctx, input, c.appendTimingOption(optFns)...)
}

func (c *timedS3Client) AbortMultipartUpload(ctx context.Context, input *s3.AbortMultipartUploadInput, optFns ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	return c.client.AbortMultipartUpload(ctx, input, c.appendTimingOption(optFns)...)
}

func (c *timedS3Client) GetObject(ctx context.Context, input *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return c.client.GetObject(ctx, input, c.appendTimingOption(optFns)...)
}

func (c *timedS3Client) HeadObject(ctx context.Context, input *s3.HeadObjectInput, optFns ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	return c.client.HeadObject(ctx, input, c.appendTimingOption(optFns)...)
}

func (c *timedS3Client) ListObjectsV2(ctx context.Context, input *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	return c.client.ListObjectsV2(ctx, input, c.appendTimingOption(optFns)...)
}

func withRequestTiming(sendStats stats.Stats) func(*s3.Options) {
	return func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *smithymiddleware.Stack) error {
			return stack.Finalize.Add(smithymiddleware.FinalizeMiddlewareFunc("CompleteAttemptMiddleware", func(ctx context.Context, input smithymiddleware.FinalizeInput, next smithymiddleware.FinalizeHandler) (smithymiddleware.FinalizeOutput, smithymiddleware.Metadata, error) {
				start := time.Now()
				output, metadata, err := next.HandleFinalize(ctx, input)
				sendStats.TimedIncrement(time.Since(start))
				return output, metadata, err
			}), smithymiddleware.Before)
		})
	}
}

// S3BackupHandle implements the backupstorage.BackupHandle interface.
type S3BackupHandle struct {
	s3Client  *s3.Client
	bs        *S3BackupStorage
	dir       string
	name      string
	readOnly  bool
	waitGroup sync.WaitGroup
	errorsbackup.PerFileErrorRecorder
}

// Directory is part of the backupstorage.BackupHandle interface.
func (bh *S3BackupHandle) Directory() string {
	return bh.dir
}

// Name is part of the backupstorage.BackupHandle interface.
func (bh *S3BackupHandle) Name() string {
	return bh.name
}

// AddFile is part of the backupstorage.BackupHandle interface.
func (bh *S3BackupHandle) AddFile(ctx context.Context, filename string, filesize int64) (io.WriteCloser, error) {
	if bh.readOnly {
		return nil, errors.New("AddFile cannot be called on read-only backup")
	}

	partSizeBytes, err := calculateUploadPartSize(filesize)
	if err != nil {
		return nil, err
	}

	bh.bs.params.Logger.Info("Using S3 upload part size", slog.String("file_name", filename), slog.Int64("part_size_bytes", partSizeBytes))

	reader, writer := io.Pipe()
	bh.handleAddFile(ctx, filename, partSizeBytes, reader, func(err error) {
		reader.CloseWithError(err)
	})

	return writer, nil
}

func (bh *S3BackupHandle) handleAddFile(ctx context.Context, filename string, partSizeBytes int64, reader io.Reader, closer func(error)) {
	bh.waitGroup.Go(func() {
		object := objName(bh.dir, bh.name, filename)
		sendStats := bh.bs.params.Stats.Scope(stats.Operation("AWS:Request:Send"))

		tmClient := transfermanager.New(&timedS3Client{client: bh.s3Client, sendStats: sendStats}, func(o *transfermanager.Options) {
			o.PartSizeBytes = partSizeBytes
			o.MultipartUploadThreshold = partSizeBytes
		})

		// Convert ServerSideEncryption type from s3/types to transfermanager/types
		var tmSSE tmtypes.ServerSideEncryption
		if bh.bs.s3SSE.awsAlg != "" {
			tmSSE = tmtypes.ServerSideEncryption(bh.bs.s3SSE.awsAlg)
		}

		_, err := tmClient.UploadObject(ctx, &transfermanager.UploadObjectInput{
			Bucket:               &bucket,
			Key:                  &object,
			Body:                 reader,
			ServerSideEncryption: tmSSE,
			SSECustomerAlgorithm: bh.bs.s3SSE.customerAlg,
			SSECustomerKey:       bh.bs.s3SSE.customerKey,
			SSECustomerKeyMD5:    bh.bs.s3SSE.customerMd5,
		})
		if err != nil {
			closer(err)
			bh.RecordError(filename, err)
		}
	})
}

// calculateUploadPartSize is a helper to calculate the part size, taking into consideration the minimum part size
// passed in by an operator.
func calculateUploadPartSize(filesize int64) (partSizeBytes int64, err error) {
	const (
		defaultUploadPartSize = 5 * 1024 * 1024 // 5MiB
		minUploadPartSize     = 5 * 1024 * 1024 // 5MiB - S3 requirement
		maxUploadParts        = 10000           // S3 limit
	)

	// Calculate s3 upload part size using the source filesize
	partSizeBytes = defaultUploadPartSize
	if filesize > 0 {
		minimumPartSize := float64(filesize) / float64(maxUploadParts)
		// Round up to ensure large enough partsize
		calculatedPartSizeBytes := int64(math.Ceil(minimumPartSize))
		if calculatedPartSizeBytes > partSizeBytes {
			partSizeBytes = calculatedPartSizeBytes
		}
	}

	if minPartSize != 0 && partSizeBytes < minPartSize {
		if minPartSize > MaxPartSize || minPartSize < minUploadPartSize { // 5GiB and 5MiB respectively
			return 0, fmt.Errorf(
				"%w, currently set to %s",
				ErrPartSize, humanize.IBytes(uint64(minPartSize)),
			)
		}
		partSizeBytes = int64(minPartSize)
	}

	return
}

// Wait is part of the backupstorage.BackupHandle interface.
func (bh *S3BackupHandle) Wait() {
	bh.waitGroup.Wait()
}

// EndBackup is part of the backupstorage.BackupHandle interface.
func (bh *S3BackupHandle) EndBackup(ctx context.Context) error {
	if bh.readOnly {
		return errors.New("EndBackup cannot be called on read-only backup")
	}
	bh.Wait()
	return bh.Error()
}

// AbortBackup is part of the backupstorage.BackupHandle interface.
func (bh *S3BackupHandle) AbortBackup(ctx context.Context) error {
	if bh.readOnly {
		return errors.New("AbortBackup cannot be called on read-only backup")
	}
	return bh.bs.RemoveBackup(ctx, bh.dir, bh.name)
}

// ReadFile is part of the backupstorage.BackupHandle interface.
func (bh *S3BackupHandle) ReadFile(ctx context.Context, filename string) (io.ReadCloser, error) {
	if !bh.readOnly {
		return nil, errors.New("ReadFile cannot be called on read-write backup")
	}
	object := objName(bh.dir, bh.name, filename)
	sendStats := bh.bs.params.Stats.Scope(stats.Operation("AWS:Request:Send"))
	timedClient := &timedS3Client{client: bh.s3Client, sendStats: sendStats}

	// When concurrency <= 1 (the default), use a plain GetObject — no HeadObject,
	// no ranged GETs, no transfer manager overhead. Users opt into parallel
	// downloads by setting --s3-backup-download-concurrency > 1.
	if downloadConcurrency < 2 {
		out, err := timedClient.GetObject(ctx, &s3.GetObjectInput{
			Bucket:               &bucket,
			Key:                  &object,
			SSECustomerAlgorithm: bh.bs.s3SSE.customerAlg,
			SSECustomerKey:       bh.bs.s3SSE.customerKey,
			SSECustomerKeyMD5:    bh.bs.s3SSE.customerMd5,
		})
		if err != nil {
			return nil, err
		}
		return out.Body, nil
	}

	if downloadPartSize < minDownloadPartSize {
		return nil, fmt.Errorf("--s3-backup-download-part-size must be >= %d (5 MiB), got %d", minDownloadPartSize, downloadPartSize)
	}

	bufferSize, err := downloadBufferSize(downloadPartSize, downloadConcurrency)
	if err != nil {
		return nil, err
	}

	tmClient := transfermanager.New(&rangeGuardClient{timedClient}, func(o *transfermanager.Options) {
		// GetObjectRanges uses byte-range GETs sized by PartSizeBytes.
		// The default (GetObjectParts) reuses original multipart part numbers
		// and ignores PartSizeBytes entirely.
		o.GetObjectType = tmtypes.GetObjectRanges
		o.PartSizeBytes = downloadPartSize
		o.Concurrency = downloadConcurrency
		o.GetObjectBufferSize = bufferSize
	})

	readCtx, cancel := context.WithCancel(ctx)
	out, err := tmClient.GetObject(readCtx, &transfermanager.GetObjectInput{
		Bucket:               &bucket,
		Key:                  &object,
		SSECustomerAlgorithm: bh.bs.s3SSE.customerAlg,
		SSECustomerKey:       bh.bs.s3SSE.customerKey,
		SSECustomerKeyMD5:    bh.bs.s3SSE.customerMd5,
	})
	if err != nil {
		cancel()
		return nil, err
	}

	var contentLength int64 = -1
	if out.ContentLength != nil {
		contentLength = *out.ContentLength
	}
	return newDownloadReader(out.Body, cancel, contentLength), nil
}

// newDownloadReader wraps body with a bufio.Reader sized to
// min(downloadPartSize, contentLength) and a context cancel func for cleanup.
// The bufio layer coalesces small downstream reads (e.g. 4 KiB from pgzip)
// into part-sized reads, avoiding per-Read worker pool creation in the SDK's
// concurrentReader (~1.3M goroutine lifecycles per GiB without it). Close
// cancels the download context and, if the body implements io.Closer, closes
// it (needed for the zero-length object path where the SDK returns the raw S3
// response body).
func newDownloadReader(body io.Reader, cancel context.CancelFunc, contentLength int64) *downloadReader {
	bufSize := downloadPartSize
	if contentLength >= 0 && contentLength < bufSize {
		bufSize = contentLength
	}
	if bufSize < 1 {
		bufSize = 1
	}
	buffered := bufio.NewReaderSize(body, int(bufSize))
	return &downloadReader{Reader: buffered, body: body, cancel: cancel}
}

// downloadBufferSize computes the GetObjectBufferSize and validates that the
// resulting per-file memory usage stays within maxPerFileMemory. The total
// per-file allocation is the SDK's GetObjectBufferSize (partSize × concurrency)
// plus one part for the bufio.Reader that coalesces small reads.
func downloadBufferSize(partSize int64, concurrency int) (int64, error) {
	if partSize > math.MaxInt64/int64(concurrency) {
		return 0, fmt.Errorf("--s3-backup-download-part-size (%d) * --s3-backup-download-concurrency (%d) overflows int64", partSize, concurrency)
	}
	size := partSize * int64(concurrency)
	if size > math.MaxInt64-partSize {
		return 0, fmt.Errorf("--s3-backup-download-part-size (%d) * --s3-backup-download-concurrency (%d) + part size overflows int64", partSize, concurrency)
	}
	totalPerFile := size + partSize
	if totalPerFile > maxPerFileMemory {
		return 0, fmt.Errorf(
			"per-file memory (SDK buffer %s + read buffer %s = %s) exceeds limit of %s; reduce --s3-backup-download-part-size or --s3-backup-download-concurrency",
			humanize.IBytes(uint64(size)), humanize.IBytes(uint64(partSize)),
			humanize.IBytes(uint64(totalPerFile)), humanize.IBytes(uint64(maxPerFileMemory)),
		)
	}
	return size, nil
}

// downloadReader wraps a transfer-manager reader with read coalescing, context
// cancellation, and proper resource cleanup.
type downloadReader struct {
	io.Reader
	body   io.Reader
	cancel context.CancelFunc
}

func (r *downloadReader) Close() error {
	r.cancel()
	if c, ok := r.body.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// rangeGuardClient wraps an S3APIClient to detect non-compliant S3 endpoints
// that ignore Range headers and return the full object as a 200 instead of a
// 206 with Content-Range. Without this guard, the SDK's downloadChunk silently
// accepts the response, rangeRead never completes, and Read returns (0, nil)
// forever — spinning the restore with no error.
type rangeGuardClient struct {
	transfermanager.S3APIClient
}

func (c *rangeGuardClient) GetObject(ctx context.Context, input *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	out, err := c.S3APIClient.GetObject(ctx, input, optFns...)
	if err != nil {
		return out, err
	}
	if input.Range != nil && out.ContentRange == nil {
		if cl, ok := out.Body.(io.Closer); ok {
			cl.Close()
		}
		return nil, fmt.Errorf("S3 endpoint returned full object (no Content-Range) for ranged GET %q; the endpoint may not support byte-range requests", *input.Key)
	}
	return out, nil
}

var _ backupstorage.BackupHandle = (*S3BackupHandle)(nil)

type S3ServerSideEncryption struct {
	awsAlg      types.ServerSideEncryption
	customerAlg *string
	customerKey *string
	customerMd5 *string
}

func (s3ServerSideEncryption *S3ServerSideEncryption) init() error {
	s3ServerSideEncryption.reset()

	if after, ok := strings.CutPrefix(sse, sseCustomerPrefix); ok {
		sseCustomerKeyFile := after
		base64CodedKey, err := os.ReadFile(sseCustomerKeyFile)
		if err != nil {
			log.Error("Error reading the S3 SSE-C customer key file", slog.Any("error", err))
			return err
		}

		decodedKey, err := base64.StdEncoding.DecodeString(string(base64CodedKey))
		if err != nil {
			decodedKey = base64CodedKey
		}

		md5Hash := md5.Sum(decodedKey)
		s3ServerSideEncryption.customerAlg = aws.String("AES256")
		s3ServerSideEncryption.customerKey = aws.String(string(decodedKey))
		s3ServerSideEncryption.customerMd5 = aws.String(base64.StdEncoding.EncodeToString(md5Hash[:]))
	} else if sse != "" {
		s3ServerSideEncryption.awsAlg = types.ServerSideEncryption(sse)
	}
	return nil
}

func (s3ServerSideEncryption *S3ServerSideEncryption) reset() {
	s3ServerSideEncryption.awsAlg = ""
	s3ServerSideEncryption.customerAlg = nil
	s3ServerSideEncryption.customerKey = nil
	s3ServerSideEncryption.customerMd5 = nil
}

// S3BackupStorage implements the backupstorage.BackupStorage interface.
type S3BackupStorage struct {
	_client   *s3.Client
	mu        sync.Mutex
	s3SSE     S3ServerSideEncryption
	params    backupstorage.Params
	transport *http.Transport
}

func newS3BackupStorage() *S3BackupStorage {
	// This initialises a new transport based off http.DefaultTransport the first time and returns the same
	// transport on subsequent calls so connections can be reused as part of the same transport.
	tlsClientConf := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: tlsSkipVerifyCert,
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsClientConf

	return &S3BackupStorage{params: backupstorage.NoParams(), transport: transport}
}

// ListBackups is part of the backupstorage.BackupStorage interface.
func (bs *S3BackupStorage) ListBackups(ctx context.Context, dir string) ([]backupstorage.BackupHandle, error) {
	log.Info("ListBackups: [s3]", slog.String("dir", dir), slog.String("bucket", bucket))
	c, err := bs.client()
	if err != nil {
		return nil, err
	}

	var searchPrefix string
	if dir == "/" {
		searchPrefix = objName("")
	} else {
		searchPrefix = objName(dir, "")
	}
	log.Info("objName", slog.String("search_prefix", searchPrefix))

	query := &s3.ListObjectsV2Input{
		Bucket:    &bucket,
		Delimiter: &delimiter,
		Prefix:    &searchPrefix,
	}

	var subdirs []string
	for {
		objs, err := c.ListObjectsV2(ctx, query)
		if err != nil {
			return nil, err
		}
		for _, prefix := range objs.CommonPrefixes {
			subdir := strings.TrimPrefix(*prefix.Prefix, searchPrefix)
			subdir = strings.TrimSuffix(subdir, delimiter)
			subdirs = append(subdirs, subdir)
		}

		if objs.NextContinuationToken == nil {
			break
		}
		query.ContinuationToken = objs.NextContinuationToken
	}

	// Backups must be returned in order, oldest first.
	sort.Strings(subdirs)

	result := make([]backupstorage.BackupHandle, 0, len(subdirs))
	for _, subdir := range subdirs {
		result = append(result, &S3BackupHandle{
			s3Client: c,
			bs:       bs,
			dir:      dir,
			name:     subdir,
			readOnly: true,
		})
	}
	return result, nil
}

// StartBackup is part of the backupstorage.BackupStorage interface.
func (bs *S3BackupStorage) StartBackup(ctx context.Context, dir, name string) (backupstorage.BackupHandle, error) {
	log.Info("StartBackup: [s3]", slog.String("dir", dir), slog.String("backup_name", name), slog.String("bucket", bucket))
	c, err := bs.client()
	if err != nil {
		return nil, err
	}

	return &S3BackupHandle{
		s3Client: c,
		bs:       bs,
		dir:      dir,
		name:     name,
		readOnly: false,
	}, nil
}

// RemoveBackup is part of the backupstorage.BackupStorage interface.
func (bs *S3BackupStorage) RemoveBackup(ctx context.Context, dir, name string) error {
	log.Info("RemoveBackup: [s3]", slog.String("dir", dir), slog.String("backup_name", name), slog.String("bucket", bucket))

	c, err := bs.client()
	if err != nil {
		return err
	}

	path := objName(dir, name)
	query := &s3.ListObjectsV2Input{
		Bucket: &bucket,
		Prefix: &path,
	}

	for {
		objs, err := c.ListObjectsV2(ctx, query)
		if err != nil {
			return err
		}

		objIds := make([]types.ObjectIdentifier, 0, len(objs.Contents))
		for _, obj := range objs.Contents {
			objIds = append(objIds, types.ObjectIdentifier{
				Key: obj.Key,
			})
		}

		quiet := true // return less in the Delete response
		out, err := c.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: &bucket,
			Delete: &types.Delete{
				Objects: objIds,
				Quiet:   &quiet,
			},
		})
		if err != nil {
			return err
		}

		for _, objError := range out.Errors {
			return errors.New(*objError.Message)
		}

		if objs.NextContinuationToken == nil {
			break
		}

		query.ContinuationToken = objs.NextContinuationToken
	}

	return nil
}

// Close is part of the backupstorage.BackupStorage interface.
func (bs *S3BackupStorage) Close() error {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	bs._client = nil
	bs.s3SSE.reset()
	return nil
}

func (bs *S3BackupStorage) WithParams(params backupstorage.Params) backupstorage.BackupStorage {
	return &S3BackupStorage{params: params, transport: bs.transport}
}

var _ backupstorage.BackupStorage = (*S3BackupStorage)(nil)

// getLogLevel converts the string loglevel to an aws.LogLevelType
func getLogLevel() aws.ClientLogMode {
	var l aws.ClientLogMode
	if level, found := logNameMap[requiredLogLevel]; found {
		l = level // adjust as required
	}
	return l
}

// legacyRetryCost is what a retry after a non-timeout error took from the
// retry token bucket before aws-sdk-go-v2 v1.48.0 (the now deprecated
// retry.DefaultRetryCost). A retry after a timeout took 10, but the SDK no
// longer tells timeouts apart, so they now cost 5 as well.
const legacyRetryCost = 5

// withLegacyRetryBackoff keeps the retry timing and, apart from timeouts, the
// retry cost that aws-sdk-go-v2 used before v1.48.0 made Retry Behavior 2.1
// the default. Under 2.1 the first retry after a transient error, such as a
// connection reset or a 500, waits 25ms on average instead of about 1s, and
// each such retry takes 14 tokens instead of 5 from the bucket that the
// client shares across a whole backup or restore. A request that runs out of
// attempts fails its file, and with the xtrabackup engine the whole backup or
// restore, so it is worth riding out a short S3 outage.
func withLegacyRetryBackoff(o *retry.StandardOptions) {
	o.Backoff = retry.NewExponentialJitterBackoff(o.MaxBackoff)
	o.RetryCost = legacyRetryCost
}

// configureRetryer sets the retryer of the S3 client. With
// --s3-backup-aws-retries it also retries closed connection errors. Without
// it, the retry mode and max attempts come from the AWS config
// (AWS_RETRY_MODE, AWS_MAX_ATTEMPTS, ...), as they did before: the client has
// resolved the mode by the time it applies these options, and it wraps the
// retryer with the max attempts after them. This replaces whatever retryer
// the client resolved, so it also replaces one passed with
// config.WithRetryer, which Vitess does not use.
func configureRetryer(o *s3.Options) {
	if retryCount >= 0 {
		o.RetryMaxAttempts = retryCount
		o.Retryer = &ClosedConnectionRetryer{
			awsRetryer: retry.NewStandard(func(so *retry.StandardOptions) {
				so.MaxAttempts = retryCount
				withLegacyRetryBackoff(so)
			}),
		}
		return
	}

	switch o.RetryMode {
	case aws.RetryModeAdaptive:
		o.Retryer = retry.NewAdaptiveMode(func(ao *retry.AdaptiveModeOptions) {
			ao.StandardOptions = append(ao.StandardOptions, withLegacyRetryBackoff)
		})
	default:
		o.Retryer = retry.NewStandard(withLegacyRetryBackoff)
	}
}

func (bs *S3BackupStorage) client() (*s3.Client, error) {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	if bs._client == nil {
		logLevel := getLogLevel()

		httpClient := &http.Client{Transport: bs.transport}

		cfg, err := config.LoadDefaultConfig(
			context.Background(),
			config.WithRegion(region),
			config.WithClientLogMode(logLevel),
			config.WithHTTPClient(httpClient),
		)
		if err != nil {
			return nil, err
		}

		options := []func(options *s3.Options){
			func(o *s3.Options) {
				o.UsePathStyle = forcePath
			},
			configureRetryer,
		}
		if endpoint != "" {
			options = append(options, s3.WithEndpointResolverV2(newEndpointResolver()))
		}

		bs._client = s3.NewFromConfig(cfg, options...)

		if len(bucket) == 0 {
			return nil, errors.New("--s3-backup-storage-bucket required")
		}

		if _, err := bs._client.HeadBucket(context.Background(), &s3.HeadBucketInput{Bucket: &bucket}); err != nil {
			return nil, err
		}

		if err := bs.s3SSE.init(); err != nil {
			return nil, err
		}

		if downloadConcurrency < 1 {
			return nil, fmt.Errorf("--s3-backup-download-concurrency must be >= 1, got %d", downloadConcurrency)
		}
		if downloadConcurrency > 1 {
			if downloadPartSize < minDownloadPartSize {
				return nil, fmt.Errorf("--s3-backup-download-part-size must be >= %d (5 MiB), got %d", minDownloadPartSize, downloadPartSize)
			}
			if _, err := downloadBufferSize(downloadPartSize, downloadConcurrency); err != nil {
				return nil, err
			}
		}
	}
	return bs._client, nil
}

func objName(parts ...string) string {
	res := ""
	if root != "" {
		res += root + delimiter
	}
	res += strings.Join(parts, delimiter)
	return res
}

func init() {
	backupstorage.BackupStorageMap["s3"] = newS3BackupStorage()

	logNameMap = logNameToLogLevel{
		"LogOff":                     0,
		"LogDebug":                   aws.LogRequest,
		"LogDebugWithSigning":        aws.LogSigning,
		"LogDebugWithHTTPBody":       aws.LogRequestWithBody,
		"LogDebugWithRequestRetries": aws.LogRetries,
		"LogDebugWithRequestErrors":  aws.LogRequest | aws.LogRetries,
	}
}
