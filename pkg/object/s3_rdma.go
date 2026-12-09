//go:build s3rdma && !nos3

/*
 * JuiceFS, Copyright 2022 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package object

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const maxS3RDMARead = 16 << 20

type s3RDMA struct {
	*s3client
	register func(size int) (buffer []byte, token string, release func(), err error)
}

func newS3RDMAStorage(endpoint, accessKey, secretKey, token string) (*s3RDMA, error) {
	uri, err := url.ParseRequestURI(endpoint)
	if err != nil || uri.Scheme != "https" || uri.Host == "" {
		return nil, fmt.Errorf("s3-rdma requires an explicit https:// endpoint")
	}
	storage, err := newS3(endpoint, accessKey, secretKey, token)
	if err != nil {
		return nil, err
	}
	return &s3RDMA{s3client: storage.(*s3client)}, nil
}

func (s *s3RDMA) String() string {
	return "s3-rdma://" + strings.TrimPrefix(s.s3client.String(), "s3://")
}

func (s *s3RDMA) Get(ctx context.Context, key string, off, limit int64, getters ...AttrGetter) (io.ReadCloser, error) {
	if off < 0 {
		return nil, fmt.Errorf("invalid S3 RDMA read offset %d", off)
	}
	head, err := s.s3.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return nil, fmt.Errorf("get object metadata for S3 RDMA: %w", err)
	}
	if head.ContentLength == nil || *head.ContentLength < 0 {
		return nil, fmt.Errorf("S3 RDMA HEAD did not return a valid content length")
	}
	objectSize := *head.ContentLength
	if objectSize == 0 && off == 0 && limit <= 0 {
		// An empty object needs no data transfer.
		attrs := ApplyGetters(getters...)
		attrs.SetStorageClass(string(head.StorageClass))
		if id, ok := middleware.GetRequestIDMetadata(head.ResultMetadata); ok {
			attrs.SetRequestID(id)
		}
		return io.NopCloser(strings.NewReader("")), nil
	}
	if off >= objectSize {
		return nil, fmt.Errorf("S3 RDMA read offset %d is outside object of size %d", off, objectSize)
	}
	if aws.ToString(head.ETag) == "" {
		return nil, fmt.Errorf("S3 RDMA HEAD did not return an ETag")
	}
	size := objectSize - off
	if limit > 0 {
		size = min(size, limit)
	}
	if size > maxS3RDMARead {
		return nil, fmt.Errorf("S3 RDMA read of %d bytes exceeds the %d-byte limit", size, maxS3RDMARead)
	}
	buffer, token, release, err := s.register(int(size))
	if err != nil {
		return nil, fmt.Errorf("prepare S3 RDMA read: %w", err)
	}
	defer release()

	input := &s3.GetObjectInput{Bucket: &s.bucket, Key: &key, IfMatch: head.ETag}
	status := http.StatusOK
	var contentRange string
	if off > 0 || limit > 0 {
		end := off + size - 1
		input.Range = aws.String(fmt.Sprintf("bytes=%d-%d", off, end))
		contentRange = fmt.Sprintf("bytes %d-%d/%d", off, end, objectSize)
		status = http.StatusPartialContent
	}
	// Keep the token on the configured endpoint and retain the protocol headers
	// that the SDK's GetObject output does not expose.
	wire := &s3RDMAHTTPClient{Client: *httpClient}
	wire.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := s.s3.GetObject(ctx, input, func(options *s3.Options) {
		options.HTTPClient = wire
		options.APIOptions = append(options.APIOptions, smithyhttp.SetHeaderValue("x-amz-rdma-token", token))
	})
	if err != nil {
		return nil, fmt.Errorf("S3 RDMA GET failed: %w", err)
	}
	defer resp.Body.Close()
	if wire.status != status || wire.header.Get("x-amz-rdma-reply") != strconv.Itoa(status) {
		return nil, fmt.Errorf("server did not acknowledge S3 RDMA transfer (HTTP status %d)", wire.status)
	}
	transferred, err := strconv.ParseInt(wire.header.Get("x-amz-rdma-bytes-transferred"), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("S3 RDMA reply did not contain a valid transfer size")
	}
	if transferred != size {
		return nil, fmt.Errorf("S3 RDMA transfer returned %d bytes, expected %d", transferred, size)
	}
	if aws.ToString(resp.ContentRange) != contentRange || aws.ToString(resp.ETag) != *head.ETag {
		return nil, fmt.Errorf("S3 RDMA reply did not match the requested range and ETag")
	}
	if aws.ToInt64(resp.ContentLength) != 0 {
		return nil, fmt.Errorf("S3 RDMA reply unexpectedly contained an HTTP body")
	}
	// Verify the control response has no payload, including chunked responses.
	var extra [1]byte
	if _, err := io.ReadFull(resp.Body, extra[:]); err != io.EOF {
		if err != nil {
			return nil, fmt.Errorf("read S3 RDMA control response: %w", err)
		}
		return nil, fmt.Errorf("S3 RDMA reply unexpectedly contained an HTTP body")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	attrs := ApplyGetters(getters...)
	if id, ok := middleware.GetRequestIDMetadata(resp.ResultMetadata); ok {
		attrs.SetRequestID(id)
	}
	attrs.SetStorageClass(string(head.StorageClass))
	attrs.SetStorageClass(string(resp.StorageClass))
	// Copy out before releasing the registered native memory.
	body := io.NopCloser(bytes.NewReader(bytes.Clone(buffer)))
	if off == 0 && limit == -1 && !s.disableChecksum {
		return verifyChecksum(body, head.Metadata[strings.ToLower(checksumAlgr)], size), nil
	}
	return body, nil
}

type s3RDMAHTTPClient struct {
	http.Client
	header http.Header
	status int
}

func (c *s3RDMAHTTPClient) Do(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		return nil, fmt.Errorf("refusing to send an S3 RDMA token over plaintext")
	}
	resp, err := c.Client.Do(req)
	if err == nil {
		c.header = resp.Header
		c.status = resp.StatusCode
	}
	return resp, err
}
