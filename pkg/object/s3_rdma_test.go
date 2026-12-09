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
	"context"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestS3RDMAGet(t *testing.T) {
	for _, tc := range []struct {
		name              string
		off, limit        int64
		badReply          bool
		serverDeclines    bool
		plainResponse     bool
		registrationFails bool
		contentLength     string
		wantError         string
		stall             bool
		cancelCaller      bool
		want              string
	}{
		{name: "whole object", limit: -1, want: "abcdef"},
		{name: "range clamped at EOF", off: 3, limit: 6, want: "def"},
		{name: "incomplete transfer fails", limit: -1, badReply: true, want: "abcdef", wantError: "transfer returned 5 bytes, expected 6"},
		{name: "server refusal fails", limit: -1, serverDeclines: true, want: "abcdef", wantError: "S3 RDMA GET failed"},
		{name: "ordinary response is rejected", limit: -1, plainResponse: true, want: "abcdef", wantError: "did not acknowledge S3 RDMA"},
		{name: "registration failure stops after HEAD", limit: -1, registrationFails: true, wantError: "prepare S3 RDMA read"},
		{name: "empty object needs no transfer", limit: -1, contentLength: "0"},
		{name: "oversize object fails before transfer", limit: -1, contentLength: "16777217", wantError: "exceeds the 16777216-byte limit"},
		{name: "stalled transfer fails at deadline", limit: -1, stall: true, want: "abcdef"},
		{name: "caller cancellation stops the read", limit: -1, cancelCaller: true, want: "abcdef"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const payload = "abcdef"
			requests := make(chan string, 4)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("ETag", `"test-etag"`)
				switch {
				case r.Method == http.MethodHead:
					requests <- "head"
					size := tc.contentLength
					if size == "" {
						size = "6"
					}
					w.Header().Set("Content-Length", size)
					w.Header().Set("X-Amz-Meta-Crc32c", fmt.Sprint(crc32.Checksum([]byte(payload), crc32c)))
				case r.Header.Get("X-Amz-Rdma-Token") == "test-token":
					requests <- "rdma"
					if !strings.Contains(r.Header.Get("Authorization"), "x-amz-rdma-token") || r.Header.Get("If-Match") != `"test-etag"` {
						t.Error("RDMA request is missing signed token or ETag precondition")
					}
					if tc.cancelCaller {
						cancel()
						return
					}
					if tc.stall {
						<-r.Context().Done()
						return
					}
					if tc.serverDeclines {
						w.WriteHeader(http.StatusNotImplemented)
						return
					}
					if tc.plainResponse {
						fmt.Fprint(w, payload)
						return
					}
					w.Header().Set("Content-Length", "0")
					size := len(tc.want)
					if tc.badReply {
						size--
					}
					w.Header().Set("X-Amz-Rdma-Bytes-Transferred", fmt.Sprint(size))
					if tc.off > 0 {
						if r.Header.Get("Range") != "bytes=3-5" {
							t.Errorf("unexpected range %q", r.Header.Get("Range"))
						}
						w.Header().Set("Content-Range", "bytes 3-5/6")
						w.Header().Set("X-Amz-Rdma-Reply", "206")
						w.WriteHeader(http.StatusPartialContent)
					} else {
						w.Header().Set("X-Amz-Rdma-Reply", "200")
					}
				default:
					requests <- "http"
					fmt.Fprint(w, payload)
				}
			}))
			defer server.Close()

			oldHTTPClient := httpClient
			httpClient = server.Client()
			t.Cleanup(func() { httpClient = oldHTTPClient })
			rdma, err := newS3RDMAStorage(server.URL+"/test-bucket", "test", "test", "")
			require.NoError(t, err)
			releasedSignal := make(chan struct{})
			rdma.register = func(size int) ([]byte, string, func(), error) {
				if tc.contentLength != "" {
					t.Error("unexpected memory registration")
				}
				if tc.registrationFails {
					return nil, "", nil, fmt.Errorf("mock memory registration failed")
				}
				if size != len(tc.want) {
					return nil, "", nil, fmt.Errorf("unexpected registration size %d", size)
				}
				registered := []byte(tc.want)
				return registered, "test-token", func() {
					clear(registered)
					close(releasedSignal)
				}, nil
			}
			body, err := rdma.Get(ctx, "chunk", tc.off, tc.limit)
			switch {
			case tc.cancelCaller:
				require.ErrorIs(t, err, context.Canceled)
			case tc.stall:
				require.ErrorIs(t, err, context.DeadlineExceeded)
			case tc.wantError != "":
				require.ErrorContains(t, err, tc.wantError)
			default:
				require.NoError(t, err)
				defer body.Close()
				data, err := io.ReadAll(body)
				require.NoError(t, err)
				require.Equal(t, tc.want, string(data))
			}
			want := []string{"head"}
			if !tc.registrationFails && tc.contentLength == "" {
				select {
				case <-releasedSignal:
				default:
					t.Fatal("RDMA buffer was not released")
				}
				want = append(want, "rdma")
			}
			for _, wantRequest := range want {
				select {
				case got := <-requests:
					require.Equal(t, wantRequest, got)
				default:
					t.Fatalf("missing request %q", wantRequest)
				}
			}
			require.Empty(t, requests)
		})
	}
}

func TestS3RDMARequiresHTTPS(t *testing.T) {
	for _, endpoint := range []string{"http://s3.example.com/bucket", "s3.example.com/bucket"} {
		_, err := newS3RDMAStorage(endpoint, "test", "test", "")
		require.ErrorContains(t, err, "requires an explicit https:// endpoint")
	}
	req, err := http.NewRequest(http.MethodGet, "http://s3.example.com/bucket/key", nil)
	require.NoError(t, err)
	_, err = (&s3RDMAHTTPClient{}).Do(req)
	require.ErrorContains(t, err, "refusing to send an S3 RDMA token over plaintext")
}
