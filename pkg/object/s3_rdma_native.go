//go:build s3rdma && !nos3 && linux && cgo && (amd64 || arm64)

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

/*
#cgo LDFLAGS: -ls3rdma
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <s3rdma.h>

static void *alloc_rdma_buffer(size_t size) {
	void *buffer = NULL;
	if (posix_memalign(&buffer, (size_t)getpagesize(), size) != 0) {
		return NULL;
	}
	return memset(buffer, 0, size);
}
*/
import "C"

import (
	"fmt"
	"sync"
	"unsafe"
)

var s3RDMADevice = sync.OnceValues(func() (C.S3RdmaClientHandle, error) {
	var message [512]C.char
	device := C.s3rdma_client_init(nil, &message[0], C.size_t(len(message)))
	if device == nil {
		return nil, fmt.Errorf("initialize S3 RDMA device: %s", C.GoString(&message[0]))
	}
	if C.s3rdma_client_ready(device) == 0 {
		C.s3rdma_client_free(device)
		return nil, fmt.Errorf("no ready S3 RDMA device")
	}
	return device, nil
})

func newS3RDMA(endpoint, accessKey, secretKey, token string) (ObjectStorage, error) {
	storage, err := newS3RDMAStorage(endpoint, accessKey, secretKey, token)
	if err != nil {
		return nil, err
	}
	if _, err := s3RDMADevice(); err != nil {
		return nil, err
	}
	storage.register = registerS3RDMABuffer
	return storage, nil
}

func registerS3RDMABuffer(size int) ([]byte, string, func(), error) {
	device, err := s3RDMADevice()
	if err != nil {
		return nil, "", nil, err
	}
	buffer := C.alloc_rdma_buffer(C.size_t(size))
	if buffer == nil {
		return nil, "", nil, fmt.Errorf("allocate S3 RDMA receive buffer")
	}
	if C.s3rdma_client_register(device, buffer, C.size_t(size)) != 0 {
		C.free(buffer)
		return nil, "", nil, fmt.Errorf("register S3 RDMA receive buffer")
	}
	release := func() {
		if C.s3rdma_client_deregister(device, buffer) != 0 {
			logger.Error("failed to deregister S3 RDMA receive buffer")
			return
		}
		C.free(buffer)
	}

	var token *C.char
	if C.s3rdma_client_get_token(device, buffer, C.size_t(size), 0, &token) != 0 || token == nil {
		release()
		return nil, "", nil, fmt.Errorf("create S3 RDMA token")
	}
	defer C.s3rdma_client_free_token(token)
	return unsafe.Slice((*byte)(buffer), size), C.GoString(token), release, nil
}

func init() {
	Register("s3-rdma", newS3RDMA)
}
