---
title: S3 over RDMA
---

The optional `s3-rdma` backend accelerates full and single-range object reads into host memory. It uses the S3 endpoint for signed requests and receives the object bytes over RDMA. It requires a server that implements the `x-amz-rdma-token` direct-write protocol, such as an appropriately configured SeaweedFS Enterprise deployment. The data servers must be able to reach the mount host over the RDMA fabric.

### Build

On Linux amd64 or arm64, obtain the matching native `libs3rdma.so` and `s3rdma.h` from [minio-cpp's s3rdma distribution](https://github.com/minio/minio-cpp/tree/main/vendor/s3rdma), subject to its license. Use a DC-capable RDMA NIC supported by the library. Point the compiler and runtime loader at your local installation:

```sh
export CGO_CFLAGS="-I/opt/s3rdma/include"
export CGO_LDFLAGS="-L/opt/s3rdma/lib"
export LD_LIBRARY_PATH="/opt/s3rdma/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
CGO_ENABLED=1 go build -tags s3rdma -o juicefs .
```

### Use

Set the usual S3 credentials and format a test volume with an explicit HTTPS endpoint. The HTTPS connection protects the RDMA token in transit.

```sh
./juicefs format --storage s3-rdma --bucket https://s3.example.com/test-bucket \
  sqlite3://test-rdma.db test-rdma
./juicefs mount sqlite3://test-rdma.db /mnt/juicefs
```

The storage type is recorded in the volume metadata. Every client that opens the volume needs a build with this backend and an available RDMA device. The explicit backend reports a missing device when opening storage.

On an object-store read, the client uses HEAD to size the buffer and sends a conditional GET. Empty objects need no data transfer. The maximum size per read is 16 MiB. Reads fail if memory registration fails, the server declines RDMA or returns an invalid response, or the read times out. The client never retries a read as a regular S3 GET. Uploads and other operations use regular S3. The received bytes are copied out of registered memory before returning to the chunk cache.

### Select the RDMA device

The backend lets `libs3rdma` select the client device. Set `S3RDMA_DEVICE` in the
mount process environment before starting JuiceFS. If it is unset, the library
tries all devices with an active port. Run `rdma link show` on the Linux host
or inside the mount container to find the device name.

```sh
S3RDMA_DEVICE=mlx5_0 ./juicefs mount --storage s3-rdma \
  --bucket https://s3.example.com/existing-bucket \
  "$META_URL" /mnt/juicefs
```

Use the existing volume's bucket and metadata URL. To select a specific port
and GID index, use `mlx5_0:1:3` as a pattern and substitute the values for your
host. Restart the mount after changing the device selection. See the
[libs3rdma client API](https://github.com/minio/minio-cpp/blob/main/vendor/s3rdma/include/s3rdma.h#L183-L204)
for IP address and multiple-device selectors.

The selector applies to the RDMA data path. S3 HTTPS requests use the system's
normal routing, and the object server must be able to reach the selected
client device over the RDMA fabric.

Verify a cold read using the object server's RDMA byte counters or logs and compare the file contents with a regular S3 read. A successful mount or cache hit alone does not exercise RDMA.
