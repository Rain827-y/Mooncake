# File-Per-Key Backend for Remote Shared Storage

## 1. Overview

A shared filesystem can retain far more KV cache data than fits in the DRAM
working set. If the Master tracks the location of every remote key, its
metadata footprint grows as the retention period increases. When the storage
system reclaims files, the Master also has to invalidate stale entries.

Mooncake Store provides `RemoteSharedKVBackend` alongside
`DistributedStorageBackend` in the Store client. Its first implementation,
`FilePerKeyBackend`, stores one file per physical key. **The Master tracks
only DRAM replicas.** Each client derives the path from the physical key and
accesses the shared filesystem directly. The filesystem determines whether
the file exists. The Master protocol stays unchanged, and the Master needs no index of
remote objects.

| Component | Responsibility |
| --- | --- |
| `Client` | Initialize the backend, route Put and Upsert requests, merge read and lookup results, and remove objects by key. |
| `RealClient` | Handle caller-provided buffers, multiple buffers per key, range operations, and layer-wise sessions. Retain object sizes or write handles for the session. |
| `RemoteSharedKVBackend` | Define synchronous and asynchronous batch operations for reads, writes, size lookups, and existence checks, plus `BatchStart`, `BatchFinish`, and `BatchRemove`. |
| `FilePerKeyBackend` | Derive paths, publish temporary files, read and write at byte offsets, look up and remove files, and schedule work across thread pools. |
| `StagingBufferPool` | Manage pinned host memory for device transfers. Allocate blocks by size, reuse them, and allow a different thread to return them. |
| Build and configuration | Build the backend and staging pool into the Store client. Select the backend with `MC_STORE_KV_BACKEND` and reuse the existing root directory setting. |

## 2. Architecture

`RemoteSharedKVBackend` accepts physical keys, data slices, and optional
byte offsets. With the file-per-key backend, a client can write files
without reserving space on the Master. Any client with access to the same
mount can read them without forwarding requests to the original writer.

```mermaid
flowchart TB
    APP["Inference framework / Store API"] --> RC["RealClient · sessions"]
    RC --> C["Client · request routing"]
    C -->|"Reserve, look up, commit DRAM"| M["Master"]
    C -->|"DRAM hit"| TE["Local copy / Transfer Engine"]
    TE <--> MEM[("Local or remote DRAM")]
    C -->|"Physical key"| KV["RemoteSharedKVBackend"]
    RC -->|"Ranges and write handles"| KV
    KV --> F["FilePerKeyBackend"]
    F -->|"POSIX file operations"| FS[("Shared filesystem")]
    C -.->|"Descriptor-based DFS"| DFS["DistributedStorageBackend"]
    DFS -..->|"Shard / Bucket"| FS
    classDef active fill:#e7f2ff,stroke:#4278ae,color:#153958
    classDef existing fill:#f3f4f6,stroke:#9099a6,color:#414955
    class KV,F active
    class DFS existing
```

The dashed lines show the existing descriptor-based DFS path. When a write
targets shared files, `Client` calls `SubmitRemoteSharedKVWrites` or writes
directly through the backend. Both paths bypass `SubmitDfsWrites`.

### 2.1 Configuration and write placement

Set these variables in each participating Store client process. All clients
must have read and write access to the same shared directory. The directory
must already exist and the path must be absolute.

```bash
export MC_STORE_KV_BACKEND=file_per_key
export MOONCAKE_DFS_ROOT_DIR=/mnt/shared/mooncake
```

`Client::InitRemoteSharedKVBackend()` reads the configuration when the
client starts. Leaving `MC_STORE_KV_BACKEND` unset or empty preserves the
existing behavior. Use the default tenant and a dedicated directory. Disable
descriptor-based DFS, shared NVMe KV, and local disk offload.

| `replica_num` | `dfs_replica_num` | Write destination | Interaction with the Master |
| ---: | ---: | --- | --- |
| 1 | 0 | DRAM only | Reserve and commit DRAM as usual. |
| 1 | 1 | DRAM and a shared file | The client sets `dfs_replica_num` to zero in the copy it sends to the Master and reserves only DRAM. |
| 0 | 1 | Shared file only | The client calls the file backend directly and skips the Master start and end calls for this write. |

These settings control **write placement**. Ordinary reads and lookups still
query the Master first, even for keys written only to files. A write to shared
storage supports one file replica and at most one DRAM replica. It cannot
also target NoF, shared NVMe KV, or `LOCAL_DISK` replicas.

### 2.2 File layout and publication

```text
digest = lowercase_hex(SHA256(physical_key))
target = root / digest[0:2] / digest[2:5] / digest

Example for a digest starting with abcde
root/
└── ab/                        First 8 bits, up to 256 directories
    └── cde/                   Next 12 bits, up to 4,096 subdirectories per parent
        ├── abcde…             Published file, named with all 64 hex digits
        └── abcde….tmp.<uuid>  Temporary file in the same directory
```

- The first five hexadecimal digits provide 20 bits of fan-out, or up to
  1,048,576 leaf directories. Writers create directories on demand.
- Each **physical key** maps to one file. Whole-object writes store raw bytes
  in `Slice` order. Layer-wise writes place bytes at caller-supplied offsets
  in the same file. The backend creates no separate `.meta` or `.idx` files.
- The writer creates a temporary file with `O_CREAT | O_EXCL`, writes and
  closes it, then publishes it with a same-directory `rename`. A new key
  becomes visible at publication. For a replacement, the old file remains
  readable until the rename.

## 3. Thread pools and staging memory

### 3.1 How I/O and copy workers share staging buffers

The diagram shows one `FilePerKeyBackend` instance when the source or
destination is device high-bandwidth memory (HBM). Solid arrows show data
flow and task handoffs. Dashed arrows show block acquisition and release.
Reads and writes each have their own `StagingBufferPool`.

```mermaid
flowchart TB
    subgraph READ["Read · file to HBM"]
        direction TB
        RF[("Shared file")] -->|"preadv"| R["File read pool × 32"]
        R -->|"IoPlan and read block"| H["H2D copy pool × 8"]
        H -->|"CopyBatch"| RH["Caller HBM"]
        R -.->|"Acquire before read"| RP["Read staging pool · 64 + 192 MiB"]
        H -.->|"Release after copy"| RP
    end
    subgraph WRITE["Write · HBM to file"]
        direction TB
        WH["Caller HBM"] -->|"CopyBatch"| D["D2H copy pool × 8"]
        D -->|"IoPlan and write block"| W["File write pool × 32"]
        W -->|"pwritev"| WF[("Temporary file")]
        D -.->|"Acquire before copy"| WP["Write staging pool · 64 + 192 MiB"]
        W -.->|"Release after write"| WP
    end
    classDef io fill:#e7f2ff,stroke:#4278ae,color:#153958
    classDef copy fill:#e4f5ef,stroke:#438776,color:#134e40
    classDef pool fill:#fff4de,stroke:#af8742,color:#694711
    style READ fill:#f7faff,stroke:#9fbcd7,color:#153958
    style WRITE fill:#f5fbf8,stroke:#9cc7b7,color:#134e40
    class R,W io
    class H,D copy
    class RP,WP pool
```

On a read, a file worker acquires a block and a host-to-device (H2D) worker
returns it. On a write, a device-to-host (D2H) worker acquires a block and a
file worker returns it. Each `IoPlan` holds a lease on its block. Moving the
plan to the next worker transfers the lease. The last owner automatically
returns the block, including on I/O or copy failure.

| Pool | Threads | Work | Staging block |
| --- | ---: | --- | --- |
| `read_pool_` | 32 | Open files, read whole objects or ranges, and submit H2D tasks for device destinations. | Acquire from the read pool. |
| `h2d_pool_` | 8 | Copy staged bytes to the destination device and complete the key. | Return to the read pool. |
| `d2h_pool_` | 8 | Copy bytes from the source device to host memory and submit file writes. | Acquire from the write pool. |
| `write_pool_` | 32 | Write and publish files, start or finish write sessions, and remove files. | Return to the write pool. |
| `query_pool_` | 16 | Check existence or size with `stat`. | None. |

Each backend instance owns **96 worker threads**. A rank process that creates
one instance has one set of pools. Instances share neither workers nor staging
memory. Lookups run independently of the two data paths because they transfer
no payload.

### 3.2 Batch scheduling and pipelining

The caller submits the entire batch at once. `DispatchAsync` enqueues
`min(worker_count, request_count)` tasks in the first pool. Each task
repeatedly claims the next key using an atomic index. As soon as a key is
ready, `SubmitNext` hands it to the second pool. H2D copies can start while
the file workers are still reading other keys.

```mermaid
sequenceDiagram
    participant P as Producer (read or D2H)
    participant S as Staging pool
    participant C as Consumer (H2D or write)
    P->>S: Acquire a block for A
    S-->>P: Block A
    P->>P: Read file A or copy A to host
    P-)C: Submit A and transfer its lease
    par Producer starts B
        P->>S: Acquire a block for B
        S-->>P: Block B
        P->>P: Read file B or copy B to host
        P-)C: Submit B
    and Consumer processes A
        C->>C: Copy A to device or write file A
        C-->>S: Return block A and wake a waiter
    end
    C->>C: Copy B to device or write file B
    C-->>S: Return block B
```

The table illustrates one possible schedule for three keys in each direction.
Work in the same column can overlap. The intervals need not have equal durations.

| Direction and pool | Interval 1 | Interval 2 | Interval 3 | Interval 4 |
| --- | --- | --- | --- | --- |
| Read · file workers | Read A | Read B | Read C | — |
| Read · H2D workers | — | A to HBM | B to HBM | C to HBM |
| Write · D2H workers | D to host | E to host | F to host | — |
| Write · file workers | — | Write D | Write E | Write F |

The two stages for each key run in order. Different keys can run in parallel,
and both directions can run concurrently. `Batch::Complete` stores each
result at its original index. The last completion fulfills the batch future.
Synchronous calls wait for that future. Asynchronous callers must keep the
request descriptors and source and destination buffers valid until completion.

### 3.3 Staging buffer allocation and reuse

Each direction has two independent arenas. An arena allocates its pinned
host memory through the device runtime on first use.

| Bytes to stage for one key | Arena | Capacity per direction | Example |
| --- | --- | --- | --- |
| Up to 1 MiB | Small | 64 MiB | 16, 27, 76, or 190 KiB |
| Over 1 MiB through 192 MiB | Large | 192 MiB | Two 88.5 MiB blocks can be in use at once. |
| Over 192 MiB | Exclusive use of the large arena | Dedicated allocation sized to the request | A 193 MiB request waits for the large arena to drain and releases its allocation after use. |

1. `IoPlan::Prepare` sums the lengths of the active slices for the key.
   A range operation needs space only for the requested bytes. Gaps between
   file offsets consume no staging memory.
2. `StagingBufferPool::Acquire` selects the arena. Once the arena has memory,
   `ClientBufferAllocator::create(base, capacity)` manages that external
   allocation. `OffsetAllocator::allocateExact` carves out contiguous blocks.
3. If the arena lacks a contiguous block because it is full or fragmented,
   one producer waits and retries as blocks return. Other producers for that
   arena queue behind it. Consumers can return blocks without acquiring the
   producer lock. Before switching devices, the arena waits for all outstanding
   blocks to return.
4. When a `Lease` is destroyed, it releases the `BufferHandle` so the allocator
   can merge adjacent free blocks. It then decrements the in-flight count
   and wakes a waiter. An oversized request releases its dedicated allocation.
   The next regular request for the large arena rebuilds it on demand.

The two directions provide **512 MiB of regular staging capacity per
instance** in total. Oversized requests can raise peak usage above that
amount. Arena capacity and the availability of contiguous space limit
concurrency. The pool imposes neither a fixed 64-slot limit nor a 4 MiB minimum per request.

### 3.4 Host and device buffers

Whole-object and layer-wise transfers use **buffered file I/O**.
`preadv` and `pwritev` operate at the requested byte offsets and lengths.

| Buffer location | File I/O and copies |
| --- | --- |
| Caller-provided host memory | Each `iovec` points into the caller's buffer. Host-only write batches go straight to the file write pool without staging. |
| Device memory | The staging pool supplies a pinned host block sized to the request. D2H runs before a write and H2D after a read. Ascend uses `aclrtMallocHost` to allocate pool memory. |

## 4. Whole-object writes with Put and Upsert

Consider `batch_put_from` with source buffers in HBM and new keys configured
for both DRAM and shared files `(1, 1)`. `RealClient` splits each source
buffer into slices and passes them to `Client::BatchPut` in key order.
The diagram omits checksums and metrics.

```mermaid
sequenceDiagram
    participant C as Client
    participant M as Master
    participant T as DRAM transfer
    participant D as D2H pool
    participant W as Write pool
    participant F as Shared filesystem
    C->>M: BatchPutStart with dfs_replica_num = 0
    M-->>C: DRAM replicas and addresses
    C->>T: SubmitTransfers
    C-)D: BatchPutAsync for pending keys
    par DRAM
        T-->>C: WaitForTransfers completes
    and Shared files
        D->>D: Acquire a block and copy HBM to host
        D-)W: Hand off each ready IoPlan
        W->>F: Create temp file, pwritev, close
        W->>F: Publish with rename
        F-->>W: Publication result
        W-->>C: Record each result and signal batch completion
    end
    C->>C: pending.get() and merge results
    C->>M: BatchPutEnd for successes, revoke failures as needed
    M-->>C: DRAM commit results
```

`Client::BatchPut` and `SubmitRemoteSharedKVWrites` coordinate the two
destinations. The client retains the file write request locally and changes
only the configuration copy sent to the Master. It submits DRAM transfers,
submits the file batch asynchronously, waits for both results, and calls
`FinalizeBatchPut`. File writes can overlap DRAM transfers. All requested
file operations have finished when the synchronous call returns.

- **File only.** With `(0, 1)`, the client skips the Master and DRAM steps
  and calls the backend's `BatchPut`, which waits on `BatchPutAsync(...).get()`.
- **Repeated Put.** A dual write submits only unresolved keys. If the Master
  reports that an object already exists, Put can return success for that key
  without recreating a file that storage has reclaimed.
- **Upsert.** The backend replaces the entire object using a temporary file
  and `rename`. Dual writes use `StartBatchUpsert` and `FinalizeBatchUpsert`.
  File-only upserts reuse `BatchPut`. Keep the replica policy consistent for
  each key.
- **Source buffers.** The backend checks the slice addresses it receives. If
  the DRAM write path has already staged the source on the host, the backend
  skips a second D2H copy.

## 5. Whole-object reads with Get and BatchGet

In this `batch_get_into([A, B, C])` example, the caller has allocated the
destination buffers in HBM. The Master returns a DRAM replica for A and
`OBJECT_NOT_FOUND` for B and C. The requesting client reads both files.

```mermaid
sequenceDiagram
    participant C as RealClient
    participant M as Master
    participant T as DRAM transfer
    participant R as Read pool
    participant F as Shared filesystem
    participant H as H2D pool
    C->>M: BatchQuery via BatchGetReplicaList
    M-->>C: A hit, B and C missing
    C-)R: remote.Submit calls BatchGetAsync for B and C
    par DRAM hit
        C->>T: Transfer A using its replica descriptor
        T-->>C: A reaches the destination buffer
    and DRAM misses
        R->>R: Acquire a block and derive the path per key
        R->>F: open, fstat, preadv
        F-->>R: File bytes in the staging block
        R-)H: Hand off each key as its read finishes
        H->>H: CopyBatch to HBM and release the block
        H-->>C: Byte count or error per key
    end
    C->>C: remote.Complete waits and restores input order
```

`remote.Submit` runs **before** the client processes DRAM hits.
`batch_get_into_internal` finishes the DRAM path, then `remote.Complete`
waits for the file future. If B finishes reading first, its H2D copy can
begin while A and C are still in progress. The caller receives results in
`[A, B, C]` order.

| Read entry point | How the client determines the read length |
| --- | --- |
| `get_into`, `batch_get_into`, and whole-object reads into multiple buffers | The caller supplies the destination capacity. After opening the file, the backend checks its size with `fstat`. It reads and copies only the actual file bytes and reports an error if the destination is too small. |
| `batch_get_buffer` and other calls that return a new buffer | The client calls `BatchGetSize` before allocating the host buffer it returns to the caller. Its lifetime is independent of the device staging pool. |
| `get_into_ranges` and layer-wise sessions | The caller supplies byte offsets and lengths. A read session obtains the file size at startup. |

**Only an explicit `OBJECT_NOT_FOUND` from the Master triggers a file read.**
Master RPC errors and failed transfers from a selected DRAM replica follow
the existing error path. A file hit delivers bytes to the caller without
creating a new DRAM replica under Master control.

## 6. Existence checks with IsExist, BatchIsExist, and ProbeKey

The client checks the Master's results first. It sends only keys for which
the Master returned `false` to the file backend. In this example, A is in
DRAM, B exists only on the filesystem, and C is absent from both tiers.

```mermaid
sequenceDiagram
    participant U as Caller
    participant C as Client
    participant M as Master
    participant Q as Query pool × 16
    participant F as Shared filesystem
    U->>C: BatchIsExist(A, B, C)
    C->>M: BatchExistKey
    M-->>C: true, false, false
    C->>C: ResolveRemoteMisses keeps A and saves indices for B and C
    C->>Q: BatchIsExist(B, C)
    par Look up B
        Q->>F: stat the path for B
        F-->>Q: Regular file with positive size
    and Look up C
        Q->>F: stat the path for C
        F-->>Q: ENOENT
    end
    Q-->>C: true, false
    C-->>U: true, true, false in input order
```

- On a single-key miss, `IsExist` and `ProbeKey` call `BatchIsExist` with
  one key. `BatchProbeKey` preserves the Master's lease policy and uses the
  same `ResolveRemoteMisses` logic as `BatchIsExist`.
- `BatchGetSize` and `BatchIsExist` both use `FileSize`. For `ENOENT`, an
  existence check returns `false`, while a size lookup or read returns
  `OBJECT_NOT_FOUND`. Empty files, non-regular files, and other I/O failures
  remain errors.
- A file lookup derives a path and calls `stat`. It reads no payload,
  acquires no staging block, and triggers neither prefetch nor promotion
  to DRAM. A positive result does not pin the file. Storage can still reclaim
  it before the next read.

## 7. Layer-wise read and write sessions

The inference framework chooses the granularity. Each range call supplies
buffer addresses, lengths, and offsets within each object. Lengths and offsets
are in bytes. The backend reuses the batch I/O workers and staging pools
without needing model layer numbers.

### 7.1 Layer-wise writes

```mermaid
sequenceDiagram
    participant U as Framework
    participant C as RealClient
    participant M as Master
    participant B as File backend
    participant F as Shared filesystem
    U->>C: batch_put_session_start with total size per key
    C->>B: BatchStart
    B->>F: Create and close temporary files
    B-->>C: RangeWrite handles
    opt Also writing to DRAM
        C->>M: Reserve DRAM only
        M-->>C: DRAM replicas
    end
    loop Each set of ranges
        U->>C: batch_put_from_multi_buffer_ranges
        C-)B: BatchPutAsync with handles, offsets, and slices
        par Shared files
            B->>F: D2H if needed, then pwritev at each offset
            B-->>C: Record written ranges and return results
        and DRAM when requested
            C->>C: BatchTransferWriteRanges
        end
        C-->>U: Return after both paths finish
    end
    U->>C: batch_put_session_end
    C->>C: Stop accepting writes and drain in-flight ranges
    C->>B: BatchFinish checks full object coverage
    B->>F: Publish with rename
    opt Also writing to DRAM
        C->>M: BatchPutEnd commits DRAM replicas
    end
    C-->>U: Commit result per key
```

`RangeWrite` retains the temporary path, target length, and written ranges.
Each range write reopens the temporary file and closes it on completion.
At session end, the union of the ranges must cover `[0, object_size)`.
A gap prevents publication. To abandon a write, call
`batch_put_session_revoke`. The backend removes temporary files through
`BatchFinish(..., false)`.

### 7.2 Layer-wise reads

```mermaid
sequenceDiagram
    participant U as Framework
    participant C as RealClient
    participant M as Master
    participant Q as Query pool
    participant B as Read and H2D pools
    U->>C: batch_get_session_start
    C->>M: BatchQuery
    M-->>C: DRAM replicas and confirmed misses
    C->>Q: BatchGetSize for misses
    Q-->>C: File sizes from stat
    C->>C: Save DRAM session state and file sizes
    loop Each set of ranges
        U->>C: batch_get_into_multi_buffer_ranges
        C->>C: Validate each offset and length
        C-)B: remote.Submit for file ranges
        par Shared files
            B->>B: open, preadv, close, then H2D if needed
        and DRAM
            C->>C: Read ranges using saved replicas
        end
        C->>C: remote.Complete merges results
        C-->>U: Bytes read per key for this call
    end
    U->>C: batch_get_session_end
    C->>C: Clear session state and file sizes
```

For a file-backed key, the read session stores only its length in
`remote_get_sizes_`. It does not cache file descriptors. Each range call
opens the file again using the key. Within one call, the backend can combine
consecutive slices of the same key into one `preadv` or `pwritev` if their
file ranges are contiguous in input order, subject to `IOV_MAX`. It never
combines ranges across gaps, keys, or calls.

For example, a single request for `[160, 176) KiB` and `[176, 240) KiB` of
one key can read all 80 KiB with one `preadv` if the system call completes
in full. Submitting those ranges in two calls produces two separate file
accesses even though the offsets are contiguous.

## 8. Removal, eviction, and consistency

| Scenario | Behavior |
| --- | --- |
| `Remove` and `BatchRemove` | The client requests removal from the Master first. If the Master succeeds or explicitly reports a missing key, the write pool calls `unlink`. Other Master errors leave the file untouched. |
| Removal by prefix, regular expression, or all keys | Unsupported. Digest paths do not expose the original keys needed to enumerate matches. |
| DRAM eviction | The Master applies its existing DRAM eviction policy. Evicting a DRAM replica leaves the published file in place. |
| Shared storage garbage collection | Storage controls retention and capacity. The client maintains no global file index. Subsequent lookups and reads reflect reclamation by the storage system. |
| Concurrent writes and replacement | Concurrent writers should supply identical bytes for the same key. Finish active range reads before replacing a key so that successive opens cannot read different versions. |

`rename` makes publication atomic for a single filename. File publication,
DRAM commit, and batch completion do not form a transaction. If a DRAM
commit fails after publication, the file may remain visible. The backend
does not guarantee durability across power loss.

## 9. Functional validation

The following checks ran on an Ascend 910B3 server with CANN 9.0, the C++
Store backend, the Python API, and TCP. A local directory on one host served
as the shared filesystem root. The checks inspected the files on disk and
compared the bytes read back with the original data.

| Passing scenario | Coverage |
| --- | --- |
| Basic operations | Batch reads and writes for 32 keys, paths, lengths, hits and misses, Upsert, removal, and a batch with both DRAM and file reads. |
| Layer-wise I/O | Partial writes, invisibility before publication, cleanup on revoke, disjoint ranges, and rejection of gaps at publication. Objects of 88.5 MiB, 76 KiB, 27 KiB, and 190 KiB were written in five parts and read back out of order. |
| Arena selection and reuse | 96 objects of 1 MiB each, four mixed workloads of small and large objects run twice each, the 192 MiB boundary, a 193 MiB oversized request, and subsequent regular reads and writes. |
| Concurrency and regression | One client issued three read batches, one write batch, and one lookup batch concurrently. The existing `session_ranges_tcp_e2e.py` test ran with the file-per-key backend disabled. |

These checks covered functionality only. Cross-node consistency on a shared
mount, storage-side garbage collection, throughput, and latency still need
validation on the target storage system.
