# Google File System (GFS) in C++23

An asynchronous implementation of the **Google File System (SOSP 2003)** built with **C++23**, **Boost.Asio coroutines**, **asio-grpc (`agrpc`)**, **gRPC / Protobuf**, and **Abseil CRC32C**.

---

## Architecture

Control traffic (metadata, leases, heartbeats, mutation ordering) is strictly separated from bulk data traffic (pipelined writes, reads, chunk clones) using dual `agrpc::GrpcContext` event loops:

```text
                +-------------------------------+
                |          GFS Master           |  Control plane only
                |  Namespace + Leases + OpLog   |  (no file bytes)
                +---------------+---------------+
                                |
           GetWriteLease /      | HeartBeat (2s)
           GetFileChunks /      | UpdateChunkVersion
           CreateFile / Mkdir / | CopyChunkLocal
           Delete / Snapshot    | CloneCommand / GC
                                |
   +----------------------------+----------------------------+
   |                            |                            |
   v                            v                            v
+------+   PushData chain    +----+   PushData chain      +----+
|Client| ==================> |CS 1| ====================> |CS 2| ==> CS 3
+------+  (64 KB pipelined)  +----+  (LRU MutationCache)  +----+
   |                            ^
   |  CommitWrite /             | ApplyMutation (ordered by serial_number)
   |  CommitRecordAppend        +----------------------> CS 2, CS 3
   +----------------------------+
   |
   +==================== Direct ReadChunk ====================> Closest Replica
```

---

## Paper-to-Implementation Summary

| GFS Paper Section | What Was Implemented | Key Files |
| :--- | :--- | :--- |
| **Sec 2.3–2.5** Architecture, Single Master, 64 MB Chunks | Single Master for metadata only; direct client-to-chunkserver I/O; configurable chunk size (default `64 MB`, lazy Linux file allocation); client metadata caching + prefetching; no client/chunkserver data cache | `Master/master_server.*`, `client/gfs_client*.cpp`, `include/common/gfs_config.hpp` |
| **Sec 2.6** Metadata, OpLog & Checkpointing | In-memory namespace trie + chunk map; persistent CRC32C-framed write-ahead `MasterOpLog` with segment rotation, torn-tail recovery, atomic `AtomicFile` checkpoints, and startup `Recover()`; periodic GC & checkpointing offloaded to `thread_pool_` in `run_watchdog()` | `include/storage/master_oplog.hpp`, `include/storage/namespace_trie.hpp`, `Master/master_state_ops.cpp`, `proto/gfs_master_oplog.proto` |
| **Sec 2.7** Consistency & Framing | Relaxed consistency model (Defined / Consistent-but-Undefined / Inconsistent); optional Layer-2 self-identifying record framing (`[magic:u32][writer_id:u64][seq:u64][len:u32][payload][crc32c:u32]`) with padding skip & `(writer_id, seq)` deduplication | `client/gfs_client_append.cpp`, `tests/record_append_test.cpp` |
| **Sec 3.1** Leases & Mutation Order | 60s Primary leases extended via heartbeats (`dirty_since_last_hb`); decoupled data/control flow; per-chunk monotonic `serial_number` assigned at Primary before `store_strand_`; Secondary `pending` map draining strictly in serial order; no rollback on partial Secondary failure | `chunkserver/chunkserver_handlers.cpp`, `chunkserver/chunkserver_client.cpp`, `Master/master_state_ops.cpp` |
| **Sec 3.2** Pipelined Data Flow | Topology-aware closest-first IP daisy-chain (`order_replicas_closest_first`); `PushData` streaming into bounded `concurrent_channel` (64 × 64 KB = 4 MB) forwarding simultaneously into `MutationDataCache` (LRU + TTL) | `client/gfs_client.cpp`, `client/gfs_client_write.cpp`, `chunkserver/chunkserver_handlers.cpp`, `include/storage/mutation_data_cache.hpp` |
| **Sec 3.3** Atomic Record Append | `CHUNK_SIZE / 4` max record cap; Primary picks `assigned_offset` on `store_strand_` and forwards `OP_APPEND_AT_OFFSET`; automatic full-chunk zero-padding (`OP_PAD_TO_MAX`) with chunked 64 KB zero buffer; `CHUNK_FULL_RETRY_NEXT` rollover + per-path `append_chunk_hint_` | `chunkserver/chunkserver_handlers.cpp`, `client/gfs_client_append.cpp`, `include/storage/chunk_store.hpp` |
| **Sec 3.4** Snapshot & Copy-on-Write | O(metadata) subtree cloning with `ref_count_`; pre-snapshot lease revocation + async `in_flight_snapshots_` gate; `CopyChunkLocal` RPC cloning `C -> C'` on the same chunkservers (disk-to-disk) on first write after snapshot | `Master/master_server.cpp`, `Master/master_state_ops.cpp`, `chunkserver/chunkserver_handlers.cpp`, `tests/snapshot_cow_test.cpp` |
| **Sec 4.1** Namespace Locking | Deadlock-free hierarchical Read-Write locks acquired in `(depth, lexicographic)` order with lazy allocation/cleanup | `include/paths/path_locks.hpp`, `Master/master_state_ops.cpp` |
| **Sec 4.2–4.3** Placement & Re-replication | Rack-diverse placement using `disk_free_bytes_` and decaying `recent_creations_` cap; watchdog `ScheduleReReplication()` priority queue (most missing replicas first, live before deleted, skips active leases); throttled `CloneCommand` delivery via Heartbeat + atomic `install_cloned_chunk()` | `Master/master_state_meta.cpp`, `include/storage/chunk_store.hpp`, `chunkserver/chunkserver_client.cpp` |
| **Sec 4.4** Garbage Collection | Soft-delete rename into `/.hidden` with timestamp & retention window (`72h` default); lazy chunk deletion via Heartbeat `delete_chunk_handles` | `Master/master_state_ops.cpp`, `include/storage/namespace_trie.hpp`, `chunkserver/chunkserver_client.cpp` |
| **Sec 4.5** Stale Replica Detection | Persistent `chunk_version` incremented on lease grant and synced via `UpdateChunkVersion` *before* replying to clients; NACKing non-full heartbeats from unknown/reaped servers (`acknowledges = false`) so restarted Masters and woken zombies rebuild replica maps and GC stale chunks immediately | `Master/master_state_ops.cpp`, `Master/master_server.cpp`, `include/storage/chunk_store.hpp` |
| **Sec 5.1–5.2** Fault Tolerance & Data Integrity | Per-chunk `.meta` with 32-bit CRC32C per 64 KB block; incremental CRC32C on append; boundary-block verify-before-write on partial overwrite; read-time verification + failover + corruption delta reporting to Master | `include/storage/chunk_store.hpp`, `chunkserver/chunkserver_handlers.cpp`, `client/gfs_client_read.cpp` |

### Intentionally Not Included (Paper Extras)
- Periodic replica rebalancing & idle background checksum scanning
- Round-robin chunk reporting on routine heartbeats
- Read-only Shadow Master
- Record-append duplicate suppression on the server (handled in Layer 2 `scan_records`)

---

## Repository Layout

```text
Master/          MasterState (metadata/leases/oplog/re-replication), MasterServer, master CLI
chunkserver/     Chunkserver (data/control planes, cloning, heartbeats), chunkserver CLI
client/          GfsClient library (write, read, append, framed records, mkdir/delete/snapshot), client CLI
include/         Config, ChunkStore, MutationDataCache, MasterOpLog, NamespaceTrie, PathLockManager
proto/           gfs_master.proto, gfs_chunkserver.proto, gfs_master_oplog.proto
tests/           GTest unit & end-to-end suites (chunk store, oplog, namespace, push, mutation, append, CoW)
scripts/         test_chaos.py (multi-process SIGKILL/SIGSTOP/bitrot/Master-restart suite)
```

---

## Building the Project

### Option 1: Using the existing `vcpkg` preset (current setup)
```bash
cmake --preset clang
cmake --build build -j2
```

*(Tip: if compiling in a low-RAM WSL VM, use `-j2` and keep `memory=8GB` / `swap=4GB` in `%USERPROFILE%\.wslconfig`.)*

### Option 2: Building with `sudo apt` (without `vcpkg`)
Every dependency **except `asio-grpc`** is available directly in Ubuntu `apt` (e.g., Ubuntu 26.04):
```bash
sudo apt update
sudo apt install -y build-essential cmake ninja-build \
  libgrpc++-dev libprotobuf-dev protobuf-compiler-grpc \
  libboost-dev libabsl-dev libgtest-dev
```
`asio-grpc` is not packaged in `apt`, **but it is header-only**—it can be added via CMake `FetchContent` (or vendored) in a few seconds without needing `vcpkg`.

---

## Running a Local Cluster

Start 1 Master and 3 Chunkservers (with small chunks & fast timers for testing):

```bash
FLAGS="--chunk-size 262144 --checksum-block-size 65536 --lease-timeout-ms 5000 --dead-timeout-ms 2000 --hb-interval-ms 500 --rf 3"

# Terminal 1: Master
./build/Master/master -p 50051 -d /tmp/gfs/master $FLAGS

# Terminals 2-4: Chunkservers across 3 racks
./build/chunkserver/chunkserver -i cs1 -r rack-1 -p 50052 -m 127.0.0.1:50051 -d /tmp/gfs/cs1 $FLAGS
./build/chunkserver/chunkserver -i cs2 -r rack-2 -p 50053 -m 127.0.0.1:50051 -d /tmp/gfs/cs2 $FLAGS
./build/chunkserver/chunkserver -i cs3 -r rack-3 -p 50054 -m 127.0.0.1:50051 -d /tmp/gfs/cs3 $FLAGS
```

Use the CLI client (`build/client/client`, outputs single-line JSON):

```bash
./build/client/client -m 127.0.0.1:50051 $FLAGS mkdir /demo
./build/client/client -m 127.0.0.1:50051 $FLAGS create /demo/log 3
./build/client/client -m 127.0.0.1:50051 $FLAGS append-record /demo/log "hello gfs"
./build/client/client -m 127.0.0.1:50051 $FLAGS read-records /demo/log
./build/client/client -m 127.0.0.1:50051 $FLAGS snapshot /demo/log /demo/log_snap
./build/client/client -m 127.0.0.1:50051 $FLAGS delete /demo/log
./build/client/client -m 127.0.0.1:50051 $FLAGS read-records /demo/log_snap
```

---

## Running Tests

### GTest suite (unit + in-process end-to-end)
```bash
ctest --test-dir build --output-on-failure
```

### Multi-process OS chaos suite
Tests real `SIGKILL` secondary crash + auto re-replication, `SIGSTOP`/`SIGCONT` zombie Primary fencing, stale replica comeback & GC, silent bitrot failover/self-healing, and Master restart recovery:
```bash
python3 scripts/test_chaos.py
```
