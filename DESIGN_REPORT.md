# Design Report — Distributed File System (NFS/HDFS) Simulator (Lecture 12)

## 1. Socket RPC Architecture
- **Metadata / VFS Server (`dfs_server.py`)**: Multi-threaded TCP server (`socket` + `threading`) using 4-byte length-prefixed JSON RPC frames (`LOOKUP`, `CREATE_OR_WRITE`, `GETATTR`, `READ`, `FAIL_DATANODE`, `HEAL_REPLICATION`, `CLUSTER_STATUS`).
- **3 Clients (`dfs_client.py`)**: Independent TCP clients maintaining per-file client caches and attribute TTL timers.

## 2. NFS File Handles & VFS Lookup
- `vfs_table` maps hierarchical paths (e.g., `/project/report.txt`) to internal `inode` metadata records.
- `LOOKUP(path)` returns an **opaque file handle** (`Base64(fsid:inode:generation:HMAC-SHA256)`). Clients cannot forge or guess handles; every `GETATTR` and `READ` verifies the HMAC signature and generation number (`ESTALE` on mismatch).

## 3. Close-to-Open Caching & TTL Attribute Validation
- **Close-to-Open Consistency**: Client modifications flush atomically on close (`CREATE_OR_WRITE`), bumping `mtime` and `version`.
- **Attribute Caching**: Clients cache file payloads + `(mtime, version)` for `attr_ttl` seconds:
  - Within TTL: reads return immediately (`HIT_TTL`, 0 network RPCs).
  - After TTL expires: client sends a lightweight `GETATTR(handle)`. If `mtime` matches, cache is `REVALIDATED`; if `mtime` changed, cache is `INVALIDATED_REFETCH` and fresh chunks are read.

## 4. HDFS 2x Chunk Slicing & Replication Recovery
- Every file write is sliced into fixed-size chunks (`chunk_size = 32B` in demo) and placed across **2 distinct alive DataNodes** (`DN1`, `DN2`, `DN3`) via round-robin placement.
- When `DN1` fails, `READ` seamlessly fails over to the surviving replica (`DN2`/`DN3`).
- `HEAL_REPLICATION` scans `chunk_locations`, detects under-replicated blocks (`replicas < 2`), copies chunk bytes from a live holder onto a healthy target DataNode, and restores the full `2x` replication factor.

