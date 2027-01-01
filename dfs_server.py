"""Socket-based Distributed File System Simulator (NFS VFS/Handles + HDFS 2x Chunks)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import socket
import struct
import threading
import time
from dataclasses import dataclass, field
from typing import Any

HEADER_FMT = "!I"
HEADER_SIZE = struct.calcsize(HEADER_FMT)
MAX_FRAME_BYTES = 256 * 1024


def send_frame(sock: socket.socket, payload: dict[str, Any]) -> None:
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    sock.sendall(struct.pack(HEADER_FMT, len(body)) + body)


def recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("Unexpected EOF on DFS socket")
        buf.extend(chunk)
    return bytes(buf)


def recv_frame(sock: socket.socket) -> dict[str, Any]:
    (length,) = struct.unpack(HEADER_FMT, recv_exact(sock, HEADER_SIZE))
    if length > MAX_FRAME_BYTES:
        raise ValueError("DFS frame exceeds max size")
    return json.loads(recv_exact(sock, length).decode("utf-8"))


@dataclass
class DataNode:
    node_id: str
    alive: bool = True
    chunks: dict[str, bytes] = field(default_factory=dict)


@dataclass
class InodeMeta:
    inode: int
    generation: int
    path: str
    size: int
    mtime: float
    version: int
    chunk_ids: list[str] = field(default_factory=list)


class DFSMetadataServer:
    """TCP Socket VFS/Metadata Server with opaque NFS file handles & HDFS 2x DataNodes."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        chunk_size: int = 32,
        replication_factor: int = 2,
    ) -> None:
        self.host = host
        self.port = port
        self.chunk_size = chunk_size
        self.replication_factor = replication_factor
        self._fsid = "fs01"
        self._hmac_key = b"int1405-nfs-handle-secret"

        self._lock = threading.Lock()
        self._next_inode = 100
        self._next_chunk = 1
        self.vfs_table: dict[str, int] = {}
        self.inodes: dict[int, InodeMeta] = {}
        self.datanodes: dict[str, DataNode] = {
            "DN1": DataNode("DN1"),
            "DN2": DataNode("DN2"),
            "DN3": DataNode("DN3"),
        }
        self.chunk_locations: dict[str, list[str]] = {}
        self.rpc_log: list[str] = []

        self._sock: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # --- Opaque NFS File Handle (HMAC-authenticated fsid:inode:generation) ---
    def _make_handle(self, inode: int, generation: int) -> str:
        raw = f"{self._fsid}:{inode}:{generation}"
        sig = hmac.new(self._hmac_key, raw.encode(), hashlib.sha256).hexdigest()[:12]
        return base64.urlsafe_b64encode(f"{raw}:{sig}".encode()).decode()

    def _verify_handle(self, handle: str) -> InodeMeta:
        try:
            decoded = base64.urlsafe_b64decode(handle.encode()).decode()
            fsid, inode_s, gen_s, sig = decoded.split(":")
            raw = f"{fsid}:{inode_s}:{gen_s}"
            expected = hmac.new(self._hmac_key, raw.encode(), hashlib.sha256).hexdigest()[:12]
            if fsid != self._fsid or not hmac.compare_digest(sig, expected):
                raise ValueError("Invalid handle signature")
            inode = int(inode_s)
            gen = int(gen_s)
        except Exception as exc:
            raise ValueError("ESTALE: Invalid or tampered NFS file handle") from exc

        meta = self.inodes.get(inode)
        if not meta or meta.generation != gen:
            raise ValueError("ESTALE: File handle no longer exists")
        return meta

    # --- HDFS Chunk Slicing & 2x Replication ---
    def _store_hdfs_chunks(self, data: bytes) -> list[str]:
        alive = [dn for dn in self.datanodes.values() if dn.alive]
        if len(alive) < self.replication_factor:
            raise RuntimeError("Insufficient alive DataNodes for 2x replication")

        chunks = [data[i : i + self.chunk_size] for i in range(0, len(data), self.chunk_size)] or [b""]
        chunk_ids: list[str] = []
        for idx, chunk_bytes in enumerate(chunks):
            cid = f"blk_{self._next_chunk:04d}"
            self._next_chunk += 1
            # Round-robin placement across distinct alive DataNodes
            chosen = [alive[(idx + r) % len(alive)] for r in range(self.replication_factor)]
            for dn in chosen:
                dn.chunks[cid] = chunk_bytes
            self.chunk_locations[cid] = [dn.node_id for dn in chosen]
            chunk_ids.append(cid)
        return chunk_ids

    def _read_hdfs_chunks(self, chunk_ids: list[str]) -> tuple[bytes, list[dict[str, str]]]:
        out = bytearray()
        sources: list[dict[str, str]] = []
        for cid in chunk_ids:
            locs = self.chunk_locations.get(cid, [])
            served_by = None
            for dn_id in locs:
                dn = self.datanodes[dn_id]
                if dn.alive and cid in dn.chunks:
                    out.extend(dn.chunks[cid])
                    served_by = dn_id
                    break
            if served_by is None:
                raise RuntimeError(f"EIO: All replicas for {cid} are unavailable")
            sources.append({"chunk": cid, "datanode": served_by, "replicas": ",".join(locs)})
        return bytes(out), sources

    def _heal_under_replicated(self) -> list[dict[str, Any]]:
        alive_ids = [nid for nid, dn in self.datanodes.items() if dn.alive]
        healed: list[dict[str, Any]] = []
        for cid, locs in self.chunk_locations.items():
            live_holders = [nid for nid in locs if self.datanodes[nid].alive and cid in self.datanodes[nid].chunks]
            if not live_holders:
                continue
            src_bytes = self.datanodes[live_holders[0]].chunks[cid]
            while len(live_holders) < self.replication_factor:
                candidates = [nid for nid in alive_ids if nid not in live_holders]
                if not candidates:
                    break
                target_id = candidates[0]
                self.datanodes[target_id].chunks[cid] = src_bytes
                live_holders.append(target_id)
                healed.append({"chunk": cid, "copied_from": live_holders[0], "replicated_to": target_id})
            self.chunk_locations[cid] = live_holders
        return healed

    # --- Socket Lifecycle & RPC Dispatch ---
    def start(self) -> int:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self.host, self.port))
        self._sock.listen(32)
        self._sock.settimeout(0.2)
        self.port = self._sock.getsockname()[1]
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()
        return self.port

    def _accept_loop(self) -> None:
        assert self._sock is not None
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_client, args=(conn,), daemon=True).start()

    def _handle_client(self, conn: socket.socket) -> None:
        with conn:
            conn.settimeout(5.0)
            try:
                req = recv_frame(conn)
                resp = self._dispatch(req)
                send_frame(conn, resp)
            except Exception as exc:  # noqa: BLE001
                try:
                    send_frame(conn, {"ok": False, "error": str(exc)})
                except OSError:
                    pass

    def _dispatch(self, req: dict[str, Any]) -> dict[str, Any]:
        op = req.get("op")
        client = req.get("client", "unknown")
        with self._lock:
            try:
                if op == "LOOKUP":
                    path = req["path"]
                    if path not in self.vfs_table:
                        return {"ok": False, "error": f"ENOENT: {path}"}
                    meta = self.inodes[self.vfs_table[path]]
                    handle = self._make_handle(meta.inode, meta.generation)
                    self.rpc_log.append(f"[RPC] {client} LOOKUP({path}) -> handle={handle[:14]}... inode={meta.inode}")
                    return {"ok": True, "handle": handle, "inode": meta.inode, "mtime": meta.mtime, "version": meta.version}

                if op == "CREATE_OR_WRITE":
                    path = req["path"]
                    raw_bytes = req["data"].encode("utf-8")
                    chunk_ids = self._store_hdfs_chunks(raw_bytes)
                    now = time.time()
                    if path in self.vfs_table:
                        meta = self.inodes[self.vfs_table[path]]
                        # Ensure strictly monotonic mtime even for fast back-to-back writes
                        meta.mtime = max(now, meta.mtime + 0.001)
                        meta.version += 1
                        meta.size = len(raw_bytes)
                        meta.chunk_ids = chunk_ids
                    else:
                        self._next_inode += 1
                        meta = InodeMeta(
                            inode=self._next_inode,
                            generation=1,
                            path=path,
                            size=len(raw_bytes),
                            mtime=now,
                            version=1,
                            chunk_ids=chunk_ids,
                        )
                        self.vfs_table[path] = meta.inode
                        self.inodes[meta.inode] = meta
                    handle = self._make_handle(meta.inode, meta.generation)
                    placement = {cid: self.chunk_locations[cid] for cid in chunk_ids}
                    self.rpc_log.append(
                        f"[RPC] {client} WRITE({path}, {len(raw_bytes)}B) -> v{meta.version} chunks={placement}"
                    )
                    return {
                        "ok": True,
                        "handle": handle,
                        "mtime": meta.mtime,
                        "version": meta.version,
                        "size": meta.size,
                        "chunks": placement,
                    }

                if op == "GETATTR":
                    meta = self._verify_handle(req["handle"])
                    self.rpc_log.append(f"[RPC] {client} GETATTR({meta.path}) -> v{meta.version} mtime={meta.mtime:.3f}")
                    return {"ok": True, "path": meta.path, "size": meta.size, "mtime": meta.mtime, "version": meta.version}

                if op == "READ":
                    meta = self._verify_handle(req["handle"])
                    data_bytes, sources = self._read_hdfs_chunks(meta.chunk_ids)
                    self.rpc_log.append(
                        f"[RPC] {client} READ({meta.path}) -> {len(data_bytes)}B from "
                        f"{[(s['chunk'], s['datanode']) for s in sources]}"
                    )
                    return {
                        "ok": True,
                        "data": data_bytes.decode("utf-8"),
                        "mtime": meta.mtime,
                        "version": meta.version,
                        "sources": sources,
                    }

                if op == "FAIL_DATANODE":
                    dn_id = req["node_id"]
                    self.datanodes[dn_id].alive = False
                    self.rpc_log.append(f"[HDFS] DataNode {dn_id} marked FAILED")
                    return {"ok": True, "failed": dn_id}

                if op == "HEAL_REPLICATION":
                    healed = self._heal_under_replicated()
                    self.rpc_log.append(f"[HDFS] HEAL_REPLICATION -> recovered {len(healed)} chunk replica(s)")
                    return {"ok": True, "healed": healed, "chunk_locations": dict(self.chunk_locations)}

                if op == "CLUSTER_STATUS":
                    return {
                        "ok": True,
                        "datanodes": {nid: {"alive": dn.alive, "chunks": list(dn.chunks.keys())} for nid, dn in self.datanodes.items()},
                        "chunk_locations": dict(self.chunk_locations),
                    }

                return {"ok": False, "error": f"Unknown RPC op: {op}"}
            except Exception as exc:  # noqa: BLE001
                return {"ok": False, "error": str(exc)}

    def stop(self) -> None:
        self._stop.set()
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
        if self._thread:
            self._thread.join(timeout=2.0)

