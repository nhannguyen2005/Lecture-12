"""TCP Socket DFS Client with NFS Close-to-Open Caching & TTL Attribute Validation."""

from __future__ import annotations

import socket
import time
from dataclasses import dataclass
from typing import Any

from dfs_server import recv_frame, send_frame


@dataclass
class CacheEntry:
    handle: str
    data: str
    mtime: float
    version: int
    validated_at: float


class DFSClient:
    def __init__(self, client_id: str, host: str, port: int, attr_ttl: float = 0.5) -> None:
        self.client_id = client_id
        self.host = host
        self.port = port
        self.attr_ttl = attr_ttl
        self.cache: dict[str, CacheEntry] = {}
        self.events: list[str] = []

    def rpc(self, op: str, **kwargs: Any) -> dict[str, Any]:
        req = {"op": op, "client": self.client_id, **kwargs}
        with socket.create_connection((self.host, self.port), timeout=5.0) as sock:
            sock.settimeout(5.0)
            send_frame(sock, req)
            return recv_frame(sock)

    def write_and_close(self, path: str, data: str) -> dict[str, Any]:
        """Close-to-Open semantics: buffer locally and flush to VFS/HDFS server on close()."""
        resp = self.rpc("CREATE_OR_WRITE", path=path, data=data)
        if not resp.get("ok"):
            raise RuntimeError(resp.get("error"))
        self.cache[path] = CacheEntry(
            handle=resp["handle"],
            data=data,
            mtime=resp["mtime"],
            version=resp["version"],
            validated_at=time.monotonic(),
        )
        self.events.append(
            f"[{self.client_id}] CLOSE-TO-OPEN FLUSH {path} ({resp['size']}B, v{resp['version']}) "
            f"-> chunks={resp['chunks']}"
        )
        return resp

    def read_file(self, path: str) -> dict[str, Any]:
        """NFS Open + TTL attribute validation + cache invalidation on mtime change."""
        now = time.monotonic()
        entry = self.cache.get(path)

        # Case 1: Cache HIT inside TTL window (0 network RPCs!)
        if entry and (now - entry.validated_at) < self.attr_ttl:
            self.events.append(f"[{self.client_id}] CACHE HIT {path} (v{entry.version}, within TTL={self.attr_ttl}s)")
            return {"data": entry.data, "version": entry.version, "cache": "HIT_TTL"}

        # Case 2: TTL expired -> validate mtime via GETATTR(handle)
        if entry:
            attr = self.rpc("GETATTR", handle=entry.handle)
            if not attr.get("ok"):
                raise RuntimeError(attr.get("error"))
            if attr["mtime"] == entry.mtime and attr["version"] == entry.version:
                entry.validated_at = now
                self.events.append(
                    f"[{self.client_id}] TTL EXPIRED -> GETATTR({path}) UNCHANGED (v{entry.version}) -> REVALIDATED"
                )
                return {"data": entry.data, "version": entry.version, "cache": "REVALIDATED"}
            # mtime changed -> invalidate stale cache and re-fetch via READ(handle)
            self.events.append(
                f"[{self.client_id}] TTL EXPIRED -> GETATTR({path}) mtime CHANGED "
                f"(v{entry.version} -> v{attr['version']}) -> CACHE INVALIDATED"
            )
            handle = entry.handle
            cache_status = "INVALIDATED_REFETCH"
        else:
            lookup = self.rpc("LOOKUP", path=path)
            if not lookup.get("ok"):
                raise RuntimeError(lookup.get("error"))
            handle = lookup["handle"]
            cache_status = "COLD_MISS"

        read_resp = self.rpc("READ", handle=handle)
        if not read_resp.get("ok"):
            raise RuntimeError(read_resp.get("error"))
        self.cache[path] = CacheEntry(
            handle=handle,
            data=read_resp["data"],
            mtime=read_resp["mtime"],
            version=read_resp["version"],
            validated_at=time.monotonic(),
        )
        self.events.append(
            f"[{self.client_id}] READ({path}) [{cache_status}] -> v{read_resp['version']} "
            f"sources={[(s['chunk'], s['datanode']) for s in read_resp['sources']]}"
        )
        return {
            "data": read_resp["data"],
            "version": read_resp["version"],
            "cache": cache_status,
            "sources": read_resp["sources"],
        }

