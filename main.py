"""Lecture 12 — Distributed File System (NFS/HDFS) Socket Simulator (Server + 3 Clients)."""

from __future__ import annotations

import time

from dfs_client import DFSClient
from dfs_server import DFSMetadataServer


def main() -> None:
    print("=" * 88)
    print("INT1405 Lecture 12 — Distributed File System (NFS Handles + Close-to-Open + HDFS 2x)")
    print("=" * 88)

    server = DFSMetadataServer(host="127.0.0.1", port=0, chunk_size=32, replication_factor=2)
    port = server.start()
    print(f"Socket Metadata/VFS Server listening on 127.0.0.1:{port} (chunk=32B, replication=2x)")

    try:
        c1 = DFSClient("Client-1", "127.0.0.1", port, attr_ttl=0.4)
        c2 = DFSClient("Client-2", "127.0.0.1", port, attr_ttl=0.4)
        c3 = DFSClient("Client-3", "127.0.0.1", port, attr_ttl=0.4)

        # 1. NFS VFS Creation + Opaque File Handle + HDFS 2x Chunk Slicing
        print("\n[1] NFS VFS WRITE & HDFS 2x CHUNK SLICING (Client-1)")
        payload_v1 = "INT1405-DFS-Lab: Distributed file chunking across simulated DataNodes (v1)."
        w1 = c1.write_and_close("/project/report.txt", payload_v1)
        print(f"  Handle: {w1['handle']} | size={w1['size']}B | chunks={w1['chunks']}")

        # 2. Close-to-Open Caching & TTL Attribute Validation (Client-2 & Client-3)
        print("\n[2] CLOSE-TO-OPEN CACHING, TTL HIT & MTIME CACHE INVALIDATION (Client-2 & Client-3)")
        r_cold = c2.read_file("/project/report.txt")
        r_hit = c2.read_file("/project/report.txt")
        print(f"  Client-2 1st read: cache={r_cold['cache']} v{r_cold['version']}")
        print(f"  Client-2 2nd read: cache={r_hit['cache']} v{r_hit['version']} (0 network RPCs)")

        # Client-3 updates file and flushes on close()
        payload_v2 = "INT1405-DFS-Lab: Updated by Client-3 using Close-to-Open flush (v2)!!!!!!!!"
        c3.write_and_close("/project/report.txt", payload_v2)
        time.sleep(0.45)  # Expire Client-2's 0.4s attribute TTL
        r_inval = c2.read_file("/project/report.txt")
        print(f"  Client-2 post-TTL read: cache={r_inval['cache']} v{r_inval['version']} -> '{r_inval['data'][:46]}...'")

        # 3. HDFS DataNode Failure Failover Read & 2x Re-Replication Recovery
        print("\n[3] HDFS DATANODE FAILURE (DN1 DOWN) -> FAILOVER READ -> 2x RE-REPLICATION HEAL")
        c1.rpc("FAIL_DATANODE", node_id="DN1")
        time.sleep(0.45)
        r_failover = c1.read_file("/project/report.txt")
        print(f"  Client-1 failover read with DN1 DOWN: OK! served from {[(s['chunk'], s['datanode']) for s in r_failover['sources']]}")
        heal = c1.rpc("HEAL_REPLICATION")
        print(f"  NameNode HEAL_REPLICATION restored 2x factor: {heal['healed']}")
        print(f"  Final chunk map (all alive DN2/DN3): {heal['chunk_locations']}")

        print("\n[4] SERVER RPC INTERACTION TRACE")
        for line in server.rpc_log:
            print(" ", line)
    finally:
        server.stop()


if __name__ == "__main__":
    main()

