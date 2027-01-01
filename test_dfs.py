"""Automated TCP socket tests for Lecture 12 — NFS/HDFS Simulator."""

import time
import unittest

from dfs_client import DFSClient
from dfs_server import DFSMetadataServer


class TestLecture12(unittest.TestCase):
    def setUp(self) -> None:
        self.server = DFSMetadataServer(host="127.0.0.1", port=0, chunk_size=16, replication_factor=2)
        self.port = self.server.start()
        self.c1 = DFSClient("C1", "127.0.0.1", self.port, attr_ttl=0.2)
        self.c2 = DFSClient("C2", "127.0.0.1", self.port, attr_ttl=0.2)
        self.c3 = DFSClient("C3", "127.0.0.1", self.port, attr_ttl=0.2)

    def tearDown(self) -> None:
        self.server.stop()

    def test_opaque_handle_lookup_and_tamper_rejection(self) -> None:
        w = self.c1.write_and_close("/a/b.txt", "hello world 1234567890")
        lookup = self.c2.rpc("LOOKUP", path="/a/b.txt")
        self.assertTrue(lookup["ok"])
        self.assertEqual(lookup["handle"], w["handle"])

        tampered = self.c2.rpc("GETATTR", handle="dGFtcGVyZWQtaGFuZGxl")
        self.assertFalse(tampered["ok"])
        self.assertIn("ESTALE", tampered["error"])

    def test_close_to_open_ttl_cache_hit_and_mtime_invalidation(self) -> None:
        self.c1.write_and_close("/doc.txt", "version-one-data-here")
        cold = self.c2.read_file("/doc.txt")
        self.assertEqual(cold["cache"], "COLD_MISS")

        hit = self.c2.read_file("/doc.txt")
        self.assertEqual(hit["cache"], "HIT_TTL")

        # Expire TTL without changes -> REVALIDATED without full READ
        time.sleep(0.25)
        reval = self.c2.read_file("/doc.txt")
        self.assertEqual(reval["cache"], "REVALIDATED")

        # Client-3 writes new version -> after TTL expires, Client-2 invalidates & refetches
        self.c3.write_and_close("/doc.txt", "version-two-updated-by-c3")
        time.sleep(0.25)
        refetched = self.c2.read_file("/doc.txt")
        self.assertEqual(refetched["cache"], "INVALIDATED_REFETCH")
        self.assertEqual(refetched["data"], "version-two-updated-by-c3")
        self.assertEqual(refetched["version"], 2)

    def test_hdfs_2x_chunking_failover_read_and_heal_replication(self) -> None:
        content = "0123456789abcdef" * 3  # 48 bytes -> 3 chunks of 16 bytes
        w = self.c1.write_and_close("/big.bin", content)
        self.assertEqual(len(w["chunks"]), 3)
        for locs in w["chunks"].values():
            self.assertEqual(len(set(locs)), 2)

        # Kill DN1 -> Client-2 must still read full content via surviving replicas
        self.c1.rpc("FAIL_DATANODE", node_id="DN1")
        r = self.c2.read_file("/big.bin")
        self.assertEqual(r["data"], content)
        for src in r["sources"]:
            self.assertNotEqual(src["datanode"], "DN1")

        # Heal replication -> every chunk restored back to 2 alive replicas (DN2 & DN3)
        heal = self.c1.rpc("HEAL_REPLICATION")
        self.assertTrue(heal["ok"])
        self.assertGreater(len(heal["healed"]), 0)
        for locs in heal["chunk_locations"].values():
            self.assertEqual(len(set(locs)), 2)
            self.assertNotIn("DN1", locs)


if __name__ == "__main__":
    unittest.main(verbosity=2)

