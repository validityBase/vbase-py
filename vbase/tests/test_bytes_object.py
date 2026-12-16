"""Offline CID compatibility tests for byte streams."""

import unittest

from vbase.core.vbase_object import VBaseBytesObject


class TestBytesObject(unittest.TestCase):
    """Check canonical SHA3-256 encoding and streaming behavior."""

    def test_known_vectors(self):
        """Check empty and abc digests independently of the SDK."""
        for chunks, expected in (
            ([], "a7ffc6f8bf1ed76651c14756a061d662f580ff4de43b49fa82d80a4b80f8434a"),
            (
                [b"a", b"", b"bc"],
                "3a985da74fe225b2045c172d6bd390bd855f086e3e9d525b46bfe24511431532",
            ),
        ):
            with self.subTest(chunks=chunks):
                self.assertEqual(
                    VBaseBytesObject.get_cid_for_chunks(iter(chunks)), "0x" + expected
                )
                self.assertEqual(
                    VBaseBytesObject.get_cid_for_data(b"".join(chunks)), "0x" + expected
                )

    def test_binary_boundaries(self):
        """Changing chunk boundaries preserves binary content."""
        data = bytes(range(256)) * 4096 + b"\xef\xbb\xbf\r\n"
        for size in (137, 1024 * 1024, len(data)):
            chunks = (data[i : i + size] for i in range(0, len(data), size))
            self.assertEqual(
                VBaseBytesObject.get_cid_for_chunks(chunks),
                VBaseBytesObject.get_cid_for_data(data),
            )

    def test_stream_failure_propagates(self):
        """Do not return a digest for a truncated stream."""

        def interrupted():
            yield b"partial"
            raise OSError("read failed")

        with self.assertRaises(OSError):
            VBaseBytesObject.get_cid_for_chunks(interrupted())
