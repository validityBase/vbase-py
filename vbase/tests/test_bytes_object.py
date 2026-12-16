"""Offline CID compatibility tests for byte streams."""

import io
import unittest
from unittest.mock import Mock

from vbase.core.vbase_object import VBaseBytesObject


class _BinaryFile(io.BufferedReader):
    """A binary file object that fails if it is read line by line."""

    def __iter__(self):
        raise AssertionError("The stream was read line by line.")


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
                    VBaseBytesObject.get_cid_for_stream(iter(chunks)), "0x" + expected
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
                VBaseBytesObject.get_cid_for_stream(chunks),
                VBaseBytesObject.get_cid_for_data(data),
            )

    def test_file_object(self):
        """Hash a binary file object in blocks, not line by line."""
        # The data has no newline bytes, so iterating the stream by line
        # would read all of it at once.
        data = b"\x00" * 10_000
        with _BinaryFile(io.BytesIO(data)) as stream:
            self.assertEqual(
                VBaseBytesObject.get_cid_for_stream(stream),
                VBaseBytesObject.get_cid_for_data(data),
            )
            self.assertFalse(stream.closed)

    def test_would_block_rejected(self):
        """A read that would block raises instead of ending the stream."""
        stream = Mock(spec=["read"])
        stream.read.side_effect = [b"abc", None, b""]
        with self.assertRaises(TypeError):
            VBaseBytesObject.get_cid_for_stream(stream)

    def test_text_stream_rejected(self):
        """Reject a text stream instead of hashing its characters."""
        with self.assertRaises(TypeError):
            VBaseBytesObject.get_cid_for_stream(io.StringIO("abc"))

    def test_stream_failure_propagates(self):
        """Do not return a digest for a truncated stream."""

        def interrupted():
            yield b"partial"
            raise OSError("read failed")

        with self.assertRaises(OSError):
            VBaseBytesObject.get_cid_for_stream(interrupted())
