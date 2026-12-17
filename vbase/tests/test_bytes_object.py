"""Offline CID compatibility tests for byte streams."""

import io
import unittest
from unittest.mock import Mock, patch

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

    def test_file_reads_are_bounded(self):
        """Request at most 1 MiB per read, including the final partial block."""
        block_size = 1024 * 1024
        data = b"a" * block_size + b"tail"
        with (
            io.BytesIO(data) as stream,
            patch.object(stream, "read", wraps=stream.read) as read,
        ):
            cid = VBaseBytesObject.get_cid_for_stream(stream)
            self.assertGreaterEqual(read.call_count, 2)
            for request in read.call_args_list:
                size = request.args[0] if request.args else -1
                self.assertGreater(size, 0)
                self.assertLessEqual(size, block_size)
            self.assertEqual(cid, VBaseBytesObject.get_cid_for_data(data))

    def test_file_reads_from_current_position(self):
        """Hash only the unread suffix of a positioned stream."""
        prefix = b"skip this prefix"
        with io.BytesIO(prefix + b"abc") as stream:
            stream.seek(len(prefix))
            self.assertEqual(
                VBaseBytesObject.get_cid_for_stream(stream),
                VBaseBytesObject.get_cid_for_data(b"abc"),
            )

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
