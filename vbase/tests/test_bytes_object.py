"""Offline CID compatibility tests for byte streams."""

import io
import os
import socket
import tarfile
import tempfile
import unittest
from http.client import HTTPResponse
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

    def test_bounded_reads_without_readinto(self):
        """Read an older S3-style body in bounded blocks until EOF."""
        for data in (b"", b"x" * (2**21 + 1)):
            with self.subTest(length=len(data)):
                stream = Mock(spec=["read"])
                stream.read.side_effect = io.BytesIO(data).read
                self.assertEqual(
                    VBaseBytesObject.get_cid_for_stream(stream),
                    VBaseBytesObject.get_cid_for_data(data),
                )
                sizes = [call.args[0] for call in stream.read.call_args_list]
                self.assertGreater(min(sizes), 0)
                if data:
                    self.assertLess(max(sizes), len(data))

    def test_read_error_without_readinto(self):
        """A short response must not produce a partial CID."""
        stream = Mock(spec=["read"])
        stream.read.side_effect = [b"partial", OSError("incomplete response")]
        with self.assertRaisesRegex(OSError, "incomplete response"):
            VBaseBytesObject.get_cid_for_stream(stream)

    def test_tar_member_without_descriptor(self):
        """A TAR member exposes fileno but may have no backing descriptor."""
        data = b"abc"
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w") as output:
            member = tarfile.TarInfo("data.bin")
            member.size = len(data)
            output.addfile(member, io.BytesIO(data))
        archive.seek(0)
        with tarfile.open(fileobj=archive) as source:
            with source.extractfile("data.bin") as stream:
                self.assertEqual(
                    VBaseBytesObject.get_cid_for_stream(stream),
                    VBaseBytesObject.get_cid_for_data(data),
                )

    def test_unavailable_descriptor(self):
        """A readable response may raise OSError from fileno()."""
        stream = Mock(spec=["read", "fileno"])
        stream.fileno.side_effect = OSError("no descriptor")
        stream.read.side_effect = [b"abc", b""]
        self.assertEqual(
            VBaseBytesObject.get_cid_for_stream(stream),
            VBaseBytesObject.get_cid_for_data(b"abc"),
        )

    def test_spooled_file_stays_in_memory(self):
        """Computing a CID must not force a small file to disk."""
        with tempfile.SpooledTemporaryFile(max_size=1024) as stream:
            stream.write(b"abc")
            stream.seek(0)
            with patch.object(stream, "rollover", side_effect=AssertionError):
                self.assertEqual(
                    VBaseBytesObject.get_cid_for_stream(stream),
                    VBaseBytesObject.get_cid_for_data(b"abc"),
                )

    def test_read_does_not_require_working_readinto(self):
        """A response may expose readinto even when its transport does not."""

        class Response:
            """Only read(size) is usable."""

            def __init__(self):
                self.chunks = iter((b"a", b"bc", b""))

            def read(self, size: int) -> bytes:
                """Return short chunks."""
                return next(self.chunks)[:size]

            def readinto(self, buffer):
                """Unsupported by the underlying transport."""
                raise NotImplementedError

        stream = Response()
        self.assertEqual(
            VBaseBytesObject.get_cid_for_stream(stream),
            VBaseBytesObject.get_cid_for_data(b"abc"),
        )

    def test_would_block_is_not_eof(self):
        """Reject pending reads, including those after partial data."""
        for prefix in ([], [b"abc"]):
            with self.subTest(prefix=prefix):
                stream = Mock(spec=["read"])
                stream.read.side_effect = [*prefix, None, b""]
                with self.assertRaises(BlockingIOError):
                    VBaseBytesObject.get_cid_for_stream(stream)
                self.assertEqual(stream.read.call_count, len(prefix) + 1)

    def test_raw_readinto_would_block(self):
        """RawIOBase.read delegates to readinto and can return None."""
        with io.RawIOBase() as stream:
            with patch.object(stream, "readinto", return_value=None):
                with self.assertRaises(BlockingIOError):
                    VBaseBytesObject.get_cid_for_stream(stream)

    def test_socket_timeout_stream(self):
        """A positive timeout still gives synchronous reads."""
        for buffering in (0, -1):
            with self.subTest(buffering=buffering):
                reader, writer = socket.socketpair()
                with reader, writer:
                    reader.settimeout(1)
                    writer.sendall(b"abc")
                    writer.shutdown(socket.SHUT_WR)
                    with reader.makefile("rb", buffering=buffering) as stream:
                        self.assertEqual(
                            VBaseBytesObject.get_cid_for_stream(stream),
                            VBaseBytesObject.get_cid_for_data(b"abc"),
                        )

    def test_http_response_with_timeout(self):
        """Hash the response body even when its socket uses a timeout."""
        reader, writer = socket.socketpair()
        with reader, writer:
            reader.settimeout(1)
            writer.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc")
            with HTTPResponse(reader) as response:
                response.begin()
                self.assertEqual(
                    VBaseBytesObject.get_cid_for_stream(response),
                    VBaseBytesObject.get_cid_for_data(b"abc"),
                )

    def test_windows_socket_handles_are_not_file_descriptors(self):
        """Windows sockets must work with or without os.get_blocking."""
        for has_get_blocking in (False, True):
            for timeout in (None, 1, 0):
                with self.subTest(has_get_blocking=has_get_blocking, timeout=timeout):
                    reader, writer = socket.socketpair()
                    with reader, writer, patch("vbase.core.vbase_object.os") as win:
                        win.name = "nt"
                        if not has_get_blocking:
                            del win.get_blocking
                        win.fstat.side_effect = OSError("Invalid file descriptor")
                        reader.settimeout(timeout)
                        writer.sendall(b"abc")
                        writer.shutdown(socket.SHUT_WR)
                        with reader.makefile("rb") as stream:
                            if timeout == 0:
                                with self.assertRaises(BlockingIOError):
                                    VBaseBytesObject.get_cid_for_stream(stream)
                                self.assertEqual(stream.read(3), b"abc")
                            else:
                                self.assertEqual(
                                    VBaseBytesObject.get_cid_for_stream(stream),
                                    VBaseBytesObject.get_cid_for_data(b"abc"),
                                )
                        win.fstat.assert_not_called()

    def test_nonblocking_socket_rejected_before_reading(self):
        """A zero timeout must not allow even a ready socket to be consumed."""
        reader, writer = socket.socketpair()
        with reader, writer:
            reader.setblocking(False)
            writer.sendall(b"abc")
            with reader.makefile("rb") as stream:
                with self.assertRaises(BlockingIOError):
                    VBaseBytesObject.get_cid_for_stream(stream)
                self.assertEqual(stream.read(3), b"abc")

    @unittest.skipUnless(os.name == "posix", "Requires POSIX pipe descriptors")
    def test_nonblocking_pipe_rejected_before_reading(self):
        """Reject a non-blocking descriptor even when data is ready."""
        reader, writer = os.pipe()
        with os.fdopen(reader, "rb", buffering=0) as stream:
            with os.fdopen(writer, "wb") as output:
                output.write(b"abc")
            os.set_blocking(reader, False)
            with self.assertRaises(BlockingIOError):
                VBaseBytesObject.get_cid_for_stream(stream)
            self.assertEqual(stream.read(), b"abc")

    def test_bytes_io_uses_entire_buffer_without_mutable_view(self):
        """Hash all bytes without requesting a writable copy or moving the cursor."""

        class SharedBuffer(io.BytesIO):
            """Reject writable views that can copy a shared buffer."""

            def getbuffer(self):
                raise AssertionError("Unexpected writable buffer export")

        with SharedBuffer(b"abc") as stream:
            stream.seek(1)
            self.assertEqual(
                VBaseBytesObject.get_cid_for_stream(stream),
                VBaseBytesObject.get_cid_for_data(b"abc"),
            )
            self.assertEqual(stream.tell(), 1)

    def test_text_stream_rejected(self):
        """Reject a text stream instead of hashing its characters."""
        with self.assertRaises(ValueError):
            VBaseBytesObject.get_cid_for_stream(io.StringIO("abc"))

    def test_stream_failure_propagates(self):
        """Do not return a digest for a truncated stream."""

        def interrupted():
            yield b"partial"
            raise OSError("read failed")

        with self.assertRaises(OSError):
            VBaseBytesObject.get_cid_for_stream(interrupted())
