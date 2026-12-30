"""Tests for Web3HTTPIndexingService that need no node."""

# pylint: disable=protected-access

import functools
import io
import json
import traceback
import unittest
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import requests
from web3 import Web3
from web3.exceptions import Web3RPCError, Web3ValidationError

import vbase.core
from vbase.core.indexing_service import Web3HTTPIndexingService
from vbase.core.web3_http_commitment_service import (
    Web3HTTPCommitmentService,
    _RedactingHTTPProvider,
)

_USER = "0x" + "11" * 20
_TIMESTAMP = 1_700_000_000
_ABI_PATH = Path(vbase.core.__file__).parent / "abi" / "CommitmentService.json"
_RPC_SECRET = "private-rpc-token"
_RPC_URL = f"https://rpc.example/v2/{_RPC_SECRET}"
_HTML_BODY = f"<html>upstream {_RPC_URL} unavailable</html>".encode()


def _add_set_event(block_number: int, n: int) -> dict:
    """Build an AddSet event in the given block."""
    return {
        "blockNumber": block_number,
        "transactionHash": bytes([n]) * 32,
        "args": {"user": _USER, "setCid": bytes([n]) * 32},
    }


def _commitment_service(events: list, get_block) -> MagicMock:
    """Build a commitment service whose node returns events and blocks."""
    cs = MagicMock()
    cs.csc.events.AddSet.get_logs.return_value = events
    cs.w3.eth.chain_id = 84532
    cs.w3.eth.get_block.side_effect = get_block
    cs.convert_timestamp_chain_to_str.side_effect = (
        Web3HTTPCommitmentService.convert_timestamp_chain_to_str
    )
    return cs


class TestFindUserSetsBlockLookups(unittest.TestCase):
    """Test how find_user_sets() reads block timestamps."""

    def test_reads_each_block_once(self):
        """Events in the same block share one block lookup."""
        events = [_add_set_event(10, 1), _add_set_event(10, 2), _add_set_event(11, 3)]
        cs = _commitment_service(
            events,
            lambda block_identifier: {"timestamp": _TIMESTAMP + block_identifier},
        )

        receipts = Web3HTTPIndexingService([cs]).find_user_sets(_USER)

        self.assertEqual(
            cs.w3.eth.get_block.call_args_list,
            [call(block_identifier=10), call(block_identifier=11)],
        )
        self.assertEqual(
            [(r["setCid"], r["timestamp"]) for r in receipts],
            [
                ("0x" + "01" * 32, "2023-11-14 22:13:30+00:00"),
                ("0x" + "02" * 32, "2023-11-14 22:13:30+00:00"),
                ("0x" + "03" * 32, "2023-11-14 22:13:31+00:00"),
            ],
        )

    @patch("retry.api.time.sleep")
    def test_retries_failed_block_lookups(self, sleep_mock):
        """A refused connection or a JSON-RPC error is retried with backoff."""
        cs = _commitment_service(
            [_add_set_event(10, 1)],
            [
                requests.exceptions.ConnectionError("connection refused"),
                Web3RPCError("header not found"),
                {"timestamp": _TIMESTAMP},
            ],
        )

        receipts = Web3HTTPIndexingService([cs]).find_user_sets(_USER)

        self.assertEqual(cs.w3.eth.get_block.call_count, 3)
        self.assertEqual(
            sleep_mock.call_args_list,
            [
                call(Web3HTTPIndexingService.RETRY_DELAY),
                call(
                    Web3HTTPIndexingService.RETRY_DELAY
                    * Web3HTTPIndexingService.RETRY_BACKOFF
                ),
            ],
        )
        self.assertEqual(receipts[0]["timestamp"], "2023-11-14 22:13:20+00:00")


class TestIndexingRequestsThroughTheProvider(unittest.TestCase):
    """Each SDK attempt of an indexing request sends one HTTP request.

    The node answers HTTP 429 or returns malformed response bodies. If the
    provider also retried, the attempts could multiply.
    RETRY_TRIES is set to 3, unlike web3's 5 attempts, so that the count
    also shows which layer retried.
    """

    def setUp(self):
        self.methods: list = []
        self.answer_chain_id = True
        self.html_responses = 0
        self.log_result: list | None = None
        tries_patcher = patch.object(Web3HTTPIndexingService, "RETRY_TRIES", 3)
        tries_patcher.start()
        self.addCleanup(tries_patcher.stop)
        patcher = patch("requests.Session.post", side_effect=self._post)
        patcher.start()
        self.addCleanup(patcher.stop)
        sleep_patcher = patch("time.sleep")
        self.sleep_mock = sleep_patcher.start()
        self.addCleanup(sleep_patcher.stop)
        self.cs = MagicMock()
        self.cs.w3 = Web3(_RedactingHTTPProvider(_RPC_URL))
        abi = json.loads(_ABI_PATH.read_text(encoding="utf-8"))["abi"]
        self.cs.csc = self.cs.w3.eth.contract(address="0x" + "33" * 20, abi=abi)
        self.cs.convert_timestamp_chain_to_str.side_effect = (
            Web3HTTPCommitmentService.convert_timestamp_chain_to_str
        )
        self.indexer = Web3HTTPIndexingService([self.cs])

    def _post(self, *_args, **kwargs) -> requests.Response:
        """Answer chain ID and configured event queries; fail other requests."""
        request = json.loads(kwargs["data"])
        method = request["method"]
        self.methods.append(method)
        if method == "eth_chainId" and self.answer_chain_id:
            result = "0x1"
        elif method == "eth_getLogs" and self.log_result is not None:
            result = self.log_result
        else:
            raise requests.exceptions.HTTPError("429 Too Many Requests")

        response = requests.Response()
        response.status_code = 200
        response.raw = io.BytesIO(b"")
        if method == "eth_getLogs" and self.html_responses:
            self.html_responses -= 1
            response.headers["Content-Type"] = "text/html"
            response._content = _HTML_BODY
        else:
            response.headers["Content-Type"] = "application/json"
            response._content = json.dumps(
                {"jsonrpc": "2.0", "id": request["id"], "result": result}
            ).encode()
        return response

    def _assert_attempts(self, method: str, request) -> None:
        self.methods.clear()
        with self.assertRaises(requests.exceptions.HTTPError):
            request()
        self.assertEqual(
            self.methods.count(method), Web3HTTPIndexingService.RETRY_TRIES
        )

    def test_event_query(self):
        """eth_getLogs for an AddSet event query."""
        self._assert_attempts(
            "eth_getLogs",
            lambda: self.indexer._get_event_logs(
                self.cs.csc.events.AddSet, 0, {"user": _USER}
            ),
        )

    def test_event_query_recovers_from_http_200_html(self):
        """Retry a malformed HTTP 200 response and return a decoded event."""
        self.html_responses = 1
        self.log_result = [
            {
                "address": self.cs.csc.address,
                "topics": [
                    Web3.to_hex(Web3.keccak(text="AddSet(address,bytes32)")),
                    "0x" + "00" * 12 + _USER[2:],
                    "0x" + "01" * 32,
                ],
                "data": "0x",
                "blockNumber": "0xa",
                "transactionHash": "0x" + "01" * 32,
                "transactionIndex": "0x0",
                "blockHash": "0x" + "02" * 32,
                "logIndex": "0x0",
                "removed": False,
            }
        ]

        events = self.indexer._get_event_logs(
            self.cs.csc.events.AddSet, 0, {"user": _USER}
        )

        self.assertEqual(self.methods.count("eth_getLogs"), 2)
        self.sleep_mock.assert_called_once_with(self.indexer.RETRY_DELAY)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["args"]["user"], _USER)
        self.assertEqual(events[0]["args"]["setCid"], bytes([1]) * 32)

    def test_event_query_exhausts_html_retries_with_redacted_error(self):
        """Stop after RETRY_TRIES sends and redact warning and error messages."""
        self.html_responses = self.indexer.RETRY_TRIES
        self.log_result = []

        with self.assertLogs("vbase.core.indexing_service", level="WARNING") as logs:
            with self.assertRaises(json.JSONDecodeError) as raised:
                self.indexer._get_event_logs(
                    self.cs.csc.events.AddSet, 0, {"user": _USER}
                )

        self.assertEqual(self.methods.count("eth_getLogs"), self.indexer.RETRY_TRIES)
        self.assertEqual(
            self.sleep_mock.call_args_list,
            [
                call(self.indexer.RETRY_DELAY),
                call(self.indexer.RETRY_DELAY * self.indexer.RETRY_BACKOFF),
            ],
        )
        self.assertEqual(len(logs.records), self.indexer.RETRY_TRIES - 1)
        self.assertNotIn(_RPC_SECRET, "\n".join(logs.output))
        error = raised.exception
        self.assertIn("https://rpc.example/[REDACTED]", str(error))
        self.assertNotIn(_RPC_SECRET, "".join(traceback.format_exception(error)))

    def test_invalid_event_argument_fails_without_retry(self):
        """An unknown event filter fails during validation before an HTTP query."""
        self.log_result = []
        with self.assertRaises(Web3ValidationError):
            self.indexer._get_event_logs(
                self.cs.csc.events.AddSet, 0, {"unknown": _USER}
            )

        self.assertNotIn("eth_getLogs", self.methods)
        self.sleep_mock.assert_not_called()

    def test_block_lookup(self):
        """eth_getBlockByNumber for the timestamp of an AddSet event."""
        self._assert_attempts(
            "eth_getBlockByNumber",
            lambda: self.indexer._process_add_set_events(
                self.cs, [_add_set_event(10, 1)]
            ),
        )

    def test_chain_id_and_start_block(self):
        """eth_chainId for receipts, and eth_blockNumber for the start block."""
        self.answer_chain_id = False
        # Each receipt builder reads the chain ID before it reads any event.
        for build in (
            self.indexer._process_add_set_events,
            self.indexer._process_add_object_events,
            self.indexer._process_add_set_object_events,
        ):
            with self.subTest(build=build.__name__):
                self._assert_attempts(
                    "eth_chainId", functools.partial(build, self.cs, [])
                )
        self.indexer.n_last_blocks = 10
        self._assert_attempts(
            "eth_blockNumber", lambda: self.indexer._get_from_block(self.cs)
        )


if __name__ == "__main__":
    unittest.main()
