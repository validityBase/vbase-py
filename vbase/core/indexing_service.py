"""The vbase indexing service module provides access to various indexing services
for previously submitted commitments.
Such services enable queries of past commitments.
"""

import json
import logging
import os
from abc import ABC
from typing import Any, Callable, List, Optional, Union, cast

from dotenv import load_dotenv
from retry.api import retry_call
from web3.contract.contract import ContractEvent
from web3.exceptions import Web3RPCError

from vbase.core.commitment_service import CommitmentService
from vbase.core.forwarder_commitment_service import ForwarderCommitmentService
from vbase.core.forwarder_commitment_service_test import ForwarderCommitmentServiceTest
from vbase.core.web3_http_commitment_service import (
    Web3HTTPCommitmentService,
    _caller_retries,
)
from vbase.core.web3_http_commitment_service_test import Web3HTTPCommitmentServiceTest
from vbase.utils.crypto_utils import (
    bytes_to_hex_str,
    bytes_to_hex_str_auto,
    hex_str_to_bytes,
)
from vbase.utils.log import RedactUrlsFilter, get_default_logger

_LOG = get_default_logger(__name__)
_LOG.setLevel(logging.INFO)
# Retry warnings include provider errors, which can include credential-bearing URLs.
_LOG.addFilter(RedactUrlsFilter())


# The indexing service will grow to have more features
# but currently has few methods.
# pylint: disable=too-few-public-methods
class IndexingService(ABC):
    """Base indexing operations.
    Various indexing services may provide a subset of the below operations that they support.
    """

    @staticmethod
    def create_instance_from_json_descriptor(is_json: str) -> "IndexingService":
        """Creates an instance initialized from a JSON descriptor.
        This method is especially useful for constructing complex
        indexers using multiple commitment service defined using complex JSON.

        :param is_json: The JSON string with the initialization data.
        :return: The IndexingService created.
        """
        raise NotImplementedError()

    @staticmethod
    def create_instance_from_env_json_descriptor(
        dotenv_path: Union[str, None] = None,
    ) -> "IndexingService":
        """Creates an instance initialized from an environment variable
        containing a JSON descriptor.
        Syntactic sugar for initializing a new indexing service object using settings
        stored in a .env file or in environment variables.
        This method is especially useful for constructing complex
        indexers using multiple commitment service defined using complex JSON.

        :param dotenv_path: Path to the .env file.
            If path is not specified, does not load the .env file.
        :return: The IndexingService created.
        """
        raise NotImplementedError()

    @staticmethod
    def create_instance_from_commitment_service(
        commitment_service: CommitmentService,
        node_rpc_url: Optional[str] = None,
    ) -> "IndexingService":
        """Create an indexing service from a commitment service.

        For a forwarder, read the contract address from
        ``get_commitment_service_data()`` and query events directly through
        the selected node. For a Web3 commitment service, reuse its connection.
        See `Indexing and Node Requirements
        <https://github.com/validityBase/vbase-py/blob/main/README.md#indexing-and-node-requirements>`_
        for endpoint requirements.

        :param commitment_service: The commitment service used.
        :param node_rpc_url: Optional node RPC URL to use instead of the one
            returned by the forwarder. Applies only to forwarder commitment
            services; a Web3 commitment service already uses its own node.
            The caller is responsible for supplying a node on the forwarder's
            chain. The SDK does not check this; a node on another chain
            returns empty query results rather than an error.
        :return: The IndexingService created.
        """
        if node_rpc_url is not None and not node_rpc_url:
            raise ValueError("node_rpc_url must be a non-empty URL or None.")
        if isinstance(
            commitment_service,
            (Web3HTTPCommitmentService, Web3HTTPCommitmentServiceTest),
        ):
            if node_rpc_url is not None:
                raise ValueError(
                    "node_rpc_url applies only to forwarder commitment services; "
                    "a Web3 commitment service already uses its own node."
                )
            # This is the trivial case where we pass through the commitment_service.
            return Web3HTTPIndexingService([commitment_service])

        assert isinstance(
            commitment_service,
            (ForwarderCommitmentService, ForwarderCommitmentServiceTest),
        )
        # Read the contract address even when the caller supplies a node URL.
        commitment_service_data = commitment_service.get_commitment_service_data()
        if "commitment_service_address" not in commitment_service_data:
            raise ValueError("Forwarder did not return commitment_service_address.")
        if node_rpc_url is None:
            node_rpc_url = commitment_service_data.get("node_rpc_url")
            if not node_rpc_url:
                raise ValueError("Forwarder did not return node_rpc_url.")
        # Pass only the documented fields so new forwarder response fields
        # cannot break construction. The forwarder returns no middleware
        # options, so inject_geth_poa_middleware keeps its default. Serving a
        # proof-of-authority chain requires adding the option to the forwarder
        # response and to this call.
        return Web3HTTPIndexingService(
            [
                Web3HTTPCommitmentService(
                    node_rpc_url=node_rpc_url,
                    commitment_service_address=commitment_service_data[
                        "commitment_service_address"
                    ],
                )
            ]
        )

    def find_user_sets(self, user: str) -> List[dict]:
        """Returns the list of receipts for user set commitments
        for a given user.

        :param user: The address for the user who made the commitments.
        :return: The list of commitment receipts for all user set commitments.
        """
        raise NotImplementedError()

    def find_user_objects(self, user: str, return_set_cids: bool = False) -> List[dict]:
        """Returns the list of receipts for user object commitments
        for a given user.
        Finds and returns individual object commitments irrespective of the set
        they may have been committed to.

        :param user: The address for the user who made the commitments.
        :param return_set_cids: If True, return the set CIDs, if any, for the objects.
        :return: The list of commitment receipts for all user object commitments.
        """
        raise NotImplementedError()

    def find_user_set_objects(self, user: str, set_cid: str) -> List[dict]:
        """Returns the list of receipts for user set object commitments
        for a given user and set CID.

        :param user: The address for the user who made the commitments.
        :param set_cid: The CID for the set containing the objects.
        :return: The list of commitment receipts for all user set object commitments.
        """
        raise NotImplementedError()

    def find_last_user_set_object(self, user: str, set_cid: str) -> Union[dict, None]:
        """Returns the last/latest receipt, if any, for user set object commitments
        for a given user and set CID.

        :param user: The address for the user who made the commitment.
        :param set_cid: The CID for the set containing the object.
        :return: The receipt for the latest object commitment within the set, or None.
        """
        raise NotImplementedError()

    def find_objects(
        self, object_cids: List[str], return_set_cids: bool = False
    ) -> List[dict]:
        """Returns the list of receipts for object commitments
        for a list of object CIDs.
        Finds and returns individual object commitments irrespective of the set
        they may have been committed to.

        :param object_cids: The CIDs for the objects to search.
        :param return_set_cids: If True, return the set CIDs, if any, for the objects.
        :return: The list of commitment receipts for all object commitments.
        """
        raise NotImplementedError()

    def find_object(self, object_cid: str, return_set_cids: bool = False) -> List[dict]:
        """Returns the list of receipts for object commitments
        for a single object CID.
        Finds and returns individual object commitments irrespective of the set
        they may have been committed to.

        :param object_cid: The CID for the objects to search.
        :param return_set_cids: If True, return the set CIDs, if any, for the objects.
        :return: The list of commitment receipts for all object commitments.
        """
        raise NotImplementedError()

    def find_last_object(
        self, object_cid: str, return_set_cid: bool = False
    ) -> Union[dict, None]:
        """Returns the last/latest receipt, if any, for object commitments.
        Finds and returns individual object commitment irrespective of the set
        it may have been committed to.

        :param object_cid: The CID for the object for search.
        :param return_set_cid: If True, return the set CIDs, if any, for the object.
        :return: The commitment receipt for the last/latest object commitment.
        """
        raise NotImplementedError()


# pylint: disable=too-few-public-methods
class Web3HTTPIndexingService(IndexingService):
    """Indexing service accessible using Web3.HTTPProvider.
    Wraps RPC node event indexing to support commitment indexing operations.
    """

    # Retry settings for the indexing service's node requests; see _retry_node_call().
    RETRY_TRIES = 5
    RETRY_DELAY = 2
    RETRY_BACKOFF = 2

    def __init__(self, commitment_services: List[Web3HTTPCommitmentService]):
        self.commitment_services = commitment_services
        self.n_last_blocks = None

    @staticmethod
    def create_instance_from_json_descriptor(is_json: str) -> "Web3HTTPIndexingService":
        # Process the environment variable and create the defined commitment services.
        is_dict = json.loads(is_json)
        cs_list = []
        _LOG.info(
            "Initializing indexing service. commitment_service_count=%d",
            len(is_dict["commitment_services"]),
        )
        for cs_dict in is_dict["commitment_services"]:
            cs_class = cs_dict["class"]
            cs_init_args = cs_dict["init_args"]
            if cs_class == "Web3HTTPCommitmentService":
                cs_list.append(Web3HTTPCommitmentService(**cs_init_args))
            elif cs_class == "Web3HTTPCommitmentServiceTest":
                cs_list.append(Web3HTTPCommitmentServiceTest(**cs_init_args))
            else:
                raise NotImplementedError()

        # Initialize and return an indexing service with the above commitment services.
        indexing_service = Web3HTTPIndexingService(cs_list)
        return indexing_service

    @staticmethod
    def create_instance_from_env_json_descriptor(
        dotenv_path: Union[str, None] = None,
    ) -> "Web3HTTPIndexingService":
        # Load .env file if it exists.
        if dotenv_path:
            load_dotenv(dotenv_path, verbose=True, override=True)

        # We expect to find the environment variable defining the indexing service.
        is_json = os.getenv("VBASE_INDEXING_SERVICE_JSON_DESCRIPTOR")
        if is_json is None:
            raise EnvironmentError(
                "Missing required environment variable VBASE_INDEXING_SERVICE_JSON_DESCRIPTOR"
            )
        return Web3HTTPIndexingService.create_instance_from_json_descriptor(is_json)

    def _process_add_set_events(
        self, cs: Web3HTTPCommitmentService, events: List[dict]
    ) -> List[dict]:
        """A worker function to get AddSet receipts from events."""
        # Return chain_id with each receipt.
        # We may have multiple commitment services
        # connected to different chains and clients may not be able to uniquely
        # identify transactions without the chain_id.
        chain_id = self._get_chain_id(cs)
        # AddSet events have no timestamp, so read it from each event's block.
        # Several events can share a block; read each block once.
        block_timestamps: dict = {}
        cs_receipts = []
        for event in events:
            block_number = event["blockNumber"]
            if block_number not in block_timestamps:
                block = self._retry_node_call(
                    cs.w3.eth.get_block, block_identifier=block_number
                )
                block_timestamps[block_number] = block["timestamp"]
            cs_receipts.append(
                {
                    "chainId": chain_id,
                    "transactionHash": bytes_to_hex_str_auto(event["transactionHash"]),
                    "user": event["args"]["user"],
                    "setCid": bytes_to_hex_str(event["args"]["setCid"]),
                    "timestamp": cs.convert_timestamp_chain_to_str(
                        block_timestamps[block_number]
                    ),
                }
            )
        return cs_receipts

    def _retry_node_call(self, node_call: Callable[..., Any], **kwargs: Any) -> Any:
        """Call a node function, retrying failed requests with backoff.

        Transport errors (requests exceptions are OSErrors), malformed JSON
        responses (JSONDecodeError), and JSON-RPC error responses from the node
        (Web3RPCError) are retried. A block that the node does not have yet raises
        BlockNotFound, a Web3RPCError, so it is retried too. Other errors, such
        as web3 validation errors for invalid arguments, fail immediately.
        The HTTP provider of Web3HTTPCommitmentService redacts URLs in these
        errors, so the error raised after the last retry does not
        show URL credentials. The provider sends each request once here
        (see _caller_retries), so its retries and these do not multiply.

        :param node_call: The function that sends the node request.
        :param kwargs: Keyword arguments for node_call.
        :return: The value that node_call returns.
        """

        def attempt() -> Any:
            with _caller_retries():
                return node_call(**kwargs)

        return retry_call(
            attempt,
            exceptions=(OSError, json.JSONDecodeError, Web3RPCError),
            tries=self.RETRY_TRIES,
            delay=self.RETRY_DELAY,
            backoff=self.RETRY_BACKOFF,
            logger=_LOG,
        )

    def _get_chain_id(self, cs: Web3HTTPCommitmentService) -> int:
        """Read the chain ID of a commitment service's node, with retries."""
        return self._retry_node_call(lambda: cs.w3.eth.chain_id)

    def _get_event_logs(
        self, event: ContractEvent, from_block: int, argument_filters: dict
    ) -> List[dict]:
        """Get matching events with eth_getLogs, retrying failed requests.

        eth_getLogs is stateless, so it works with load-balanced endpoints
        that do not preserve eth_newFilter state between requests.
        Failed requests are retried as described in _retry_node_call.
        """
        return self._retry_node_call(
            event.get_logs,
            argument_filters=argument_filters,
            from_block=from_block,
            to_block="latest",
        )

    def _get_from_block(self, commitment_service: Web3HTTPCommitmentService) -> int:
        """Get the 'from_block' filter for event queries."""
        if self.n_last_blocks is None:
            return 0
        block_number = self._retry_node_call(
            lambda: commitment_service.w3.eth.block_number
        )
        # Clamp at the genesis block for chains shorter than n_last_blocks.
        return max(0, block_number - self.n_last_blocks)

    def find_user_sets(self, user: str) -> List[dict]:
        # Find events across all commitment services.
        receipts = []
        for cs in self.commitment_services:
            events = self._get_event_logs(
                cast(ContractEvent, cs.csc.events.AddSet),
                from_block=self._get_from_block(cs),
                argument_filters={
                    "user": user,
                },
            )
            # Build the commitment receipts from the events.
            cs_receipts = self._process_add_set_events(cs, events)
            receipts += cs_receipts

        # Sort receipts by timestamp.
        # This is essential since we may have iterated
        # over multiple commitment services above.
        receipts = sorted(receipts, key=lambda x: x["timestamp"])

        return receipts

    def _process_add_object_events(
        self, cs: Web3HTTPCommitmentService, events: List[dict]
    ) -> List[dict]:
        """A worker function to get AddObject receipts from events."""
        chain_id = self._get_chain_id(cs)
        cs_receipts = [
            {
                "chainId": chain_id,
                "transactionHash": bytes_to_hex_str_auto(event["transactionHash"]),
                "user": event["args"]["user"],
                "objectCid": bytes_to_hex_str(event["args"]["objectCid"]),
                "timestamp": cs.convert_timestamp_chain_to_str(
                    event["args"]["timestamp"]
                ),
            }
            for event in events
        ]
        return cs_receipts

    def _process_add_set_object_events(
        self, cs: Web3HTTPCommitmentService, events: List[dict]
    ) -> List[dict]:
        """A worker function to get AddSetObject receipts from events."""
        chain_id = self._get_chain_id(cs)
        cs_receipts = [
            {
                "chainId": chain_id,
                "transactionHash": bytes_to_hex_str_auto(event["transactionHash"]),
                "user": event["args"]["user"],
                "setCid": bytes_to_hex_str(event["args"]["setCid"]),
                "objectCid": bytes_to_hex_str(event["args"]["objectCid"]),
                "timestamp": cs.convert_timestamp_chain_to_str(
                    event["args"]["timestamp"]
                ),
            }
            for event in events
        ]
        return cs_receipts

    def _join_receipts_on_object_cid(
        self, receipts: List[dict], set_receipts: List[dict]
    ) -> List[dict]:
        # Join the object and set object commitments.
        # Join receipts and set_receipts on (chainId, transactionHash, objectCid).
        # This is a simple O(n^2) join.
        # We could use a more efficient join by pre-sorting.
        # If this becomes a performance bottleneck, we will have to optimize.
        # This should not be necessary as the runtime should be dominated
        # by node RPC calls above.
        for receipt in receipts:
            for set_receipt in set_receipts:
                # TODO: Consider a single tx with multiple (objectCid, setCid) commitments.
                # This is not expected in the normal course of operation, but may change.
                # Strictly speaking, consecutive events can be thus joined
                # since they are emitted by a single addSetObject() call.
                # We can handle this with an index for multiple (objectCid, setCid) commitments.
                if (
                    receipt["chainId"] == set_receipt["chainId"]
                    and receipt["transactionHash"] == set_receipt["transactionHash"]
                    and receipt["objectCid"] == set_receipt["objectCid"]
                ):
                    receipt["setCid"] = set_receipt["setCid"]
                    break

        return receipts

    def find_user_objects(self, user: str, return_set_cids=False) -> List[dict]:
        # The operation is similar to find_user_sets and find_objects.

        receipts = []
        set_receipts = []
        argument_filters = {"user": user}
        # Find receipts across all commitment services.
        for cs in self.commitment_services:
            # Use one start block for both queries so that the set CID join
            # covers the same block range as the object commitments.
            from_block = self._get_from_block(cs)
            events = self._get_event_logs(
                cast(ContractEvent, cs.csc.events.AddObject),
                from_block=from_block,
                argument_filters=argument_filters,
            )
            receipts += self._process_add_object_events(cs, events)
            if return_set_cids:
                events = self._get_event_logs(
                    cast(ContractEvent, cs.csc.events.AddSetObject),
                    from_block=from_block,
                    argument_filters=argument_filters,
                )
                set_receipts += self._process_add_set_object_events(cs, events)

        if return_set_cids:
            receipts = self._join_receipts_on_object_cid(receipts, set_receipts)

        receipts = sorted(receipts, key=lambda x: x["timestamp"])

        return receipts

    def find_user_set_objects(self, user: str, set_cid: str) -> List[dict]:
        # The operation is similar to find_user_sets.

        receipts = []
        for cs in self.commitment_services:
            events = self._get_event_logs(
                cast(ContractEvent, cs.csc.events.AddSetObject),
                from_block=self._get_from_block(cs),
                argument_filters={
                    "user": user,
                    "setCid": hex_str_to_bytes(set_cid),
                },
            )
            cs_receipts = self._process_add_set_object_events(cs, events)
            receipts += cs_receipts

        receipts = sorted(receipts, key=lambda x: x["timestamp"])

        return receipts

    def find_last_user_set_object(self, user: str, set_cid: str) -> Union[dict, None]:
        # TODO: This implementation is horribly inefficient.
        # There does not appear to be a simple and clean way
        # to get the latest event for a given filter on EVM blockchains.
        # Long-term, we will have to search for events after a given timestamp.
        # Longer-term, this will be superseded by higher-performance indexing services.
        receipts = self.find_user_set_objects(user, set_cid)
        return receipts[-1] if receipts is not None and len(receipts) > 0 else None

    def find_objects(self, object_cids: List[str], return_set_cids=False) -> List[dict]:
        # The operation is similar to find_user_sets.

        receipts = []
        set_receipts = []
        # For some reason Web3 does not convert object_cid to a byte strings,
        # so we must convert it explicitly.
        argument_filters = {
            "objectCid": [hex_str_to_bytes(object_cid) for object_cid in object_cids],
        }
        # Find receipts across all commitment services.
        for cs in self.commitment_services:
            # Use one start block for both queries so that the set CID join
            # covers the same block range as the object commitments.
            from_block = self._get_from_block(cs)
            events = self._get_event_logs(
                cast(ContractEvent, cs.csc.events.AddObject),
                from_block=from_block,
                argument_filters=argument_filters,
            )
            receipts += self._process_add_object_events(cs, events)
            if return_set_cids:
                events = self._get_event_logs(
                    cast(ContractEvent, cs.csc.events.AddSetObject),
                    from_block=from_block,
                    argument_filters=argument_filters,
                )
                set_receipts += self._process_add_set_object_events(cs, events)

        if return_set_cids:
            receipts = self._join_receipts_on_object_cid(receipts, set_receipts)

        receipts = sorted(receipts, key=lambda x: x["timestamp"])

        return receipts

    def find_object(self, object_cid: str, return_set_cids=False) -> List[dict]:
        # Pass through to find_objects with a single object_cid.
        return self.find_objects([object_cid], return_set_cids)

    def find_last_object(
        self, object_cid: str, return_set_cid=False
    ) -> Union[dict, None]:
        # TODO: This implementation is horribly inefficient.
        # There does not appear to be a simple and clean way
        # to get the latest event for a given filter on EVM blockchains.
        # Long-term, we will have to search for events after a given timestamp.
        # Longer-term, this will be superseded by higher-performance indexing services.
        receipts = self.find_object(object_cid, return_set_cids=return_set_cid)
        return receipts[-1] if receipts is not None and len(receipts) > 0 else None
