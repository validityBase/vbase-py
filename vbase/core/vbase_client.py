"""The vbase module provides access to base validityBase (vBase) commitments."""

import logging
import os
from typing import Callable, List, Union

import pandas as pd
from dotenv import load_dotenv

from vbase.core.commitment_service import CommitmentService
from vbase.core.forwarder_commitment_service import ForwarderCommitmentService
from vbase.core.forwarder_commitment_service_test import ForwarderCommitmentServiceTest
from vbase.core.web3_http_commitment_service import Web3HTTPCommitmentService
from vbase.core.web3_http_commitment_service_test import Web3HTTPCommitmentServiceTest
from vbase.utils.crypto_utils import add_uint256_uint256
from vbase.utils.log import get_default_logger

LOG = get_default_logger(__name__)
LOG.setLevel(logging.INFO)


VBASE_COMMITMENT_SERVICE_TYPES = {
    "Web3HTTPCommitmentService": Web3HTTPCommitmentService,
    "Web3HTTPCommitmentServiceTest": Web3HTTPCommitmentServiceTest,
    "ForwarderCommitmentService": ForwarderCommitmentService,
    "ForwarderCommitmentServiceTest": ForwarderCommitmentServiceTest,
}


class VBaseClient:
    """Provides Python validityBase (vBase) access."""

    def __init__(self, commitment_service: CommitmentService):
        """Initialize a vBase object.

        :param commitment_service: The service for managing commitments.
            The service typically comprises a set of blockchains and smart contracts
            that support commitment operations.
        """
        self.commitment_service = commitment_service

        # Init simulation state.
        self._in_sim: bool = False
        # The number of running simulations, counting nested ones.
        self._sim_depth: int = 0
        # All timestamps are standard UTC times
        # and benefit from pandas scalable timestamp implementation.
        self._sim_t: Union[pd.Timestamp, None] = None

    @staticmethod
    def create_instance_from_env(dotenv_path: Union[str, None] = None) -> "VBaseClient":
        """Creates an instance initialized from environment variables.
        Syntactic sugar for initializing new commitment objects using settings
        stored in a .env file or in environment variables.

        :param dotenv_path: Path to a .env file. If given, the variables in the
            file are loaded and override existing environment variables; a
            missing file is ignored without an error. If None, the default, the
            existing environment variables are used.
        :return: The constructed vBase client object.
        """
        if dotenv_path is not None:
            load_dotenv(dotenv_path, verbose=True, override=True)

        # TODO: Handle clients with multiple commitment services.

        # We parameterize the class to construct using commitment_service_class.
        # The class should be imported above, and then we can call methods on this
        # class using string variable as the class name.
        commitment_service_class_name = os.environ.get("VBASE_COMMITMENT_SERVICE_CLASS")
        if commitment_service_class_name is None:
            # Use forwarder by default.
            # This minimizes friction in the default use case for end-users.
            commitment_service_class_name = "ForwarderCommitmentService"

        # Call methods on this class using string variable as the class name.
        # We could do this cleverly as globals()[commitment_service_class].init_from_env(),
        # but do this the long way for type safety.
        assert commitment_service_class_name in VBASE_COMMITMENT_SERVICE_TYPES
        commitment_service_class = VBASE_COMMITMENT_SERVICE_TYPES[
            commitment_service_class_name
        ]
        # Set dotenv_path = None to use the env variables loaded with load_dotenv above.
        return VBaseClient(commitment_service_class.create_instance_from_env(None))

    def get_default_user(self) -> str:
        """Return the default user address used in vBase transactions.

        :return: The default user address used in vBase transactions.
        """
        return self.commitment_service.get_default_user()

    #################
    # Set commitments
    #################

    def add_set(self, set_cid: str) -> dict:
        """Records a set commitment.
        This is a low-level function that operates on set CIDs.
        It does not specify how a hash is built and does not provide
        a schema for hashing complex information.

        The operation is idempotent. A successful transaction receipt containing
        a matching ``AddSet`` event is authoritative for the submitted write and
        avoids a potentially stale state read. If an idempotent transaction emits
        no event, the service confirms the existing commitment using bounded,
        exponential-backoff retries.

        Transaction confirmation does not guarantee immediate visibility through
        an indexing service. Consumers that query indexing immediately after a
        write may need read-your-write handling based on the returned transaction
        hash.

        :param set_cid: The CID (hash) identifying the set.
        :return: The commitment log containing commitment receipt info.
        :raises RuntimeError: If a matching event is absent and the commitment
            cannot be confirmed after retrying.
        """
        return self.commitment_service.add_set(set_cid)

    def user_set_exists(self, user: str, set_cid: str) -> bool:
        """Checks whether a given set exists for the calling user.
        This function abstracts the low-level commitment of named set creation.

        :param user: The address for the user who recorded the commitment.
        :param set_cid: The CID (hash) identifying the set.
        :return: True if the set with the given hash exists; False otherwise.
        """
        # Check if the set commitment exists for the given set.
        return self.commitment_service.user_set_exists(user, set_cid)

    def get_named_set_cid(self, name: str) -> str:
        """Converts a set name to a hash.
        Abstracts the hashing implementation from the upper layers.

        :param name: The name of the set.
        :return: The CID for the name.
        """
        return self.commitment_service.get_named_set_cid(name)

    def add_named_set(self, name: str) -> dict:
        """Creates a commitment for a set with a given name.
        This function abstracts the low-level commitment of set creation.

        :param name: The name of the set.
        :return: The commitment log containing commitment receipt info.
        """
        return self.add_set(self.get_named_set_cid(name))

    def user_named_set_exists(self, user: str, name: str) -> bool:
        """Checks whether a set with a given name exists for the calling user.
        This function abstracts the low-level commitment of named set creation.

        :param user: The address for the user who recorded the commitment.
        :param name: The name of the set.
        :return: True if the set with the given name exists; False otherwise.
        """
        # Check if the set commitment exists for the given named set.
        return self.user_set_exists(user, self.get_named_set_cid(name))

    def verify_user_sets(self, user: str, user_sets_cid_sum: str) -> bool:
        """Verifies set commitments previously recorded by the user.
        This is a low-level function that operates on object hashes.

        :param user: The address for the user who recorded the commitment.
        :param user_sets_cid_sum: The sum of all set CIDs for the user.
        :return: True if the commitment has been verified successfully;
            False otherwise.
        """
        return self.commitment_service.verify_user_sets(user, user_sets_cid_sum)

    def verify_user_named_sets(self, user: str, names: List[str]) -> bool:
        """Verifies the completeness of a list of named sets.

        :param user: Address for the user who recorded the commitment.
        :param names: Names of user sets.
        :return: True if the names comprise all named sets committed by the user;
            False otherwise.
        """
        user_sets_cid_sum = "0x0"
        for name in names:
            set_cid = self.get_named_set_cid(name)
            # Add uint256s with overflow and wrap-around.
            # This replicates the following sol code:
            # unchecked {
            #    userSetCidSums[user] += uint256(setCid);
            # }
            user_sets_cid_sum = add_uint256_uint256(user_sets_cid_sum, set_cid)
        if not self.verify_user_sets(user, user_sets_cid_sum):
            return False
        return True

    ####################
    # Object commitments
    ####################

    def add_object(self, object_cid: str) -> dict:
        """Record an object commitment.
        This is a low-level function that operates on object hashes.
        It does not specify how a hash is built and does not provide
        a schema for hashing complex information.

        :param object_cid: The CID identifying the object.
        :return: The commitment log containing commitment receipt info.
        """
        return self.commitment_service.add_object(object_cid)

    def verify_user_object(
        self, user: str, object_cid: str, timestamp: Union[pd.Timestamp, str]
    ) -> bool:
        """Verifies an object commitment previously recorded.
        This is a low-level function that operates on object hashes.

        :param user: The address for the user who recorded the commitment.
        :param object_cid: The CID identifying the object.
        :param timestamp: The timestamp of the commitment.
        :return: True if the commitment has been verified successfully;
            False otherwise.
        """
        return self.commitment_service.verify_user_object(user, object_cid, timestamp)

    def add_set_object(self, set_cid: str, object_cid: str) -> dict:
        """Records a commitment for an object belonging to a set of objects.
        This is a low-level function that operates on set and object hashes.
        It does not specify how a hash is built and does not provide
        a schema for hashing complex information.

        :param set_cid: The CID for the set containing the object.
        :param object_cid: The object hash to record.
        :return: The commitment log containing commitment receipt info.
        """
        return self.commitment_service.add_set_object(set_cid, object_cid)

    def add_sets_objects_batch(
        self, set_cids: List[str], object_cids: List[str]
    ) -> List[dict]:
        """Records a batch of commitments for objects belonging to sets.
        This is a low-level function that operates on set and object hashes.
        It does not specify how a hash is built and does not provide
        a schema for hashing complex information.

        :param set_cids: The hashes of the sets containing the objects.
        :param object_cids: The hashes to record.
        :return: The commitment log list containing commitment receipts, one per
            object. An empty batch returns an empty list without sending a
            transaction.
        :raises ValueError: If set_cids and object_cids differ in length.
        :raises RuntimeError: If the transaction receipt does not have one
            AddObject event per object.
        """
        return self.commitment_service.add_sets_objects_batch(set_cids, object_cids)

    def add_set_objects_batch(self, set_cid: str, object_cids: List[str]) -> List[dict]:
        """Records a batch of commitments for objects belonging to a set.
        This is a low-level function that operates on set and object hashes.
        It does not specify how a hash is built and does not provide
        a schema for hashing complex information.

        :param set_cid: The CID of the set containing the objects.
        :param object_cids: The hashes to record.
        :return: The commitment log list containing commitment receipts, one per
            object. An empty batch returns an empty list without sending a
            transaction.
        :raises RuntimeError: If the transaction receipt does not have one
            AddObject event per object.
        """
        return self.commitment_service.add_set_objects_batch(set_cid, object_cids)

    def verify_user_set_objects(
        self, user: str, set_cid: str, user_set_objects_cid_sum: str
    ) -> bool:
        """Verifies an object commitment previously recorded.
        This is a low-level function that operates on object hashes.

        :param user: The address for the user who recorded the commitment.
        :param set_cid: The CID for the set containing the object.
        :param user_set_objects_cid_sum: The sum of all object hashes for the user set
        :return: True if the commitment has been verified successfully;
            False otherwise.
        """
        return self.commitment_service.verify_user_set_objects(
            user, set_cid, user_set_objects_cid_sum
        )

    ###########################################
    # Simulation and PIT computation management
    ###########################################

    def in_sim(self) -> bool:
        """Get the simulation state.

        :return: True if vBase is in a simulation; False otherwise.
        """
        return self._in_sim

    def get_sim_t(self) -> Union[pd.Timestamp, None]:
        """Get the simulation timestamp.

        :return: If in simulation, the sim timestamp; None otherwise.
        """
        return self._sim_t

    def run_pit_sim(
        self,
        ts: pd.DatetimeIndex,
        callback: Callable[[], Union[int, float, dict, pd.DataFrame]],
    ) -> Union[pd.Series, pd.DataFrame]:
        """Runs a point-in-time (PIT) simulation.
        PIT simulation executes callback for each t specified
        letting the callback see world state as it existed at that t.

        A callback can run another simulation; when it ends, the outer
        simulation continues at its own time. The simulation state belongs to
        the client, and datasets read as of the simulation time of the client
        they were opened with. Simulations that overlap on several threads
        with one client therefore see each other's times. To run simulations
        in parallel, give each thread its own client and open its datasets
        with that client.

        :param ts: Times/timestamps for which callback should be called
            and PIT world state simulated.
        :param callback: The callback to call.
        :return: The aggregated output of all callback invocations.
        """
        sim_records = []
        # Count the running simulations. The client leaves simulation mode
        # when the last one ends, even if a callback raises, so later dataset
        # reads are not limited to a simulation time. A simulation that
        # started inside another one gives it back its time when it ends.
        nested = self._sim_depth > 0
        prev_sim_t = self._sim_t
        self._sim_depth += 1
        self._in_sim = True
        try:
            for t in ts:
                self._sim_t = t
                LOG.debug("run_pit_sim(): > callback for t = %s", t)
                ret = callback()
                LOG.debug("run_pit_sim(): < callback for t = %s", t)
                # Callbacks compute non-sensitive portfolio statistics or data-science
                # transformations. Their results are intentionally included in DEBUG
                # logs; credentials and connection settings are outside this contract.
                LOG.debug("run_pit_sim(): callback returned: %s", ret)
                sim_records.append(ret)
        finally:
            self._sim_depth -= 1
            if self._sim_depth == 0:
                self._in_sim = False
                self._sim_t = None
            elif nested:
                self._sim_t = prev_sim_t
        return pd.Series(sim_records, index=ts)
