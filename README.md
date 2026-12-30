# vbase-py

vBase Python Software Development Kit (SDK)

- Python 3.11 through 3.13

---

## License

This project is licensed under the Apache 2.0 License - see the [LICENSE.txt](https://github.com/validityBase/vbase-py/blob/main/LICENSE.txt) file for details.

## Introduction

vBase creates a global auditable record of when data was created, by whom, and how it has changed (collectively, “data provenance”). Data producers can prove the provenance of their data to any external party, increasing its value and marketability. Data consumers can ensure the integrity of historical data and any derivative calculations. The result is trustworthy information that can be put into production quickly without expensive and time-consuming trials.

Verifiable provenance establishes the credibility of data and calculations. For example, if you wish to prove investment skill, the recipient must be sure they are receiving a complete and accurate record of your timestamped trades or portfolios.

vBase resolves several expensive market failures common to financial data. Some of the areas that benefit include:
- Provably point-in-time datasets
- Auditable investing track records
- Sound backtests, historical simulations, and time-series modeling

vBase services do not require access to the data itself, assuring privacy. They also do not rely on centralized intermediaries, eliminating the technical, operating, and business risks of a trusted party controlling your data and its validation. vBase ensures data security and interoperability that is unattainable with legacy centralized systems. It does so by storing digital fingerprints of data, metadata, and revisions on secure public blockchains.

With vBase, creating and consuming provably correct data is as easy as pressing a button.

![Demo](https://github.com/validityBase/vbase-py/assets/153264511/4c658cdf-7287-4909-b2b2-94f2079d2d5a)

## Installation

Install the package from PyPI:

```bash
pip install vbase
```

Use the SDK to compute a content identifier (CID) for a record locally. This
example requires no account or network connection.

```python
from vbase import VBaseStringObject

record = VBaseStringObject("hello, vBase")
print(record.get_cid())
```

For examples that use the hosted vBase API through the separate `vbase-api`
Python package, see the [local quickstart](https://docs.vbase.com/python-blockchain-sdk-vbase-advanced/python-quickstart-readme/quickstart-1)
and the [Google Colab quickstart](https://docs.vbase.com/python-blockchain-sdk-vbase-advanced/python-quickstart-readme/quickstart).

## Indexing and Node Requirements

`Web3HTTPIndexingService` finds past commitments by querying a node for
contract events with `eth_getLogs`. Each query runs from a start block to the
latest block. The service also reads the node's chain ID, the latest block
number when `n_last_blocks` is set, and, in `find_user_sets()`, the timestamp
of each block that holds a matching event, once per block. Requests that fail
with a transport error, such as a refused connection, a timeout, or an HTTP
error status, a malformed JSON response (for example, an HTML error page with
HTTP 200), or a JSON-RPC error from the node, are retried with
exponential backoff, and the last error is raised if all attempts fail. The SDK
turns off web3's own retries for these requests, so the attempts do not
multiply. Other errors, such as invalid query arguments, are raised without a
retry.

When you use the vBase forwarder,
`IndexingService.create_instance_from_commitment_service()` connects to the
node URL returned by the forwarder unless you supply `node_rpc_url`. The
forwarder returns a keyless public node URL and does not return its private
node URL. Supply your own archival RPC endpoint when the public node cannot
support indexing. Results depend on the endpoint:

- Many public endpoints limit the block range or result count of an
  `eth_getLogs` request, and a provider's "archive" label alone does not
  guarantee suitable limits. Full-history queries can fail on these endpoints.
  Limit the range with `n_last_blocks`, or use a node without these limits.
- If the endpoint has not yet reached a commitment's block, query results do
  not include that commitment.

To use a different endpoint, pass its URL:

```python
indexing_service = IndexingService.create_instance_from_commitment_service(
    vbc.commitment_service, node_rpc_url="https://<your-node-rpc-url>"
)
```

You are responsible for selecting an endpoint on the forwarder's chain. The
SDK does not check the endpoint's chain. A node on a different chain returns
empty results instead of an error, so an empty result does not confirm that
the endpoint is correct.

Set `indexing_service.n_last_blocks` to query only recent blocks. When it is
`None`, the default, queries start at the genesis block. When it is an
integer, queries start that many blocks before the current block, or at the
genesis block if the chain is shorter.

`VBaseDataset.get_commitment_receipts()` and
`VBaseDataset.try_restore_timestamps_from_index()` use the dataset's
`indexing_service` attribute if it is set. Otherwise, they create one from the
dataset's commitment service as described above. To customize queries, assign
a configured indexing service to that attribute first.

For large histories, use an indexer that does not query the node directly,
such as `SQLIndexingService`.

## Development

See [CONTRIBUTING.md](https://github.com/validityBase/vbase-py/blob/main/CONTRIBUTING.md)
to set up a development environment and run the tests, and the
[development guide](https://github.com/validityBase/vbase-py/blob/main/internal/specs/development.md)
for test configuration.
