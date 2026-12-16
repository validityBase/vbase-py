vBase Python SDK
===========================

.. automodule:: vbase
   :members:
   :undoc-members:
   :show-inheritance:

Streaming byte objects
----------------------

Use ``VBaseBytesObject.get_cid_for_chunks`` to compute the same CID as
``get_cid_for_data`` without loading the whole file into memory.

.. code-block:: python

   from vbase.core.vbase_object import VBaseBytesObject

   with open("data.bin", "rb") as stream:
       cid = VBaseBytesObject.get_cid_for_chunks(iter(lambda: stream.read(1024 * 1024), b""))
