vBase Python SDK
===========================

.. automodule:: vbase
   :members:
   :undoc-members:
   :show-inheritance:

Streaming byte objects
----------------------

Use ``VBaseBytesObject.get_cid_for_stream`` to compute the same CID as
``get_cid_for_data`` without loading the whole file into memory. It accepts a
blocking binary file object, such as an open file or an S3 object body, or an
iterable of ``bytes`` chunks.

.. code-block:: python

   from vbase import VBaseBytesObject

   with open("data.bin", "rb") as stream:
       cid = VBaseBytesObject.get_cid_for_stream(stream)
