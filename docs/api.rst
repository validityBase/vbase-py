vBase Python SDK
===========================

.. automodule:: vbase
   :members:
   :undoc-members:
   :show-inheritance:

Streaming byte objects
----------------------

Use ``VBaseBytesObject.get_cid_for_stream`` to compute the same CID as
``get_cid_for_data`` for the same bytes. Pass a blocking binary file, an S3
response body with ``read(size)``, or an iterable of ordered ``bytes`` chunks.
The SDK reads blocking streams in bounded blocks. A file descriptor and
``readinto()`` are optional. Hashing a spooled temporary file
does not force it onto disk. The caller checks the expected length and
closes the stream.

.. code-block:: python

   from vbase import VBaseBytesObject

   with open("data.bin", "rb") as stream:
       cid = VBaseBytesObject.get_cid_for_stream(stream)

Pass the stream unread. Files are read from their current position, while
``io.BytesIO`` uses its entire buffer and preserves its position. If you
already have ``bytes``, call ``get_cid_for_data(data)`` directly. Wrapping
them in ``BytesIO`` can require an extra copy.

Binary readers from ``socket.makefile()`` and ``http.client.HTTPResponse``
support positive socket timeouts. Other HTTP wrappers can expose a
non-blocking descriptor without exposing the socket timeout. The SDK may
reject these wrappers even if they support ``read(size)``.

* For Requests, set ``stream=True`` when making the request and pass
  ``response.iter_content(chunk_size=65536)`` to ``get_cid_for_stream()``.
* For urllib3, set ``preload_content=False`` when making the request and
  pass ``response.stream(amt=65536)`` to ``get_cid_for_stream()``.

Choose content decoding settings that match the bytes you intend to hash.

Non-blocking streams are unsupported.
A detected non-blocking stream or a read returning ``None`` raises
``BlockingIOError``. Read errors, including timeouts, propagate without
returning a CID.
