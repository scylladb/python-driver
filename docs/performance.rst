Performance Notes
=================
The Python driver for Cassandra offers several methods for executing queries.
You can synchronously block for queries to complete using
:meth:`.Session.execute()`, you can obtain asynchronous request futures through
:meth:`.Session.execute_async()`, and you can attach a callback to the future
with :meth:`.ResponseFuture.add_callback()`.

Examples of multiple request patterns can be found in the benchmark scripts included in the driver project.

The choice of execution pattern will depend on the application context. For applications dealing with multiple
requests in a given context, the recommended pattern is to use concurrent asynchronous
requests with callbacks. For many use cases, you don't need to implement this pattern yourself.
:meth:`cassandra.concurrent.execute_concurrent` and :meth:`cassandra.concurrent.execute_concurrent_with_args`
provide this pattern with a synchronous API and tunable concurrency.

Due to the GIL and limited concurrency, the driver can become CPU-bound pretty quickly. The sections below
discuss further runtime and design considerations for mitigating this limitation.

PyPy
----
`PyPy <http://pypy.org>`_ is an alternative Python runtime which uses a JIT compiler to
reduce CPU consumption. This leads to a huge improvement in the driver performance,
more than doubling throughput for many workloads.

Cython Extensions
-----------------
`Cython <http://cython.org/>`_ is an optimizing compiler and language that can be used to compile the core files and
optional extensions for the driver. Cython is not a strict dependency, but the extensions will be built by default.

See :doc:`installation` for details on controlling this build.

multiprocessing
---------------
All of the patterns discussed above may be used over multiple processes using the
`multiprocessing <http://docs.python.org/2/library/multiprocessing.html>`_
module.  Multiple processes will scale better than multiple threads, so if high throughput is your goal,
consider this option.

Be sure to **never share any** :class:`~.Cluster`, :class:`~.Session`,
**or** :class:`~.ResponseFuture` **objects across multiple processes**. These
objects should all be created after forking the process, not before.

For further discussion and simple examples using the driver with ``multiprocessing``,
see `this blog post <http://www.datastax.com/dev/blog/datastax-python-driver-multiprocessing-example-for-improved-bulk-data-throughput>`_.

NumPy-accelerated Vector Serialization
--------------------------------------
When inserting high-dimensional vectors (e.g. ML embeddings), the default
element-by-element serialization in
:class:`~cassandra.cqltypes.VectorType` can become a bottleneck.  If
`NumPy <https://numpy.org>`_ is installed, the driver provides three
progressively faster paths.  They apply to **prepared statements** only:
parameters of simple (string) statements are formatted as CQL text and never
reach ``VectorType.serialize()``.

**Single-row ndarray fast path** – pass a 1-D ``numpy.ndarray`` directly
as the bound value for a ``vector<float, N>`` column.  The driver
byte-swaps the array to big-endian in a single C-level operation and
calls ``tobytes()``, replacing *N* individual ``struct.pack`` calls::

    import numpy as np

    insert_stmt = session.prepare("INSERT INTO items (id, embedding) VALUES (?, ?)")
    embedding = np.random.rand(768).astype(np.float32)  # a 768-dim embedding
    session.execute(insert_stmt, [key, embedding])

**Bulk serialization** – for batch inserts, convert an entire 2-D array
(one row per vector) into a list of pre-serialized blobs with a single
byte-swap::

    from cassandra.cqltypes import VectorType, lookup_casstype

    # Build the parameterized type (usually done once)
    ctype = VectorType.apply_parameters(
        [lookup_casstype('org.apache.cassandra.db.marshal.FloatType'), 768],
        names=None,
    )

    vectors_2d = np.array(all_embeddings, dtype=np.float32)   # (N, 768)
    blobs = ctype.serialize_numpy_bulk(vectors_2d)   # list[PreSerializedBytes]

    for key, blob in zip(keys, blobs):
        session.execute(insert_stmt, [key, blob])

Each row in the returned list is a
:class:`~cassandra.cqltypes.PreSerializedBytes` -- a ``bytes`` subclass
that marks its contents as already serialized -- so the driver passes it
through verbatim and ``BoundStatement.bind()`` performs no further
conversion.  (Plain ``bytes`` and ``bytearray`` values are *not* treated
as pre-serialized blobs: they are serialized element by element, each byte
being one element value.)  ``numpy.ma.MaskedArray`` input is not accepted
by the bulk path -- ``serialize_numpy_bulk()`` raises ``TypeError`` for it
rather than silently dropping the mask -- so convert masked arrays to a
plain ``ndarray`` first, choosing the fill value explicitly (e.g.
``arr.filled(0)``): a bare ``arr.filled()`` stores NumPy's default, ``1e20``
for floats and ``999999`` for integers.

**Supported subtypes** – the fast paths are available for ``float``
(``>f4``), ``double`` (``>f8``), ``int`` (``>i4``), and ``bigint``
(``>i8``).  For all other subtypes ``serialize()`` falls back to the original
element-by-element serialization, and ``serialize_numpy_bulk()`` raises
``TypeError``.  They fall into two groups:

- Subtypes with no fixed serialized size, i.e. ``serial_size()`` returns
  ``None`` (e.g. ``smallint``, ``tinyint``, ``varint``): the vector wire
  format uses a per-element uvint length prefix, which a raw ``tobytes()``
  cannot produce.
- Fixed-size subtypes without a NumPy dtype mapping (``boolean``, 1;
  ``uuid`` and ``timeuuid``, 16; ``timestamp``, 8): each element occupies
  a fixed number of bytes on the wire, but the driver maps no NumPy dtype
  to them, so the ndarray fast path is not applied.

For the fast path the ndarray dtype must be safely castable to the
subtype's wire dtype - e.g. ``np.random.rand`` returns ``float64``, so
cast to ``float32`` for a ``vector<float, N>`` column as shown above.
If the dtype is not safely castable, ``serialize()`` falls back to
element-by-element serialization and ``serialize_numpy_bulk()`` raises
``TypeError``.

**Benchmarks** – on 768-dimension ``float32`` vectors (100-row batches), a
local run measured the single-row ndarray path at ~58× and the bulk path at
~147× faster than serializing Python lists.  Exact ratios vary by machine and
Python/NumPy version.
