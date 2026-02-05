# Copyright ScyllaDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import io
import struct

import pytest

from cassandra import cqltypes
from tests.unit.cython.utils import numpytest


def _vector_type(subtype, size):
    # The leading "_" keeps the class out of the global type registry.
    return type("_TestVector", (cqltypes.VectorType,),
                {"typename": "vector", "vector_size": size,
                 "subtype": subtype})


def _cell(payload):
    if payload is None:
        return struct.pack(">i", -1)
    return struct.pack(">i", len(payload)) + payload


def _parse(coltypes, rows):
    """Parse rows of raw cell payloads; columns are named c0, c1, ..."""
    from cassandra.bytesio import BytesIOReader
    from cassandra.deserializers import make_deserializers
    from cassandra.numpy_parser import NumpyParser
    from cassandra.parsing import ParseDesc

    names = ["c%d" % i for i in range(len(coltypes))]
    desc = ParseDesc(names, coltypes, None, None,
                     make_deserializers(coltypes), 4)
    wire = struct.pack(">i", len(rows)) + b"".join(
        _cell(payload) for row in rows for payload in row)
    result = NumpyParser().parse_rows(BytesIOReader(wire), desc)
    return [result[name] for name in names]


class TestNumpyParser:

    @numpytest
    @pytest.mark.parametrize("subtype,dtype,size", [
        (cqltypes.FloatType, "f4", 4),
        (cqltypes.FloatType, "f4", 384),
        (cqltypes.DoubleType, "f8", 3),
        (cqltypes.Int32Type, "i4", 3),
        (cqltypes.LongType, "i8", 2),
    ])
    def test_vector_is_2d_array(self, subtype, dtype, size):
        import numpy as np
        coltype = _vector_type(subtype, size)
        vectors = [[row * size + i - 5 for i in range(size)]
                   for row in range(3)]

        arr, = _parse([coltype],
                      [[coltype.serialize(v, 4)] for v in vectors])

        assert arr.dtype == np.dtype(dtype)
        assert arr.dtype.isnative
        assert arr.shape == (3, size)
        assert not arr.mask.any()
        assert arr.tolist() == vectors

    @numpytest
    @pytest.mark.parametrize("subtype,vectors", [
        (cqltypes.ShortType, [[1, -2], [32767, -32768]]),
        (cqltypes.UTF8Type, [["a", "bcd"], ["", "e"]]),
    ])
    def test_other_vectors_are_object_arrays(self, subtype, vectors):
        coltype = _vector_type(subtype, 2)

        arr, = _parse([coltype],
                      [[coltype.serialize(v, 4)] for v in vectors])

        assert arr.dtype == object
        assert arr.shape == (2,)
        assert [list(v) for v in arr] == vectors

    @numpytest
    def test_overridden_deserialize_is_used(self):
        class _Custom(_vector_type(cqltypes.FloatType, 2)):
            @classmethod
            def deserialize(cls, byts, protocol_version):
                return "custom"

        arr, = _parse([_Custom], [[struct.pack(">2f", 1, 2)]])

        assert arr.tolist() == ["custom"]

    @numpytest
    def test_smallint_column_is_int16_array(self):
        arr, = _parse([cqltypes.ShortType],
                      [[struct.pack(">h", v)] for v in (1, -5, 32767)])

        assert arr.dtype == "i2"
        assert arr.tolist() == [1, -5, 32767]

    @numpytest
    @pytest.mark.parametrize("missing", [None, b""])
    def test_missing_values_are_masked_and_zeroed(self, missing):
        # Each column must advance its own mask by its own width.
        vec = _vector_type(cqltypes.FloatType, 3)
        full = [struct.pack(">i", 7), struct.pack(">3f", 1, 2, 3),
                struct.pack(">q", 8)]

        arrays = _parse([cqltypes.Int32Type, vec, cqltypes.LongType],
                        [full, [missing] * 3, full])

        assert [a.tolist() for a in arrays] == [
            [7, None, 7],
            [[1, 2, 3], [None] * 3, [1, 2, 3]],
            [8, None, 8]]
        for arr in arrays:
            assert not arr.data[1].any()

    @numpytest
    @pytest.mark.parametrize("coltype,size", [
        (cqltypes.Int32Type, 3), (cqltypes.Int32Type, 5),
        (_vector_type(cqltypes.FloatType, 3), 8),
        (_vector_type(cqltypes.FloatType, 3), 16)])
    def test_wrong_size_is_rejected(self, coltype, size):
        with pytest.raises(ValueError, match="'c0'.*received %d" % size):
            _parse([coltype], [[b"\1" * size]])

    @numpytest
    def test_wrong_size_fails_through_protocol_handler(self):
        # TupleRowParser, used to improve the error, accepts these bytes.
        from cassandra.numpy_support import get_numpy_protocol_handler
        from cassandra.protocol import RESULT_KIND_ROWS, ResultMessage

        handler = get_numpy_protocol_handler()
        result = handler.message_types_by_opcode[ResultMessage.opcode](
            RESULT_KIND_ROWS)
        body = (struct.pack(">iii", ResultMessage._NO_METADATA_FLAG, 1, 1)
                + _cell(b"\1" * 5))

        with pytest.raises(ValueError, match="received 5"):
            result.recv_results_rows(io.BytesIO(body), 4, {}, [
                ("ks", "t", "c0", cqltypes.Int32Type)], None)

    @numpytest
    def test_no_rows(self):
        arr, = _parse([_vector_type(cqltypes.FloatType, 3)], [])

        assert arr.shape == (0, 3)
