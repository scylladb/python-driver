# Copyright DataStax, Inc.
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
import unittest

import pytest

from cassandra import DriverException, cqltypes
from cassandra.cqltypes import (
    DoubleType, FloatType, Int32Type, ListType, LongType, MapType, SetType,
    ShortType, UTF8Type, VectorType, int32_pack
)
from cassandra.cython_deps import HAVE_CYTHON
from cassandra.protocol import ProtocolHandler, ResultMessage, RESULT_KIND_ROWS
from tests.unit.cython.utils import cyimport, cythontest

types_testhelper = cyimport('tests.unit.cython.types_testhelper')


class TypesTest(unittest.TestCase):

    @cythontest
    def test_datetype(self):
        types_testhelper.test_datetype()

    @cythontest
    def test_date_side_by_side(self):
        types_testhelper.test_date_side_by_side()


def decode_cython_collection(collection, encoded_collection):
    assert HAVE_CYTHON, "VERIFY_CYTHON requires built Cython extensions"
    rows = io.BytesIO(
        int32_pack(ResultMessage._NO_METADATA_FLAG)
        + int32_pack(1)  # one column
        + int32_pack(1)  # one row
        + int32_pack(len(encoded_collection)) + encoded_collection
    )
    result_type = ProtocolHandler.message_types_by_opcode[ResultMessage.opcode]
    result = result_type(kind=RESULT_KIND_ROWS)
    result.recv_results_rows(rows, 4, {}, [("ks", "t", "values", collection)], None)
    return result.parsed_rows[0][0]


@cythontest
@pytest.mark.parametrize("collection_type", [ListType, SetType])
@pytest.mark.parametrize("items", [[None, 42], [7, None, 42]])
def test_cython_collection_with_null_element(collection_type, items):
    collection = collection_type.apply_parameters([Int32Type])
    encoded_items = b"".join(
        int32_pack(-1) if item is None else int32_pack(4) + int32_pack(item)
        for item in items
    )
    encoded_collection = int32_pack(len(items)) + encoded_items
    decoded = decode_cython_collection(collection, encoded_collection)
    assert decoded == collection.from_binary(encoded_collection, 4)
    if collection_type is SetType:
        assert len(decoded) == len(items)
        assert set(decoded) == set(items)
    else:
        assert decoded == items


@cythontest
def test_cython_collection_with_oversized_element_length():
    # offset + length overflows a 32-bit int, which must not bypass the bounds check
    encoded = int32_pack(1) + int32_pack(2 ** 31 - 1) + int32_pack(42)
    with pytest.raises(DriverException, match="Buffer slice out of bounds"):
        decode_cython_collection(ListType.apply_parameters([Int32Type]), encoded)


@cythontest
@pytest.mark.parametrize("entries", [
    [(None, 42)],
    [(42, None)],
    [(None, 1), (2, None), (3, 4)],
])
def test_cython_map_with_null_entry(entries):
    collection = MapType.apply_parameters([Int32Type, Int32Type])
    encoded_entries = b"".join(
        (int32_pack(-1) if key is None else int32_pack(4) + int32_pack(key))
        + (int32_pack(-1) if value is None else int32_pack(4) + int32_pack(value))
        for key, value in entries
    )
    encoded_collection = int32_pack(len(entries)) + encoded_entries
    decoded = decode_cython_collection(collection, encoded_collection)
    assert decoded == collection.from_binary(encoded_collection, 4)
    assert decoded._items == entries
    assert decoded._index == {
        None if key is None else int32_pack(key): index
        for index, (key, _) in enumerate(entries)
    }


@cythontest
@pytest.mark.parametrize("size", [1, 3, 64])
@pytest.mark.parametrize("subtype, start", [
    (FloatType, -1.5), (DoubleType, -1e300), (Int32Type, -2 ** 31), (LongType, -2 ** 63),
])
def test_cython_numeric_vector(subtype, start, size):
    from cassandra.deserializers import find_deserializer
    vector = VectorType.apply_parameters([subtype, size], None)
    assert type(find_deserializer(vector)).__name__ == "DesVectorType"
    items = [start + i for i in range(size)]
    encoded = vector.serialize(items, 4)
    assert decode_cython_collection(vector, encoded) == items
    for malformed in (encoded[:-1], encoded + b"\x00"):
        with pytest.raises(DriverException, match="to have serialized size"):
            decode_cython_collection(vector, malformed)


class _NegatedInt32Type(Int32Type):
    @staticmethod
    def deserialize(byts, protocol_version):
        return -Int32Type.deserialize(byts, protocol_version)


@cythontest
@pytest.mark.parametrize("subtype, items, expected", [
    (ShortType, [1, -2], [1, -2]),  # vint-prefixed elements
    (UTF8Type, ["ab", "cde"], ["ab", "cde"]),
    (_NegatedInt32Type, [1, -2], [-1, 2]),
])
def test_cython_vector_without_bulk_decoder(subtype, items, expected):
    vector = VectorType.apply_parameters([subtype, len(items)], None)
    assert decode_cython_collection(vector, vector.serialize(items, 4)) == expected


@cythontest
def test_cython_vector_subclass_overriding_deserialize(monkeypatch):
    # Defining a CassandraType registers it by name; restore the registry afterwards.
    monkeypatch.setattr(cqltypes, "_casstypes", dict(cqltypes._casstypes))

    class TupleVectorType(VectorType):
        @classmethod
        def deserialize(cls, byts, protocol_version):
            return tuple(super().deserialize(byts, protocol_version))

    vector = TupleVectorType.apply_parameters([Int32Type, 2], None)
    assert decode_cython_collection(vector, vector.serialize([1, -2], 4)) == (1, -2)


@cythontest
@pytest.mark.parametrize("patch", [
    classmethod(lambda cls, byts, protocol_version: "patched"),
    staticmethod(lambda byts, protocol_version: "patched"),
])
def test_cython_vector_honours_patched_deserialize(monkeypatch, patch):
    vector = VectorType.apply_parameters([Int32Type, 2], None)
    encoded = vector.serialize([1, -2], 4)
    monkeypatch.setattr(VectorType, "deserialize", patch)
    assert decode_cython_collection(vector, encoded) == "patched"
