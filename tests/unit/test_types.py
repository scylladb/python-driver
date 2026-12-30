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
import unittest
from unittest.mock import patch

import datetime
import struct
import tempfile
import time
import uuid
from binascii import unhexlify

import cassandra
from cassandra import util
from cassandra.cqltypes import (
    CassandraType, DateRangeType, DateType, DecimalType,
    EmptyValue, LongType, PreSerializedBytes, SetType, UTF8Type,
    _cqltypes, cql_typename, int8_pack, int64_pack, int64_unpack, lookup_casstype,
    lookup_casstype_simple, parse_casstype_args,
    int32_pack, Int32Type, ListType, MapType, VectorType,
    FloatType
)
from cassandra.encoder import cql_quote
from cassandra.pool import Host
from cassandra.metadata import Token
from cassandra.policies import ConvictionPolicy, SimpleConvictionPolicy
from cassandra.protocol import (
    ColumnMetadata, read_inet, read_longstring, read_string,
    read_stringmap, write_inet, write_longstring,
    write_string, write_stringmap
)
from cassandra.query import (
    PreparedStatement, BoundStatement, named_tuple_factory
)
from cassandra.util import (
    OPEN_BOUND, Date, DateRange, DateRangeBound,
    DateRangePrecision, Time, ms_timestamp_from_datetime,
    datetime_from_timestamp
)
from tests.unit.util import check_sequence_consistency
import pytest


class TypeTests(unittest.TestCase):

    def test_lookup_casstype_simple(self):
        """
        Ensure lookup_casstype_simple returns the correct classes
        """

        assert lookup_casstype_simple('AsciiType') == cassandra.cqltypes.AsciiType
        assert lookup_casstype_simple('LongType') == cassandra.cqltypes.LongType
        assert lookup_casstype_simple('BytesType') == cassandra.cqltypes.BytesType
        assert lookup_casstype_simple('BooleanType') == cassandra.cqltypes.BooleanType
        assert lookup_casstype_simple('CounterColumnType') == cassandra.cqltypes.CounterColumnType
        assert lookup_casstype_simple('DecimalType') == cassandra.cqltypes.DecimalType
        assert lookup_casstype_simple('DoubleType') == cassandra.cqltypes.DoubleType
        assert lookup_casstype_simple('FloatType') == cassandra.cqltypes.FloatType
        assert lookup_casstype_simple('InetAddressType') == cassandra.cqltypes.InetAddressType
        assert lookup_casstype_simple('Int32Type') == cassandra.cqltypes.Int32Type
        assert lookup_casstype_simple('UTF8Type') == cassandra.cqltypes.UTF8Type
        assert lookup_casstype_simple('DateType') == cassandra.cqltypes.DateType
        assert lookup_casstype_simple('SimpleDateType') == cassandra.cqltypes.SimpleDateType
        assert lookup_casstype_simple('ByteType') == cassandra.cqltypes.ByteType
        assert lookup_casstype_simple('ShortType') == cassandra.cqltypes.ShortType
        assert lookup_casstype_simple('TimeUUIDType') == cassandra.cqltypes.TimeUUIDType
        assert lookup_casstype_simple('TimeType') == cassandra.cqltypes.TimeType
        assert lookup_casstype_simple('UUIDType') == cassandra.cqltypes.UUIDType
        assert lookup_casstype_simple('IntegerType') == cassandra.cqltypes.IntegerType
        assert lookup_casstype_simple('MapType') == cassandra.cqltypes.MapType
        assert lookup_casstype_simple('ListType') == cassandra.cqltypes.ListType
        assert lookup_casstype_simple('SetType') == cassandra.cqltypes.SetType
        assert lookup_casstype_simple('CompositeType') == cassandra.cqltypes.CompositeType
        assert lookup_casstype_simple('ColumnToCollectionType') == cassandra.cqltypes.ColumnToCollectionType
        assert lookup_casstype_simple('ReversedType') == cassandra.cqltypes.ReversedType
        assert lookup_casstype_simple('DurationType') == cassandra.cqltypes.DurationType
        assert lookup_casstype_simple('DateRangeType') == cassandra.cqltypes.DateRangeType

        assert str(lookup_casstype_simple('unknown')) == str(cassandra.cqltypes.mkUnrecognizedType('unknown'))

    def test_lookup_casstype(self):
        """
        Ensure lookup_casstype returns the correct classes
        """

        assert lookup_casstype('AsciiType') == cassandra.cqltypes.AsciiType
        assert lookup_casstype('LongType') == cassandra.cqltypes.LongType
        assert lookup_casstype('BytesType') == cassandra.cqltypes.BytesType
        assert lookup_casstype('BooleanType') == cassandra.cqltypes.BooleanType
        assert lookup_casstype('CounterColumnType') == cassandra.cqltypes.CounterColumnType
        assert lookup_casstype('DateType') == cassandra.cqltypes.DateType
        assert lookup_casstype('DecimalType') == cassandra.cqltypes.DecimalType
        assert lookup_casstype('DoubleType') == cassandra.cqltypes.DoubleType
        assert lookup_casstype('FloatType') == cassandra.cqltypes.FloatType
        assert lookup_casstype('InetAddressType') == cassandra.cqltypes.InetAddressType
        assert lookup_casstype('Int32Type') == cassandra.cqltypes.Int32Type
        assert lookup_casstype('UTF8Type') == cassandra.cqltypes.UTF8Type
        assert lookup_casstype('DateType') == cassandra.cqltypes.DateType
        assert lookup_casstype('TimeType') == cassandra.cqltypes.TimeType
        assert lookup_casstype('ByteType') == cassandra.cqltypes.ByteType
        assert lookup_casstype('ShortType') == cassandra.cqltypes.ShortType
        assert lookup_casstype('TimeUUIDType') == cassandra.cqltypes.TimeUUIDType
        assert lookup_casstype('UUIDType') == cassandra.cqltypes.UUIDType
        assert lookup_casstype('IntegerType') == cassandra.cqltypes.IntegerType
        assert lookup_casstype('MapType') == cassandra.cqltypes.MapType
        assert lookup_casstype('ListType') == cassandra.cqltypes.ListType
        assert lookup_casstype('SetType') == cassandra.cqltypes.SetType
        assert lookup_casstype('CompositeType') == cassandra.cqltypes.CompositeType
        assert lookup_casstype('ColumnToCollectionType') == cassandra.cqltypes.ColumnToCollectionType
        assert lookup_casstype('ReversedType') == cassandra.cqltypes.ReversedType
        assert lookup_casstype('DurationType') == cassandra.cqltypes.DurationType
        assert lookup_casstype('DateRangeType') == cassandra.cqltypes.DateRangeType

        assert str(lookup_casstype('unknown')) == str(cassandra.cqltypes.mkUnrecognizedType('unknown'))

        # With the fast-path for simple type names (no parens), malformed names
        # like 'AsciiType~' create unrecognized types instead of raising ValueError
        assert str(lookup_casstype('AsciiType~')) == str(cassandra.cqltypes.mkUnrecognizedType('AsciiType~'))

    def test_casstype_parameterized(self):
        assert LongType.cass_parameterized_type_with(()) == 'LongType'
        assert LongType.cass_parameterized_type_with((), full=True) == 'org.apache.cassandra.db.marshal.LongType'
        assert SetType.cass_parameterized_type_with([DecimalType], full=True) == 'org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.DecimalType)'

        assert LongType.cql_parameterized_type() == 'bigint'

        subtypes = (cassandra.cqltypes.UTF8Type, cassandra.cqltypes.UTF8Type)
        assert 'map<text, text>' == cassandra.cqltypes.MapType.apply_parameters(subtypes).cql_parameterized_type()

    def test_datetype_from_string(self):
        # Ensure all formats can be parsed, without exception
        for format in cassandra.cqltypes.cql_timestamp_formats:
            date_string = str(datetime.datetime.now().strftime(format))
            cassandra.cqltypes.DateType.interpret_datestring(date_string)

    def test_cql_typename(self):
        """
        Smoke test cql_typename
        """

        assert cql_typename('DateType') == 'timestamp'
        assert cql_typename('org.apache.cassandra.db.marshal.ListType(IntegerType)') == 'list<varint>'

    def test_named_tuple_colname_substitution(self):
        colnames = ("func(abc)", "[applied]", "func(func(abc))", "foo_bar", "foo_bar_")
        rows = [(1, 2, 3, 4, 5)]
        result = named_tuple_factory(colnames, rows)[0]
        assert result[0] == result.func_abc
        assert result[1] == result.applied
        assert result[2] == result.func_func_abc
        assert result[3] == result.foo_bar
        assert result[4] == result.foo_bar_

    def test_parse_casstype_args(self):
        class FooType(CassandraType):
            typename = 'org.apache.cassandra.db.marshal.FooType'

            def __init__(self, subtypes, names):
                self.subtypes = subtypes
                self.names = names

            @classmethod
            def apply_parameters(cls, subtypes, names):
                return cls(subtypes, [unhexlify(name.encode()) if name is not None else name for name in names])

        class BarType(FooType):
            typename = 'org.apache.cassandra.db.marshal.BarType'

        ctype = parse_casstype_args(''.join((
            'org.apache.cassandra.db.marshal.FooType(',
            '63697479:org.apache.cassandra.db.marshal.UTF8Type,',
            'BarType(61646472657373:org.apache.cassandra.db.marshal.UTF8Type),',
            '7a6970:org.apache.cassandra.db.marshal.UTF8Type',
            ')')))

        assert FooType == ctype.__class__

        assert UTF8Type == ctype.subtypes[0]

        # middle subtype should be a BarType instance with its own subtypes and names
        assert isinstance(ctype.subtypes[1], BarType)
        assert [UTF8Type] == ctype.subtypes[1].subtypes
        assert [b"address"] == ctype.subtypes[1].names

        assert UTF8Type == ctype.subtypes[2]
        assert [b'city', None, b'zip'] == ctype.names

    def test_parse_casstype_vector(self):
        ctype = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 3)")
        assert issubclass(ctype, VectorType)
        assert 3 == ctype.vector_size
        assert FloatType == ctype.subtype

    def test_parse_casstype_vector_of_vectors(self):
        inner_type = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)"
        ctype = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(%s, 3)" % (inner_type))
        assert issubclass(ctype, VectorType)
        assert 3 == ctype.vector_size
        sub_ctype = ctype.subtype
        assert issubclass(sub_ctype, VectorType)
        assert 4 == sub_ctype.vector_size
        assert FloatType == sub_ctype.subtype

    def test_empty_value(self):
        assert str(EmptyValue()) == 'EMPTY'

    def test_datetype(self):
        # Use explicit values: converting floating-point seconds to a
        # datetime can round across a millisecond boundary before
        # serialization.
        timestamp_datetime = datetime.datetime(
            2015, 2, 24, 22, 34, 28, 274999, tzinfo=datetime.timezone.utc)
        timestamp_ms = 1424817268274
        expected_bytes = int64_pack(timestamp_ms)

        # Datetime fractions below one millisecond are truncated.
        # Numeric inputs are already expressed in milliseconds.
        assert DateType.serialize(timestamp_datetime, 0) == expected_bytes
        assert DateType.serialize(timestamp_ms, 0) == expected_bytes
        assert DateType.serialize(float(timestamp_ms), 0) == expected_bytes
        assert DateType.serialize(timestamp_ms + 0.9, 0) == expected_bytes

        # deserialize
        # epoc
        expected = 0
        assert DateType.deserialize(int64_pack(1000 * expected), 0) == datetime.datetime.fromtimestamp(expected, tz=datetime.timezone.utc).replace(tzinfo=None)

        # beyond 32b
        expected = 2 ** 33
        assert DateType.deserialize(int64_pack(1000 * expected), 0) == datetime.datetime(2242, 3, 16, 12, 56, 32, tzinfo=datetime.timezone.utc).replace(tzinfo=None)

        # less than epoc (PYTHON-119)
        expected = -770172256
        assert DateType.deserialize(int64_pack(1000 * expected), 0) == datetime.datetime(1945, 8, 5, 23, 15, 44, tzinfo=datetime.timezone.utc).replace(tzinfo=None)

        # work around rounding difference among Python versions (PYTHON-230)
        expected = 1424817268.274
        assert DateType.deserialize(int64_pack(int(1000 * expected)), 0) == datetime.datetime(2015, 2, 24, 22, 34, 28, 274000, tzinfo=datetime.timezone.utc).replace(tzinfo=None)

        # Large date overflow (PYTHON-452)
        expected = 2177403010.123
        assert DateType.deserialize(int64_pack(int(1000 * expected)), 0) == datetime.datetime(2038, 12, 31, 10, 10, 10, 123000, tzinfo=datetime.timezone.utc).replace(tzinfo=None)

        # Large timestamp precision (GH-532) - timestamps far from epoch must
        # not lose precision due to floating-point conversions.
        # 2300-01-01 00:00:00.001 UTC
        ts_ms = 10413792000001
        deserialized = DateType.deserialize(int64_pack(ts_ms), 0)
        assert deserialized == datetime.datetime(2300, 1, 1, 0, 0, 0, 1000)
        # Round-trip: serialize the deserialized datetime back to milliseconds
        assert int64_unpack(DateType.serialize(deserialized, 0)) == ts_ms

        # Negative large timestamp: 1600-01-01 00:00:00.001 UTC
        ts_ms_neg = -11676096000000 + 1  # -11676095999999
        deserialized_neg = DateType.deserialize(int64_pack(ts_ms_neg), 0)
        assert deserialized_neg == datetime.datetime(1600, 1, 1, 0, 0, 0, 1000)
        assert int64_unpack(DateType.serialize(deserialized_neg, 0)) == ts_ms_neg

    def test_collection_null_support(self):
        """
        Test that null values in collection are decoded properly.

        @jira_ticket PYTHON-1123
        """
        int_list = ListType.apply_parameters([Int32Type])
        value = (
                int32_pack(2) +  # num items
                int32_pack(-1) +  # size of item1
                int32_pack(4) +  # size of item2
                int32_pack(42)  # item2
        )
        assert [None, 42] == int_list.deserialize(value, 3)

        set_list = SetType.apply_parameters([Int32Type])
        assert {None, 42} == set(set_list.deserialize(value, 3))

        value = (
                int32_pack(2) +  # num items
                int32_pack(4) +  # key size of item1
                int32_pack(42) +  # key item1
                int32_pack(-1) +  # value size of item1
                int32_pack(-1) +  # key size of item2
                int32_pack(4) +  # value size of item2
                int32_pack(42)  # value of item2
        )

        map_list = MapType.apply_parameters([Int32Type, Int32Type])

        assert [(42, None), (None, 42)] == map_list.deserialize(value, 3)._items  # OrderedMapSerializedKey

    def test_write_read_string(self):
        with tempfile.TemporaryFile() as f:
            value = u'test'
            write_string(f, value)
            f.seek(0)
            assert read_string(f) == value

    def test_write_read_longstring(self):
        with tempfile.TemporaryFile() as f:
            value = u'test'
            write_longstring(f, value)
            f.seek(0)
            assert read_longstring(f) == value

    def test_write_read_stringmap(self):
        with tempfile.TemporaryFile() as f:
            value = {'key': 'value'}
            write_stringmap(f, value)
            f.seek(0)
            assert read_stringmap(f) == value

    def test_write_read_inet(self):
        with tempfile.TemporaryFile() as f:
            value = ('192.168.1.1', 9042)
            write_inet(f, value)
            f.seek(0)
            assert read_inet(f) == value

        with tempfile.TemporaryFile() as f:
            value = ('2001:db8:0:f101::1', 9042)
            write_inet(f, value)
            f.seek(0)
            assert read_inet(f) == value

    def test_cql_quote(self):
        assert cql_quote(u'test') == "'test'"
        assert cql_quote('test') == "'test'"
        assert cql_quote(0) == '0'


class VectorTests(unittest.TestCase):
    def _normalize_set(self, val):
        if isinstance(val, set) or isinstance(val, util.SortedSet):
            return frozenset([self._normalize_set(v) for v in val])
        return val

    def _round_trip_compare_fn(self, first, second):
        if isinstance(first, float):
            assert first == pytest.approx(second, rel=1e-5)
        elif isinstance(first, list):
            assert len(first) == len(second)
            for (felem, selem) in zip(first, second):
                self._round_trip_compare_fn(felem, selem)
        elif isinstance(first, set) or isinstance(first, frozenset):
            assert len(first) == len(second)
            first_norm = self._normalize_set(first)
            second_norm = self._normalize_set(second)
            assert first_norm == second_norm
        elif isinstance(first, dict):
            for ((fk,fv), (sk,sv)) in zip(first.items(), second.items()):
                self._round_trip_compare_fn(fk, sk)
                self._round_trip_compare_fn(fv, sv)
        else:
            assert first == second

    def _round_trip_test(self, data, ctype_str):
        ctype = parse_casstype_args(ctype_str)
        data_bytes = ctype.serialize(data, 0)
        serialized_size = ctype.subtype.serial_size()
        if serialized_size:
            assert serialized_size * len(data) == len(data_bytes)
        result = ctype.deserialize(data_bytes, 0)
        assert len(data) == len(result)
        for idx in range(0,len(data)):
            self._round_trip_compare_fn(data[idx], result[idx])

    def test_round_trip_basic_types_with_fixed_serialized_size(self):
        self._round_trip_test([True, False, False, True], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.BooleanType, 4)")
        self._round_trip_test([3.4, 2.9, 41.6, 12.0], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)")
        self._round_trip_test([3.4, 2.9, 41.6, 12.0], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.DoubleType, 4)")
        self._round_trip_test([3, 2, 41, 12], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.LongType, 4)")
        self._round_trip_test([3, 2, 41, 12], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.Int32Type, 4)")
        self._round_trip_test([uuid.uuid1(), uuid.uuid1(), uuid.uuid1(), uuid.uuid1()], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.TimeUUIDType, 4)")
        self._round_trip_test([3, 2, 41, 12], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.ShortType, 4)")

    def test_round_trip_basic_types_without_fixed_serialized_size(self):
        # Varints
        self._round_trip_test([3, 2, 41, 12], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.IntegerType, 4)")
        # ASCII text
        self._round_trip_test(["abc", "def", "ghi", "jkl"], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.AsciiType, 4)")
        # UTF8 text
        self._round_trip_test(["abc", "def", "ghi", "jkl"], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.UTF8Type, 4)")
        # Time is something of a weird one.  By rights it should be a fixed size type but C* code marks it as variable
        # size.  We're forced to follow the C* code base (since that's who'll be providing the data we're parsing) so
        # we match what they're doing.
        self._round_trip_test([datetime.time(1,1,1), datetime.time(2,2,2), datetime.time(3,3,3)], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.TimeType, 3)")
        # Duration (containts varints)
        self._round_trip_test([util.Duration(1,1,1), util.Duration(2,2,2), util.Duration(3,3,3)], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.DurationType, 3)")

    def test_round_trip_collection_types(self):
        # List (subtype of fixed size)
        self._round_trip_test([[1, 2, 3, 4], [5, 6], [7, 8, 9, 10], [11, 12]], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.ListType \
                (org.apache.cassandra.db.marshal.Int32Type), 4)")
        # Set (subtype of fixed size)
        self._round_trip_test([set([1, 2, 3, 4]), set([5, 6]), set([7, 8, 9, 10]), set([11, 12])], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.SetType \
                (org.apache.cassandra.db.marshal.Int32Type), 4)")
        # Map (subtype of fixed size)
        self._round_trip_test([{1:1.2}, {2:3.4}, {3:5.6}, {4:7.8}], \
                "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.MapType \
                    (org.apache.cassandra.db.marshal.Int32Type,org.apache.cassandra.db.marshal.FloatType), 4)")
        # List (subtype without fixed size)
        self._round_trip_test([["one","two"], ["three","four"], ["five","six"], ["seven","eight"]], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.ListType \
                (org.apache.cassandra.db.marshal.AsciiType), 4)")
        # Set (subtype without fixed size)
        self._round_trip_test([set(["one","two"]), set(["three","four"]), set(["five","six"]), set(["seven","eight"])], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.SetType \
                (org.apache.cassandra.db.marshal.AsciiType), 4)")
        # Map (subtype without fixed size)
        self._round_trip_test([{1:"one"}, {2:"two"}, {3:"three"}, {4:"four"}], \
                "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.MapType \
                    (org.apache.cassandra.db.marshal.IntegerType,org.apache.cassandra.db.marshal.AsciiType), 4)")
        # List of lists (subtype without fixed size)
        data = [[["one","two"],["three"]], [["four"],["five"]], [["six","seven","eight"]], [["nine"]]]
        ctype = "org.apache.cassandra.db.marshal.VectorType\
                    (org.apache.cassandra.db.marshal.ListType\
                        (org.apache.cassandra.db.marshal.ListType\
                            (org.apache.cassandra.db.marshal.AsciiType)), 4)"
        self._round_trip_test(data, ctype)
        # Set of sets (subtype without fixed size)
        data = [set([frozenset(["one","two"]),frozenset(["three"])]),\
                set([frozenset(["four"]),frozenset(["five"])]),\
                set([frozenset(["six","seven","eight"])]),
                set([frozenset(["nine"])])]
        ctype = "org.apache.cassandra.db.marshal.VectorType\
                    (org.apache.cassandra.db.marshal.SetType\
                        (org.apache.cassandra.db.marshal.SetType\
                            (org.apache.cassandra.db.marshal.AsciiType)), 4)"
        self._round_trip_test(data, ctype)
        # Map of maps (subtype without fixed size)
        data = [{100:{1:"one",2:"two",3:"three"}},\
                {200:{4:"four",5:"five"}},\
                {300:{}},\
                {400:{6:"six"}}]
        ctype = "org.apache.cassandra.db.marshal.VectorType\
                    (org.apache.cassandra.db.marshal.MapType\
                        (org.apache.cassandra.db.marshal.Int32Type,\
                        org.apache.cassandra.db.marshal.MapType \
                            (org.apache.cassandra.db.marshal.IntegerType,org.apache.cassandra.db.marshal.AsciiType)), 4)"
        self._round_trip_test(data, ctype)

    def test_round_trip_vector_of_vectors(self):
        # Subytpes of subtypes with a fixed size
        self._round_trip_test([[1.2, 3.4], [5.6, 7.8], [9.10, 11.12], [13.14, 15.16]], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.VectorType \
                (org.apache.cassandra.db.marshal.FloatType,2), 4)")

        # Subytpes of subtypes without a fixed size
        self._round_trip_test([["one", "two"], ["three", "four"], ["five", "six"], ["seven", "eight"]], \
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.VectorType \
                (org.apache.cassandra.db.marshal.AsciiType,2), 4)")

    # parse_casstype_args() is tested above... we're explicitly concerned about cql_parapmeterized_type() output here
    def test_cql_parameterized_type(self):
        # Base vector functionality
        ctype = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)")
        assert ctype.cql_parameterized_type() == "vector<float, 4>"

        # Test vector-of-vectors
        inner_type = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)"
        ctype = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(%s, 3)" % (inner_type))
        inner_parsed_type = "vector<float, 4>"
        assert ctype.cql_parameterized_type() == "vector<%s, 3>" % (inner_parsed_type)

    def test_typename_is_cql_name(self):
        # typename is the CQL name, as for every other type, so the vector is
        # registered by CQL name and cql_typename() agrees with schema metadata.
        assert VectorType.typename == "vector"
        assert issubclass(_cqltypes["vector"], VectorType)
        casstype = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 3)"
        assert cql_typename(casstype) == "vector<float, 3>"
        assert VectorType.cassname == "VectorType"
        assert issubclass(lookup_casstype(casstype), VectorType)

    def test_serialization_fixed_size_too_small(self):
        ctype = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 5)")
        with pytest.raises(ValueError, match="Expected sequence of size 5 for vector of type float and dimension 5, observed sequence of length 4"):
            ctype.serialize([1.2, 3.4, 5.6, 7.8], 0)

    def test_serialization_fixed_size_too_big(self):
        ctype = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)")
        with pytest.raises(ValueError, match="Expected sequence of size 4 for vector of type float and dimension 4, observed sequence of length 5"):
            ctype.serialize([1.2, 3.4, 5.6, 7.8, 9.10], 0)

    def test_serialization_variable_size_too_small(self):
        ctype = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.IntegerType, 5)")
        with pytest.raises(ValueError, match="Expected sequence of size 5 for vector of type varint and dimension 5, observed sequence of length 4"):
            ctype.serialize([1, 2, 3, 4], 0)

    def test_serialization_variable_size_too_big(self):
        ctype = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.IntegerType, 4)")
        with pytest.raises(ValueError, match="Expected sequence of size 4 for vector of type varint and dimension 4, observed sequence of length 5"):
            ctype.serialize([1, 2, 3, 4, 5], 0)

    def test_deserialization_fixed_size_too_small(self):
        ctype_four = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)")
        ctype_four_bytes = ctype_four.serialize([1.2, 3.4, 5.6, 7.8], 0)
        ctype_five = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 5)")
        with pytest.raises(ValueError, match="Expected vector of type float and dimension 5 to have serialized size 20; observed serialized size of 16 instead"):
            ctype_five.deserialize(ctype_four_bytes, 0)

    def test_deserialization_fixed_size_too_big(self):
        ctype_five = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 5)")
        ctype_five_bytes = ctype_five.serialize([1.2, 3.4, 5.6, 7.8, 9.10], 0)
        ctype_four = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)")
        with pytest.raises(ValueError, match="Expected vector of type float and dimension 4 to have serialized size 16; observed serialized size of 20 instead"):
            ctype_four.deserialize(ctype_five_bytes, 0)

    def test_deserialization_variable_size_too_small(self):
        ctype_four = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.IntegerType, 4)")
        ctype_four_bytes = ctype_four.serialize([1, 2, 3, 4], 0)
        ctype_five = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.IntegerType, 5)")
        with pytest.raises(ValueError, match="Error reading additional data during vector deserialization after successfully adding 4 elements"):
            ctype_five.deserialize(ctype_four_bytes, 0)

    def test_deserialization_variable_size_too_big(self):
        ctype_five = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.IntegerType, 5)")
        ctype_five_bytes = ctype_five.serialize([1, 2, 3, 4, 5], 0)
        ctype_four = parse_casstype_args("org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.IntegerType, 4)")
        with pytest.raises(ValueError, match="Additional bytes remaining after vector deserialization completed"):
            ctype_four.deserialize(ctype_five_bytes, 0)


ZERO = datetime.timedelta(0)


class UTC(datetime.tzinfo):
    """UTC"""

    def utcoffset(self, dt):
        return ZERO

    def tzname(self, dt):
        return "UTC"

    def dst(self, dt):
        return ZERO


try:
    utc_timezone = datetime.timezone.utc
except AttributeError:
    utc_timezone = UTC()


class DateRangeTypeTests(unittest.TestCase):
    dt = datetime.datetime(1990, 2, 3, 13, 58, 45, 777777)
    timestamp = 1485963732404

    def test_month_rounding_creation_failure(self):
        """
        @jira_ticket PYTHON-912
        """
        feb_stamp = ms_timestamp_from_datetime(
            datetime.datetime(2018, 2, 25, 18, 59, 59, 0)
        )
        dr = DateRange(OPEN_BOUND,
                  DateRangeBound(feb_stamp, DateRangePrecision.MONTH))
        dt = datetime_from_timestamp(dr.upper_bound.milliseconds / 1000)
        assert dt.day == 28

        # Leap year
        feb_stamp_leap_year = ms_timestamp_from_datetime(
            datetime.datetime(2016, 2, 25, 18, 59, 59, 0)
        )
        dr = DateRange(OPEN_BOUND,
                       DateRangeBound(feb_stamp_leap_year, DateRangePrecision.MONTH))
        dt = datetime_from_timestamp(dr.upper_bound.milliseconds / 1000)
        assert dt.day == 29

    def test_decode_precision(self):
        assert DateRangeType._decode_precision(6) == 'MILLISECOND'

    def test_decode_precision_error(self):
        with pytest.raises(ValueError):
            DateRangeType._decode_precision(-1)

    def test_encode_precision(self):
        assert DateRangeType._encode_precision('SECOND') == 5

    def test_encode_precision_error(self):
        with pytest.raises(ValueError):
            DateRangeType._encode_precision('INVALID')

    def test_deserialize_single_value(self):
        serialized = (int8_pack(0) +
                      int64_pack(self.timestamp) +
                      int8_pack(3))
        assert DateRangeType.deserialize(serialized, 5) == util.DateRange(value=util.DateRangeBound(
            value=datetime.datetime(2017, 2, 1, 15, 42, 12, 404000),
            precision='HOUR')
        )

    def test_deserialize_closed_range(self):
        serialized = (int8_pack(1) +
                      int64_pack(self.timestamp) +
                      int8_pack(2) +
                      int64_pack(self.timestamp) +
                      int8_pack(6))
        assert DateRangeType.deserialize(serialized, 5) == util.DateRange(
            lower_bound=util.DateRangeBound(
                value=datetime.datetime(2017, 2, 1, 0, 0),
                precision='DAY'
            ),
            upper_bound=util.DateRangeBound(
                value=datetime.datetime(2017, 2, 1, 15, 42, 12, 404000),
                precision='MILLISECOND'
            )
        )

    def test_deserialize_open_high(self):
        serialized = (int8_pack(2) +
                      int64_pack(self.timestamp) +
                      int8_pack(3))
        deserialized = DateRangeType.deserialize(serialized, 5)
        assert deserialized == util.DateRange(
            lower_bound=util.DateRangeBound(
                value=datetime.datetime(2017, 2, 1, 15, 0),
                precision='HOUR'
            ),
            upper_bound=util.OPEN_BOUND
        )

    def test_deserialize_open_low(self):
        serialized = (int8_pack(3) +
                      int64_pack(self.timestamp) +
                      int8_pack(4))
        deserialized = DateRangeType.deserialize(serialized, 5)
        assert deserialized == util.DateRange(
            lower_bound=util.OPEN_BOUND,
            upper_bound=util.DateRangeBound(
                value=datetime.datetime(2017, 2, 1, 15, 42, 20, 1000),
                precision='MINUTE'
            )
        )

    def test_deserialize_single_open(self):
        assert util.DateRange(value=util.OPEN_BOUND) == DateRangeType.deserialize(int8_pack(5), 5)

    def test_serialize_single_value(self):
        serialized = (int8_pack(0) +
                      int64_pack(self.timestamp) +
                      int8_pack(5))
        deserialized = DateRangeType.deserialize(serialized, 5)
        assert deserialized == util.DateRange(
            value=util.DateRangeBound(
                value=datetime.datetime(2017, 2, 1, 15, 42, 12),
                precision='SECOND'
            )
        )

    def test_serialize_closed_range(self):
        serialized = (int8_pack(1) +
                      int64_pack(self.timestamp) +
                      int8_pack(5) +
                      int64_pack(self.timestamp) +
                      int8_pack(0))
        deserialized = DateRangeType.deserialize(serialized, 5)
        assert deserialized == util.DateRange(
            lower_bound=util.DateRangeBound(
                value=datetime.datetime(2017, 2, 1, 15, 42, 12),
                precision='SECOND'
            ),
            upper_bound=util.DateRangeBound(
                value=datetime.datetime(2017, 12, 31),
                precision='YEAR'
            )
        )

    def test_serialize_open_high(self):
        serialized = (int8_pack(2) +
                      int64_pack(self.timestamp) +
                      int8_pack(2))
        deserialized = DateRangeType.deserialize(serialized, 5)
        assert deserialized == util.DateRange(
            lower_bound=util.DateRangeBound(
                value=datetime.datetime(2017, 2, 1),
                precision='DAY'
            ),
            upper_bound=util.OPEN_BOUND
        )

    def test_serialize_open_low(self):
        serialized = (int8_pack(2) +
                      int64_pack(self.timestamp) +
                      int8_pack(3))
        deserialized = DateRangeType.deserialize(serialized, 5)
        assert deserialized == util.DateRange(
            lower_bound=util.DateRangeBound(
                value=datetime.datetime(2017, 2, 1, 15),
                precision='HOUR'
            ),
            upper_bound=util.OPEN_BOUND
        )

    def test_deserialize_both_open(self):
        serialized = (int8_pack(4))
        deserialized = DateRangeType.deserialize(serialized, 5)
        assert deserialized == util.DateRange(
            lower_bound=util.OPEN_BOUND,
            upper_bound=util.OPEN_BOUND
        )

    def test_serialize_single_open(self):
        serialized = DateRangeType.serialize(util.DateRange(
            value=util.OPEN_BOUND,
        ), 5)
        assert int8_pack(5) == serialized

    def test_serialize_both_open(self):
        serialized = DateRangeType.serialize(util.DateRange(
            lower_bound=util.OPEN_BOUND,
            upper_bound=util.OPEN_BOUND
        ), 5)
        assert int8_pack(4) == serialized

    def test_failure_to_serialize_no_value_object(self):
        with pytest.raises(ValueError):
            DateRangeType.serialize(object(), 5)

    def test_failure_to_serialize_no_bounds_object(self):
        class no_bounds_object(object):
            value = lower_bound = None
        with pytest.raises(ValueError):
            DateRangeType.serialize(no_bounds_object, 5)

    def test_serialized_value_round_trip(self):
        vals = [b'\x01\x00\x00\x01%\xe9a\xf9\xd1\x06\x00\x00\x01v\xbb>o\xff\x00',
                b'\x01\x00\x00\x00\xdcm\x03-\xd1\x06\x00\x00\x01v\xbb>o\xff\x00']
        for serialized in vals:
            assert serialized == DateRangeType.serialize(DateRangeType.deserialize(serialized, 0), 0)

    def test_serialize_zero_datetime(self):
        """
        Test serialization where timestamp = 0

        Companion test for test_deserialize_zero_datetime

        @since 2.0.0
        @jira_ticket PYTHON-729
        @expected_result serialization doesn't raise an error

        @test_category data_types
        """
        DateRangeType.serialize(util.DateRange(
            lower_bound=(datetime.datetime(1970, 1, 1), 'YEAR'),
            upper_bound=(datetime.datetime(1970, 1, 1), 'YEAR')
        ), 5)

    def test_deserialize_zero_datetime(self):
        """
        Test deserialization where timestamp = 0

        Reproduces PYTHON-729

        @since 2.0.0
        @jira_ticket PYTHON-729
        @expected_result deserialization doesn't raise an error

        @test_category data_types
        """
        DateRangeType.deserialize(
            (int8_pack(1) +
             int64_pack(0) + int8_pack(0) +
             int64_pack(0) + int8_pack(0)),
            5
        )


class DateRangeDeserializationTests(unittest.TestCase):
    """
    These tests iterate over different timestamp values
    and assert deserialization gives the expected value
    """

    starting_lower_value = 1514744108923
    """
    Sample starting value for the lower bound for DateRange
    """
    starting_upper_value = 2148761288922
    """
    Sample starting value for the upper bound for DateRange
    """

    epoch = datetime.datetime(1970, 1, 1, tzinfo=utc_timezone)

    def test_deserialize_date_range_milliseconds(self):
        """
        Test rounding from DateRange for milliseconds

        @since 2.0.0
        @jira_ticket PYTHON-898
        @expected_result

        @test_category data_types
        """
        for i in range(1000):
            lower_value = self.starting_lower_value + i
            upper_value = self.starting_upper_value + i
            dr = DateRange(DateRangeBound(lower_value, DateRangePrecision.MILLISECOND),
                           DateRangeBound(upper_value, DateRangePrecision.MILLISECOND))
            assert lower_value == dr.lower_bound.milliseconds
            assert upper_value == dr.upper_bound.milliseconds

    def test_deserialize_date_range_seconds(self):
        """
        Test rounding from DateRange for milliseconds

        @since 2.0.0
        @jira_ticket PYTHON-898
        @expected_result

        @test_category data_types
        """

        def truncate_last_figures(number, n=3):
            """
            Truncates last n digits of a number
            """
            return int(str(number)[:-n] + '0' * n)

        for i in range(1000):
            lower_value = self.starting_lower_value + i * 900
            upper_value = self.starting_upper_value + i * 900
            dr = DateRange(DateRangeBound(lower_value, DateRangePrecision.SECOND),
                           DateRangeBound(upper_value, DateRangePrecision.SECOND))

            assert truncate_last_figures(lower_value) == dr.lower_bound.milliseconds
            upper_value = truncate_last_figures(upper_value) + 999
            assert upper_value == dr.upper_bound.milliseconds

    def test_deserialize_date_range_minutes(self):
        """
        Test rounding from DateRange for seconds

        @since 2.4.0
        @jira_ticket PYTHON-898
        @expected_result

        @test_category data_types
        """
        self._deserialize_date_range({"second": 0, "microsecond": 0},
                                     DateRangePrecision.MINUTE,
                                     # This lambda function given a truncated date adds
                                     # one day minus one microsecond in microseconds
                                     lambda x: x + 59 * 1000 + 999,
                                     lambda original_value, i: original_value + i * 900 * 50)

    def test_deserialize_date_range_hours(self):
        """
        Test rounding from DateRange for hours

        @since 2.4.0
        @jira_ticket PYTHON-898
        @expected_result

        @test_category data_types
        """
        self._deserialize_date_range({"minute": 0, "second": 0, "microsecond": 0},
                                     DateRangePrecision.HOUR,
                                     # This lambda function given a truncated date adds
                                     # one hour minus one microsecond in microseconds
                                     lambda x: x +
                                               59 * 60 * 1000 +
                                               59 * 1000 +
                                               999,
                                     lambda original_value, i: original_value + i * 900 * 50 * 60)

    def test_deserialize_date_range_day(self):
        """
        Test rounding from DateRange for hours

        @since 2.4.0
        @jira_ticket PYTHON-898
        @expected_result

        @test_category data_types
        """
        self._deserialize_date_range({"hour": 0, "minute": 0, "second": 0, "microsecond": 0},
                                     DateRangePrecision.DAY,
                                     # This lambda function given a truncated date adds
                                     # one day minus one microsecond in microseconds
                                     lambda x: x +
                                               23 * 60 * 60 * 1000 +
                                               59 * 60 * 1000 +
                                               59 * 1000 +
                                               999,
                                     lambda original_value, i: original_value + i * 900 * 50 * 60 * 24)

    @unittest.skip("This is currently failig, see PYTHON-912")
    def test_deserialize_date_range_month(self):
        """
        Test rounding from DateRange for months

        @since 2.4.0
        @jira_ticket PYTHON-898
        @expected_result

        @test_category data_types
        """
        def get_upper_bound(seconds):
            """
            function that given a truncated date in seconds from the epoch returns that same date
            but with the microseconds set to 999999, seconds to 59, minutes to 59, hours to 23
            and days 28, 29, 30 or 31 depending on the month.
            The way to do this is to add one month and leave the date at YEAR-MONTH-01 00:00:00 000000.
            Then substract one millisecond.
            """
            dt = datetime.datetime.fromtimestamp(seconds / 1000.0, tz=utc_timezone)
            dt = dt + datetime.timedelta(days=32)
            dt = dt.replace(day=1) - datetime.timedelta(microseconds=1)
            return int((dt - self.epoch).total_seconds() * 1000)
        self._deserialize_date_range({"day": 1, "hour": 0, "minute": 0, "second": 0, "microsecond": 0},
                                     DateRangePrecision.MONTH,
                                     get_upper_bound,
                                     lambda original_value, i: original_value + i * 900 * 50 * 60 * 24 * 30)

    def test_deserialize_date_range_year(self):
        """
        Test rounding from DateRange for year

        @since 2.4.0
        @jira_ticket PYTHON-898
        @expected_result

        @test_category data_types
        """
        def get_upper_bound(seconds):
            """
            function that given a truncated date in seconds from the epoch returns that same date
            but with the microseconds set to 999999, seconds to 59, minutes to 59, hours to 23
            days 28, 29, 30 or 31 depending on the month and months to 12.
            The way to do this is to add one year and leave the date at YEAR-01-01 00:00:00 000000.
            Then substract one millisecond.
            """
            dt = datetime.datetime.fromtimestamp(seconds / 1000.0, tz=utc_timezone)
            dt = dt + datetime.timedelta(days=370)
            dt = dt.replace(day=1) - datetime.timedelta(microseconds=1)

            diff = time.mktime(dt.timetuple()) - time.mktime(self.epoch.timetuple())
            return diff * 1000 + 999
            # This doesn't work for big values because it loses precision
            #return int((dt - self.epoch).total_seconds() * 1000)
        self._deserialize_date_range({"month": 1, "day": 1, "hour": 0, "minute": 0, "second": 0, "microsecond": 0},
                                     DateRangePrecision.YEAR,
                                     get_upper_bound,
                                     lambda original_value, i: original_value + i * 900 * 50 * 60 * 24 * 30 * 12 * 7)

    def _deserialize_date_range(self, truncate_kwargs, precision,
                                round_up_truncated_upper_value, increment_loop_variable):
        """
        This functions iterates over several DateRange objects determined by
        lower_value upper_value which are given as a value that represents seconds since the epoch.
        We want to make sure the lower_value is correctly rounded down and the upper value is correctly rounded up.
        In the case of rounding down we verify that the rounded down value
        has the appropriate fields set to the minimum they could possible have. That is
        1 for months, 1 for days, 0 for hours, 0 for minutes, 0 for seconds, 0 for microseconds.
        We use the generic function truncate_date which depends on truncate_kwargs for this

        In the case of rounding up we verify that the rounded up value has the appropriate fields set
        to the maximum they could possible have. This is calculated by round_up_truncated_upper_value
        which input is the truncated value from before. It is passed as an argument as the way
        of calculating this is is different for every precision.

        :param truncate_kwargs: determine what values to truncate in truncate_date
        :param precision: :class:`~util.DateRangePrecision`
        :param round_up_truncated_upper_value: this is a function that gets a truncated date and
        returns a new date with some fields set to the maximum possible value
        :param increment_loop_variable: this is a function that given a starting value and the iteration
        value returns a new date to serve as lower_bound/upper_bound. We need this because the value by which
        dates are incremented depends on if the precision is seconds, minutes, hours, days and months
        :return:
        """

        def truncate_date(number):
            """
            Given a date in seconds since the epoch truncates ups to a certain precision depending on
            truncate_kwargs.
            The return is the truncated date in seconds since the epoch.
            For example if truncate_kwargs = {"hour": 0, "minute": 0, "second": 0, "microsecond": 0} the returned
            value will be the original given date but with the hours, minutes, seconds and microseconds set to 0
            """
            dt = datetime.datetime.fromtimestamp(number / 1000.0, tz=utc_timezone)
            dt = dt.replace(**truncate_kwargs)
            return round((dt - self.epoch).total_seconds() * 1000.0)

        for i in range(1000):
            # We increment the lower_value and upper_value according to increment_loop_variable
            lower_value = increment_loop_variable(self.starting_lower_value, i)
            upper_value = increment_loop_variable(self.starting_upper_value, i)

            # Inside the __init__ for DateRange the rounding up and down should happen
            dr = DateRange(DateRangeBound(lower_value, precision),
                           DateRangeBound(upper_value, precision))

            # We verify that rounded value corresponds with what we would expect
            assert truncate_date(lower_value) == dr.lower_bound.milliseconds
            upper_value = round_up_truncated_upper_value(truncate_date(upper_value))
            assert upper_value == dr.upper_bound.milliseconds


class TestOrdering(unittest.TestCase):
    def _shuffle_lists(self, *args):
        return [item for sublist in zip(*args) for item in sublist]

    def test_host_order(self):
        """
        Test Host class is ordered consistently

        @since 3.9
        @jira_ticket PYTHON-714
        @expected_result the hosts are ordered correctly

        @test_category data_types
        """
        hosts = [Host(addr, SimpleConvictionPolicy, host_id=uuid.UUID(int=index))
                 for index, addr in enumerate(
                     ("127.0.0.4", "127.0.0.3", "127.0.0.2", "127.0.0.1"),
                     start=1)]
        shared_id = uuid.uuid4()
        hosts_equal = [Host(addr, SimpleConvictionPolicy, host_id=shared_id) for addr in
                       ("127.0.0.1", "127.0.0.2")]
        hosts_equal_conviction = [Host("127.0.0.1", SimpleConvictionPolicy, host_id=shared_id),
                                  Host("127.0.0.2", ConvictionPolicy, host_id=shared_id)]
        check_sequence_consistency(hosts)
        check_sequence_consistency(hosts_equal, equal=True)
        check_sequence_consistency(hosts_equal_conviction, equal=True)

    def test_date_order(self):
        """
        Test Date class is ordered consistently

        @since 3.9
        @jira_ticket PYTHON-714
        @expected_result the dates are ordered correctly

        @test_category data_types
        """
        dates_from_string = [Date("2017-01-01"), Date("2017-01-05"), Date("2017-01-09"), Date("2017-01-13")]
        dates_from_string_equal = [Date("2017-01-01"), Date("2017-01-01")]
        check_sequence_consistency(dates_from_string)
        check_sequence_consistency(dates_from_string_equal, equal=True)

        date_format = "%Y-%m-%d"

        dates_from_value = [
            Date((datetime.datetime.strptime(dtstr, date_format) -
                  datetime.datetime(1970, 1, 1)).days)
            for dtstr in ("2017-01-02", "2017-01-06", "2017-01-10", "2017-01-14")
        ]
        dates_from_value_equal = [Date(1), Date(1)]
        check_sequence_consistency(dates_from_value)
        check_sequence_consistency(dates_from_value_equal, equal=True)

        dates_from_datetime = [Date(datetime.datetime.strptime(dtstr, date_format))
                               for dtstr in ("2017-01-03", "2017-01-07", "2017-01-11", "2017-01-15")]
        dates_from_datetime_equal = [Date(datetime.datetime.strptime("2017-01-01", date_format)),
                               Date(datetime.datetime.strptime("2017-01-01", date_format))]
        check_sequence_consistency(dates_from_datetime)
        check_sequence_consistency(dates_from_datetime_equal, equal=True)

        dates_from_date = [
            Date(datetime.datetime.strptime(dtstr, date_format).date()) for dtstr in
            ("2017-01-04", "2017-01-08", "2017-01-12", "2017-01-16")
        ]
        dates_from_date_equal = [datetime.datetime.strptime(dtstr, date_format) for dtstr in
                                 ("2017-01-09", "2017-01-9")]

        check_sequence_consistency(dates_from_date)
        check_sequence_consistency(dates_from_date_equal, equal=True)

        check_sequence_consistency(self._shuffle_lists(dates_from_string, dates_from_value,
                                                             dates_from_datetime, dates_from_date))

    def test_timer_order(self):
        """
        Test Time class is ordered consistently

        @since 3.9
        @jira_ticket PYTHON-714
        @expected_result the times are ordered correctly

        @test_category data_types
        """
        time_from_int = [Time(1000), Time(4000), Time(7000), Time(10000)]
        time_from_int_equal = [Time(1), Time(1)]
        check_sequence_consistency(time_from_int)
        check_sequence_consistency(time_from_int_equal, equal=True)

        time_from_datetime = [Time(datetime.time(hour=0, minute=0, second=0, microsecond=us))
                              for us in (2, 5, 8, 11)]
        time_from_datetime_equal = [Time(datetime.time(hour=0, minute=0, second=0, microsecond=us))
                                    for us in (1, 1)]
        check_sequence_consistency(time_from_datetime)
        check_sequence_consistency(time_from_datetime_equal, equal=True)

        time_from_string = [Time("00:00:00.000003000"), Time("00:00:00.000006000"),
                            Time("00:00:00.000009000"), Time("00:00:00.000012000")]
        time_from_string_equal = [Time("00:00:00.000004000"), Time("00:00:00.000004000")]
        check_sequence_consistency(time_from_string)
        check_sequence_consistency(time_from_string_equal, equal=True)

        check_sequence_consistency(self._shuffle_lists(time_from_int, time_from_datetime, time_from_string))

    def test_token_order(self):
        """
        Test Token class is ordered consistently

        @since 3.9
        @jira_ticket PYTHON-714
        @expected_result the tokens are ordered correctly

        @test_category data_types
        """
        tokens = [Token(1), Token(2), Token(3), Token(4)]
        tokens_equal = [Token(1), Token(1)]
        check_sequence_consistency(tokens)
        check_sequence_consistency(tokens_equal, equal=True)



try:
    import numpy as np

    _HAVE_NUMPY = True
except ImportError:
    _HAVE_NUMPY = False


@unittest.skipUnless(_HAVE_NUMPY, "NumPy not installed")
class VectorNumpySerializeTests(unittest.TestCase):
    """Tests for NumPy fast path in VectorType.serialize()."""

    FLOAT_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)"
    DOUBLE_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.DoubleType, 4)"
    INT32_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.Int32Type, 4)"
    BIGINT_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.LongType, 4)"

    def _get_ctype(self, ctype_str):
        return parse_casstype_args(ctype_str)

    # -- NumPy dtype is resolved lazily from the parameterized subtype --

    def test_numpy_dtype_cached_for_float(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        self.assertEqual(ctype._get_numpy_dtype(), np.dtype(">f4"))

    def test_numpy_dtype_cached_for_double(self):
        ctype = self._get_ctype(self.DOUBLE_CTYPE)
        self.assertEqual(ctype._get_numpy_dtype(), np.dtype(">f8"))

    def test_numpy_dtype_cached_for_int32(self):
        ctype = self._get_ctype(self.INT32_CTYPE)
        self.assertEqual(ctype._get_numpy_dtype(), np.dtype(">i4"))

    def test_numpy_dtype_cached_for_bigint(self):
        ctype = self._get_ctype(self.BIGINT_CTYPE)
        self.assertEqual(ctype._get_numpy_dtype(), np.dtype(">i8"))

    def test_numpy_dtype_not_inherited_by_reparameterized_type(self):
        floats = VectorType.apply_parameters([FloatType, 3], None)
        self.assertEqual(floats._get_numpy_dtype(), np.dtype(">f4"))
        ints = floats.apply_parameters([Int32Type, 3], None)
        self.assertEqual(ints._get_numpy_dtype(), np.dtype(">i4"))

    def test_numpy_dtype_none_for_variable_size_numeric_subtype(self):
        """ShortType/ByteType have no fixed serial_size(), so numpy fast path is disabled."""
        for ctype_str in [
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.ShortType, 4)",
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.ByteType, 4)",
        ]:
            ctype = self._get_ctype(ctype_str)
            self.assertIsNone(ctype._get_numpy_dtype())

    def test_numpy_dtype_none_for_unsupported_subtype(self):
        """Subtypes without a fixed-size wire format (e.g. AsciiType) have no NumPy dtype."""
        ctype = self._get_ctype(
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.AsciiType, 4)"
        )
        self.assertIsNone(ctype._get_numpy_dtype())

    # -- NumPy fast path: correctness (result matches list path) --

    def test_numpy_float32_matches_list_serialize(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        data = [1.0, 2.0, 3.0, 4.0]
        list_result = ctype.serialize(data, 4)
        arr = np.array(data, dtype=np.float32)
        numpy_result = ctype.serialize(arr, 4)
        self.assertEqual(list_result, numpy_result)

    def test_numpy_float64_matches_list_serialize(self):
        ctype = self._get_ctype(self.DOUBLE_CTYPE)
        data = [1.5, 2.5, 3.5, 4.5]
        list_result = ctype.serialize(data, 4)
        arr = np.array(data, dtype=np.float64)
        numpy_result = ctype.serialize(arr, 4)
        self.assertEqual(list_result, numpy_result)

    def test_numpy_int32_matches_list_serialize(self):
        ctype = self._get_ctype(self.INT32_CTYPE)
        data = [10, 20, 30, 40]
        list_result = ctype.serialize(data, 4)
        arr = np.array(data, dtype=np.int32)
        numpy_result = ctype.serialize(arr, 4)
        self.assertEqual(list_result, numpy_result)

    def test_numpy_bool_array_serializes_as_int_elements(self):
        """A bool ndarray bound to a vector<int, N> subtype is serialized on
        the fast path as 0/1 int32 elements. This is a deliberate behavior
        change vs master (which raised struct.error): numpy.can_cast(bool,
        int32, casting='safe') is True, so the ndarray fast path converts
        the booleans with asarray() instead of falling back to the
        element-by-element path."""
        ctype = self._get_ctype(
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.Int32Type, 3)"
        )
        arr = np.array([True, False, True])
        self.assertEqual(
            ctype.serialize(arr, 4),
            int32_pack(1) + int32_pack(0) + int32_pack(1))
        # 3 elements x 4 bytes of int32 wire format, not 3 bytes of bools.
        self.assertEqual(len(ctype.serialize(arr, 4)), 12)

    def test_numpy_bigint_matches_list_serialize(self):
        ctype = self._get_ctype(self.BIGINT_CTYPE)
        data = [100, 200, 300, 400]
        list_result = ctype.serialize(data, 4)
        arr = np.array(data, dtype=np.int64)
        numpy_result = ctype.serialize(arr, 4)
        self.assertEqual(list_result, numpy_result)

    # -- NumPy fast path: safe dtype widening (no precision loss) --

    def test_numpy_widens_float32_to_float64(self):
        """float32 -> float64 is a safe widening conversion, should work."""
        ctype = self._get_ctype(self.DOUBLE_CTYPE)
        data = [1.0, 2.0, 3.0, 4.0]
        list_result = ctype.serialize(data, 4)
        arr_f32 = np.array(data, dtype=np.float32)
        numpy_result = ctype.serialize(arr_f32, 4)
        self.assertEqual(list_result, numpy_result)

    def test_numpy_widens_int32_to_int64(self):
        """int32 -> int64 is a safe widening conversion, should work."""
        ctype = self._get_ctype(self.BIGINT_CTYPE)
        data = [10, 20, 30, 40]
        list_result = ctype.serialize(data, 4)
        arr_i32 = np.array(data, dtype=np.int32)
        numpy_result = ctype.serialize(arr_i32, 4)
        self.assertEqual(list_result, numpy_result)

    # -- NumPy fast path: unsafe dtype falls back to element-by-element --

    def test_numpy_falls_back_to_elementwise_for_float64(self):
        """float64 -> float32 is unsafe, so serialize() falls back to the element-by-element path."""
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        arr_f64 = np.array([1.0, 2.0, 3.0, 4.0], dtype=np.float64)
        result = ctype.serialize(arr_f64, 4)
        self.assertEqual(result, ctype.serialize([1.0, 2.0, 3.0, 4.0], 4))

    def test_numpy_falls_back_to_elementwise_for_int64(self):
        """int64 -> int32 is unsafe, so serialize() falls back to the element-by-element path."""
        ctype = self._get_ctype(self.INT32_CTYPE)
        arr_i64 = np.array([10, 20, 30, 40], dtype=np.int64)
        result = ctype.serialize(arr_i64, 4)
        self.assertEqual(result, ctype.serialize([10, 20, 30, 40], 4))

    def test_numpy_falls_back_to_elementwise_for_object_dtype(self):
        """Object-dtype arrays cannot be cast safely; fall back to the element-by-element path."""
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        arr_obj = np.array([1.0, 2.0, 3.0, 4.0], dtype=object)
        result = ctype.serialize(arr_obj, 4)
        self.assertEqual(result, ctype.serialize([1.0, 2.0, 3.0, 4.0], 4))

    # -- NumPy fast path: round-trip (serialize -> deserialize) --

    def test_numpy_round_trip_float(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        data = np.array([1.5, 2.5, 3.5, 4.5], dtype=np.float32)
        serialized = ctype.serialize(data, 4)
        deserialized = ctype.deserialize(serialized, 4)
        np.testing.assert_allclose(deserialized, data, rtol=1e-5)

    def test_numpy_round_trip_double(self):
        ctype = self._get_ctype(self.DOUBLE_CTYPE)
        data = np.array([1.5, 2.5, 3.5, 4.5], dtype=np.float64)
        serialized = ctype.serialize(data, 4)
        deserialized = ctype.deserialize(serialized, 4)
        np.testing.assert_allclose(deserialized, data, rtol=1e-10)

    # -- NumPy fast path: error cases --

    def test_numpy_wrong_shape_raises(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        arr = np.array([1.0, 2.0, 3.0], dtype=np.float32)  # 3 elements, expected 4
        with pytest.raises(ValueError, match="Expected ndarray of shape"):
            ctype.serialize(arr, 4)

    def test_numpy_column_array_uses_element_path(self):
        """(N, 1) must behave as on the element path, whose outcome depends on the NumPy version."""
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        arr = np.array([[1.0], [2.0], [3.0], [4.0]], dtype=np.float32)

        def outcome(value):
            try:
                return ctype.serialize(value, 4)
            except Exception as exc:
                return type(exc)

        self.assertEqual(outcome(arr), outcome(list(arr)))

    def test_numpy_2d_array_raises(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        arr = np.array([[1.0, 2.0, 3.0, 4.0]], dtype=np.float32)  # 2D
        with pytest.raises(ValueError, match="Expected ndarray of shape"):
            ctype.serialize(arr, 4)

    def test_numpy_falls_back_to_list_for_unsupported_subtype(self):
        """For subtypes without a NumPy dtype mapping, ndarray input should fall through to the list path."""
        ctype = self._get_ctype(
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.AsciiType, 3)"
        )
        arr = np.array(["abc", "def", "ghi"], dtype=object)
        result = ctype.serialize(arr, 4)
        list_result = ctype.serialize(["abc", "def", "ghi"], 4)
        self.assertEqual(result, list_result)

    def test_masked_array_falls_back_to_element_path(self):
        """numpy.ma.MaskedArray must not take the ndarray fast path:
        numpy.asarray() would silently drop the mask and write the
        masked-out values to the wire."""
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        # The underlying data at the masked slot (2.0) is deliberately
        # distinct so a mask-dropping fast path would be detectable.
        arr = np.ma.MaskedArray(
            [1.0, 2.0, 3.0, 4.0], mask=[False, True, False, False], dtype=np.float32)
        serialized = ctype.serialize(arr, 4)
        # Unmasked elements are serialized normally...
        self.assertEqual(serialized[:4], struct.pack('>f', 1.0))
        self.assertEqual(serialized[8:12], struct.pack('>f', 3.0))
        self.assertEqual(serialized[12:], struct.pack('>f', 4.0))
        # ...and the masked element must not carry the underlying 2.0 that
        # a mask-dropping asarray() would have written.
        self.assertNotEqual(serialized[4:8], struct.pack('>f', 2.0))
        # The output matches the element-by-element path, where each
        # element (including the masked constant) is serialized
        # individually.
        self.assertEqual(
            serialized,
            ctype.serialize([1.0, np.ma.masked, 3.0, 4.0], 4))


class VectorBytesElementSemanticsTests(unittest.TestCase):
    """Regression tests: plain bytes/bytearray are element sequences.

    ``VectorType.serialize()`` must keep serializing plain ``bytes`` and
    ``bytearray`` input element by element, exactly as it did before NumPy
    support was added: iterating bytes yields ints, and each int is one
    element value for the subtype's serializer.  A byte string is therefore
    a valid sequence of elements, not a pre-serialized blob.
    """

    def _get_ctype(self, ctype_str):
        return parse_casstype_args(ctype_str)

    def test_bytes_are_int_elements_for_int_subtype(self):
        """b'\\x01\\x02\\x03' for vector<int, 3> serializes as three
        4-byte big-endian int32 elements, not as a 3-byte passthrough."""
        ctype = self._get_ctype(
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.Int32Type, 3)"
        )
        self.assertEqual(
            ctype.serialize(b'\x01\x02\x03', 4),
            int32_pack(1) + int32_pack(2) + int32_pack(3))
        self.assertEqual(len(ctype.serialize(b'\x01\x02\x03', 4)), 12)
        self.assertEqual(
            ctype.serialize(b'\x01\x02\x03', 4),
            ctype.serialize([1, 2, 3], 4))

    def test_bytes_are_float_elements_for_float_subtype(self):
        ctype = self._get_ctype(
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)"
        )
        # Each byte is a float element value (1, 2, 3, 4), so the wire
        # format is four 4-byte floats, not a 4-byte passthrough.
        self.assertEqual(
            ctype.serialize(b'\x01\x02\x03\x04', 4),
            ctype.serialize([1.0, 2.0, 3.0, 4.0], 4))
        self.assertEqual(len(ctype.serialize(b'\x01\x02\x03\x04', 4)), 16)

    def test_bytearray_is_element_sequence(self):
        ctype = self._get_ctype(
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.Int32Type, 3)"
        )
        self.assertEqual(
            ctype.serialize(bytearray(b'\x01\x02\x03'), 4),
            ctype.serialize([1, 2, 3], 4))
        self.assertEqual(len(ctype.serialize(bytearray(b'\x01\x02\x03'), 4)), 12)

    def test_bytes_accepted_element_wise_for_variable_size_subtype(self):
        """Variable-size subtypes accept bytes element-wise too: each byte
        is one varint element (0x80 -> 128, which occupies two wire bytes)."""
        ctype = self._get_ctype(
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.IntegerType, 2)"
        )
        self.assertEqual(
            ctype.serialize(b'\x80\x01', 4),
            ctype.serialize([128, 1], 4))
        # uvint(2) + varint(128) + uvint(1) + varint(1): 128 occupies two
        # wire bytes (a leading 0x00 marks it positive), so the vector is
        # five bytes - not the two raw input bytes.
        self.assertEqual(len(ctype.serialize(b'\x80\x01', 4)), 5)

    def test_wrong_length_bytes_go_through_element_path(self):
        """12 bytes for vector<float, 4> are 12 elements, so they raise the
        element-path "sequence of size" error - not a pre-serialized-blob
        error."""
        ctype = self._get_ctype(
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)"
        )
        with pytest.raises(ValueError,
                           match="observed sequence of length 12"):
            ctype.serialize(b'\x00' * 12, 4)


class VectorPreSerializedBytesTests(unittest.TestCase):
    """Tests for the PreSerializedBytes opt-in wrapper.

    PreSerializedBytes is the unambiguous way to hand the driver a
    pre-serialized blob: ``VectorType.serialize()`` passes the wrapped
    value through verbatim instead of treating it as an element sequence.
    """

    FLOAT_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)"
    VARINT_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.IntegerType, 3)"

    def _get_ctype(self, ctype_str):
        return parse_casstype_args(ctype_str)

    def test_passthrough_exact_size(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        original = ctype.serialize([1.0, 2.0, 3.0, 4.0], 4)
        blob = PreSerializedBytes(original)
        passthrough = ctype.serialize(blob, 4)
        self.assertEqual(passthrough, original)
        self.assertIsInstance(passthrough, bytes)

    def test_wrong_length_raises(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        with pytest.raises(ValueError, match="Pre-serialized blob"):
            ctype.serialize(PreSerializedBytes(b'\x00' * 12), 4)  # 12 bytes, expected 16

    def test_variable_size_subtype_passes_through_unvalidated(self):
        """A variable-size subtype has no single expected length, so a
        wrapped blob passes through without a length check."""
        ctype = self._get_ctype(self.VARINT_CTYPE)
        blob = PreSerializedBytes(b'\x05\x03')
        self.assertEqual(ctype.serialize(blob, 4), b'\x05\x03')

    def test_wrapper_is_a_bytes_subclass(self):
        blob = PreSerializedBytes(b'\x01\x02\x03')
        self.assertIsInstance(blob, bytes)
        self.assertEqual(blob, b'\x01\x02\x03')
        self.assertEqual(blob[:2], b'\x01\x02')

    def test_wrapper_rejects_non_bytes(self):
        with pytest.raises(TypeError, match="PreSerializedBytes"):
            PreSerializedBytes([1, 2, 3])

    def test_wrapper_rejects_str(self):
        with pytest.raises(TypeError, match="PreSerializedBytes"):
            PreSerializedBytes('not bytes')

    @unittest.skipUnless(_HAVE_NUMPY, "NumPy not installed")
    def test_bulk_rows_round_trip_through_serialize(self):
        """Rows from serialize_numpy_bulk flow back through
        VectorType.serialize() unchanged (no double serialization)."""
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        arr = np.array([[1.0, 2.0, 3.0, 4.0]], dtype=np.float32)
        bulk = ctype.serialize_numpy_bulk(arr)
        self.assertIsInstance(bulk[0], PreSerializedBytes)
        re_serialized = ctype.serialize(bulk[0], 4)
        self.assertEqual(bulk[0], re_serialized)
        deserialized = ctype.deserialize(re_serialized, 4)
        np.testing.assert_allclose(deserialized, [1.0, 2.0, 3.0, 4.0], rtol=1e-5)


class VectorPreSerializedBytesWithoutNumpyTests(unittest.TestCase):
    """Regression tests for the PreSerializedBytes opt-in when NumPy
    support is unavailable.

    Neither the element-by-element path (including plain bytes/bytearray
    input) nor the PreSerializedBytes passthrough may consult NumPy.  These
    tests run unconditionally and simulate that by making
    ``cassandra.cqltypes._get_numpy`` blow up if it is ever called.
    """

    FLOAT_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)"

    def _get_ctype(self):
        return parse_casstype_args(self.FLOAT_CTYPE)

    def test_bytes_element_path_does_not_require_numpy(self):
        ctype = self._get_ctype()
        with patch('cassandra.cqltypes._get_numpy', side_effect=AssertionError('NumPy consulted')):
            element = ctype.serialize(b'\x01\x02\x03\x04', 4)  # element-by-element path
        self.assertEqual(element, ctype.serialize([1.0, 2.0, 3.0, 4.0], 4))

    def test_bytearray_element_path_does_not_require_numpy(self):
        ctype = self._get_ctype()
        with patch('cassandra.cqltypes._get_numpy', side_effect=AssertionError('NumPy consulted')):
            element = ctype.serialize(bytearray(b'\x01\x02\x03\x04'), 4)
        self.assertEqual(element, ctype.serialize([1.0, 2.0, 3.0, 4.0], 4))

    def test_pre_serialized_passthrough_does_not_require_numpy(self):
        ctype = self._get_ctype()
        original = ctype.serialize([1.0, 2.0, 3.0, 4.0], 4)
        with patch('cassandra.cqltypes._get_numpy', side_effect=AssertionError('NumPy consulted')):
            passthrough = ctype.serialize(PreSerializedBytes(original), 4)
        self.assertEqual(passthrough, original)

    def test_wrong_length_pre_serialized_raises_without_numpy(self):
        """The wrapped blob's length check does not depend on NumPy, so a
        wrong-length blob still raises its own error rather than falling
        through to the element-by-element path and raising a confusing
        "sequence length" error."""
        ctype = self._get_ctype()
        with patch('cassandra.cqltypes._get_numpy', side_effect=AssertionError('NumPy consulted')):
            with pytest.raises(ValueError, match="Pre-serialized blob"):
                ctype.serialize(PreSerializedBytes(b'\x00' * 12), 4)  # 12 bytes, expected 16


class VectorBindPathTests(unittest.TestCase):
    """End-to-end tests for vector values bound through
    ``BoundStatement.bind()``, using a locally constructed prepared
    statement (no cluster required)."""

    FLOAT_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)"
    INT_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.Int32Type, 3)"

    def _bind(self, ctype_str, value):
        column_metadata = [ColumnMetadata('keyspace', 'cf', 'v',
                                          parse_casstype_args(ctype_str))]
        prepared = PreparedStatement(column_metadata=column_metadata,
                                     query_id=None,
                                     routing_key_indexes=[],
                                     query=None,
                                     keyspace='keyspace',
                                     protocol_version=4,
                                     result_metadata=None,
                                     result_metadata_id=None)
        return BoundStatement(prepared_statement=prepared).bind([value])

    def test_bind_plain_bytes_serializes_element_wise(self):
        """Plain bytes bound to a vector<int, 3> column are serialized as
        three int elements, preserving the long-standing semantics."""
        bound = self._bind(self.INT_CTYPE, b'\x01\x02\x03')
        self.assertEqual(bound.values[0],
                         int32_pack(1) + int32_pack(2) + int32_pack(3))

    @unittest.skipUnless(_HAVE_NUMPY, "NumPy not installed")
    def test_bind_pre_serialized_bulk_row(self):
        """A PreSerializedBytes row from serialize_numpy_bulk() flows
        through bind() without further conversion."""
        ctype = parse_casstype_args(self.FLOAT_CTYPE)
        arr = np.array([[1.0, 2.0, 3.0, 4.0]], dtype=np.float32)
        blob = ctype.serialize_numpy_bulk(arr)[0]
        bound = self._bind(self.FLOAT_CTYPE, blob)
        self.assertEqual(bound.values[0], blob)

    @unittest.skipUnless(_HAVE_NUMPY, "NumPy not installed")
    def test_bind_ndarray(self):
        """A 1-D ndarray bound to a vector<float, 4> column takes the NumPy
        fast path."""
        arr = np.array([1.0, 2.0, 3.0, 4.0], dtype=np.float32)
        bound = self._bind(self.FLOAT_CTYPE, arr)
        self.assertEqual(bound.values[0], arr.astype('>f4').tobytes())


@unittest.skipUnless(_HAVE_NUMPY, "NumPy not installed")
class VectorSerializeNumpyBulkTests(unittest.TestCase):
    """Tests for VectorType.serialize_numpy_bulk()."""

    FLOAT_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 4)"
    DOUBLE_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.DoubleType, 3)"
    INT32_CTYPE = "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.Int32Type, 4)"

    def _get_ctype(self, ctype_str):
        return parse_casstype_args(ctype_str)

    def test_bulk_float32_matches_individual(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        vectors = np.array(
            [[1.0, 2.0, 3.0, 4.0], [5.0, 6.0, 7.0, 8.0], [9.0, 10.0, 11.0, 12.0]],
            dtype=np.float32,
        )
        bulk = ctype.serialize_numpy_bulk(vectors)
        self.assertEqual(len(bulk), 3)
        for i in range(3):
            individual = ctype.serialize(vectors[i], 4)
            self.assertEqual(bulk[i], individual)

    def test_bulk_float64_matches_individual(self):
        ctype = self._get_ctype(self.DOUBLE_CTYPE)
        vectors = np.array([[1.5, 2.5, 3.5], [4.5, 5.5, 6.5]], dtype=np.float64)
        bulk = ctype.serialize_numpy_bulk(vectors)
        self.assertEqual(len(bulk), 2)
        for i in range(2):
            individual = ctype.serialize(vectors[i], 4)
            self.assertEqual(bulk[i], individual)

    def test_bulk_int32_matches_individual(self):
        ctype = self._get_ctype(self.INT32_CTYPE)
        vectors = np.array([[10, 20, 30, 40], [50, 60, 70, 80]], dtype=np.int32)
        bulk = ctype.serialize_numpy_bulk(vectors)
        self.assertEqual(len(bulk), 2)
        for i in range(2):
            individual = ctype.serialize(vectors[i], 4)
            self.assertEqual(bulk[i], individual)

    def test_bulk_widens_int32_to_int64(self):
        """Widening int32 -> int64 should work in bulk path."""
        ctype = self._get_ctype(
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.LongType, 4)"
        )
        vectors = np.array([[10, 20, 30, 40]], dtype=np.int32)
        bulk = ctype.serialize_numpy_bulk(vectors)
        individual = ctype.serialize(np.array([10, 20, 30, 40], dtype=np.int32), 4)
        self.assertEqual(bulk[0], individual)

    def test_bulk_rejects_float64_to_float32(self):
        """float64 -> float32 is unsafe narrowing, should raise TypeError."""
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        vectors = np.array([[1.0, 2.0, 3.0, 4.0]], dtype=np.float64)
        with pytest.raises(TypeError, match="Unsafe dtype conversion"):
            ctype.serialize_numpy_bulk(vectors)

    def test_bulk_rejects_int64_to_int32(self):
        """int64 -> int32 is unsafe narrowing, should raise TypeError."""
        ctype = self._get_ctype(self.INT32_CTYPE)
        vectors = np.array([[10, 20, 30, 40]], dtype=np.int64)
        with pytest.raises(TypeError, match="Unsafe dtype conversion"):
            ctype.serialize_numpy_bulk(vectors)

    def test_bulk_rejects_64bit_int_to_double(self):
        """can_cast() calls these safe, but values above 2**53 would be rounded."""
        ctype = self._get_ctype(self.DOUBLE_CTYPE)
        for dtype in (np.int64, np.uint64):
            with pytest.raises(TypeError, match="Unsafe dtype conversion"):
                ctype.serialize_numpy_bulk(np.array([[2 ** 53 + 1, 0, 0]], dtype=dtype))

    def test_bulk_round_trip(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        vectors = np.random.rand(100, 4).astype(np.float32)
        bulk = ctype.serialize_numpy_bulk(vectors)
        for i in range(100):
            deserialized = ctype.deserialize(bulk[i], 4)
            np.testing.assert_allclose(deserialized, vectors[i], rtol=1e-5)

    def test_bulk_single_row(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        vectors = np.array([[1.0, 2.0, 3.0, 4.0]], dtype=np.float32)
        bulk = ctype.serialize_numpy_bulk(vectors)
        self.assertEqual(len(bulk), 1)

    def test_bulk_empty_array(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        vectors = np.empty((0, 4), dtype=np.float32)
        bulk = ctype.serialize_numpy_bulk(vectors)
        self.assertEqual(len(bulk), 0)

    def test_bulk_fortran_order_array(self):
        """Column-major (Fortran) arrays should be handled correctly."""
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        vectors_c = np.array(
            [[1.0, 2.0, 3.0, 4.0], [5.0, 6.0, 7.0, 8.0]], dtype=np.float32, order="C"
        )
        vectors_f = np.asfortranarray(vectors_c)
        self.assertFalse(vectors_f.flags["C_CONTIGUOUS"])
        bulk_c = ctype.serialize_numpy_bulk(vectors_c)
        bulk_f = ctype.serialize_numpy_bulk(vectors_f)
        self.assertEqual(bulk_c, bulk_f)

    @staticmethod
    def _old_serialize_numpy_bulk(ctype, vectors):
        """Reference re-implementation of the pre-fix ``serialize_numpy_bulk()``
        body: a single ``raw = arr.tobytes()`` allocation for the whole
        batch, followed by per-row ``bytes`` slices cut out of it. Used only
        to prove that the memory-optimized implementation in cqltypes.py
        (which copies each row directly out of a C-contiguous array without
        that intermediate ``raw`` buffer) is byte-for-byte equivalent."""
        arr = np.asarray(vectors, dtype=ctype._get_numpy_dtype())
        row_bytes = ctype._get_numpy_dtype().itemsize * ctype.vector_size
        raw = arr.tobytes()
        return [raw[i * row_bytes:(i + 1) * row_bytes] for i in range(arr.shape[0])]

    def test_bulk_matches_old_full_buffer_implementation(self):
        """serialize_numpy_bulk() was changed to avoid materializing one
        large `raw = arr.tobytes()` buffer for the whole batch before
        slicing per-row copies out of it, to reduce peak memory for large
        batches. Confirm the new implementation still produces
        byte-for-byte identical output to the original one, across dtypes,
        batch sizes, and memory layouts (not just "doesn't crash")."""
        rng = np.random.RandomState(42)
        cases = [
            (self.FLOAT_CTYPE, np.float32, (1, 4)),
            (self.FLOAT_CTYPE, np.float32, (5, 4)),
            (self.FLOAT_CTYPE, np.float32, (200, 4)),
            (self.DOUBLE_CTYPE, np.float64, (7, 3)),
            (self.INT32_CTYPE, np.int32, (11, 4)),
        ]
        for ctype_str, dtype, shape in cases:
            ctype = self._get_ctype(ctype_str)
            if np.issubdtype(dtype, np.integer):
                vectors = rng.randint(-1000, 1000, size=shape).astype(dtype)
            else:
                vectors = rng.rand(*shape).astype(dtype)
            expected = self._old_serialize_numpy_bulk(ctype, vectors)
            actual = ctype.serialize_numpy_bulk(vectors)
            self.assertEqual(
                expected, actual,
                "mismatch between old and new serialize_numpy_bulk() for "
                "%s shape=%s" % (ctype_str, shape))

        # Fortran-ordered (non-contiguous) input is the case most likely to
        # reveal a divergence, since the fix explicitly forces C-contiguity
        # before slicing rows out of the buffer.
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        vectors_c = rng.rand(6, 4).astype(np.float32)
        vectors_f = np.asfortranarray(vectors_c)
        self.assertFalse(vectors_f.flags['C_CONTIGUOUS'])
        expected = self._old_serialize_numpy_bulk(ctype, vectors_f)
        actual = ctype.serialize_numpy_bulk(vectors_f)
        self.assertEqual(expected, actual)

    def test_bulk_large_batch(self):
        """Sanity check with a realistic (if modestly sized) embedding batch:
        128-dim rows, 256 rows. Kept deliberately small - this test only
        needs to confirm correctness across many rows, not exercise
        large-batch-specific behavior, so a smaller size avoids the extra
        CI runtime/memory of a 10K x 768 array while still meaningfully
        validating the round trip for the first and last rows of a
        multi-row batch."""
        ctype = parse_casstype_args(
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType, 128)"
        )
        vectors = np.random.rand(256, 128).astype(np.float32)
        bulk = ctype.serialize_numpy_bulk(vectors)
        self.assertEqual(len(bulk), 256)
        self.assertEqual(len(bulk[0]), 128 * 4)
        np.testing.assert_allclose(ctype.deserialize(bulk[0], 4), vectors[0], rtol=1e-5)
        np.testing.assert_allclose(
            ctype.deserialize(bulk[-1], 4), vectors[-1], rtol=1e-5
        )

    def test_bulk_wrong_dimension_raises(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        vectors = np.array([[1.0, 2.0, 3.0]], dtype=np.float32)
        with pytest.raises(ValueError, match="Expected array with 4 columns"):
            ctype.serialize_numpy_bulk(vectors)

    def test_bulk_1d_array_raises(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        arr = np.array([1.0, 2.0, 3.0, 4.0], dtype=np.float32)
        with pytest.raises(ValueError, match="Expected a 2-D NumPy array"):
            ctype.serialize_numpy_bulk(arr)

    def test_bulk_3d_array_raises(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        arr = np.ones((2, 4, 3), dtype=np.float32)
        with pytest.raises(ValueError, match="Expected a 2-D NumPy array"):
            ctype.serialize_numpy_bulk(arr)

    def test_bulk_unsupported_subtype_raises(self):
        ctype = self._get_ctype(
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.AsciiType, 4)"
        )
        with pytest.raises(TypeError, match=r"serialize_numpy_bulk\(\).*is not supported"):
            ctype.serialize_numpy_bulk(np.array([["a", "b", "c", "d"]], dtype=object))

    def test_bulk_non_array_raises(self):
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        with pytest.raises(TypeError, match="Expected a 2-D NumPy array"):
            ctype.serialize_numpy_bulk([[1.0, 2.0, 3.0, 4.0]])

    def test_bulk_rejects_masked_array(self):
        """numpy.ma.MaskedArray must be rejected by serialize_numpy_bulk():
        the internal numpy.asarray() would silently drop the mask and write
        the masked-out underlying values to the wire, while single-row
        serialize() correctly excludes masked values via the element path."""
        ctype = self._get_ctype(self.FLOAT_CTYPE)
        # The underlying data at the masked slot (2.0) is deliberately
        # distinct so a mask-dropping bulk path would be detectable.
        masked = np.ma.MaskedArray(
            [[1.0, 2.0, 3.0, 4.0]], mask=[[False, True, False, False]])
        with pytest.raises(TypeError, match="MaskedArray"):
            ctype.serialize_numpy_bulk(masked)
