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

"""Cluster.register_user_type() is per-cluster, so the UDT class cache must key on the mapping."""

import io
import struct
import unittest
from binascii import hexlify

from cassandra.cqltypes import (
    Int32Type,
    ListType,
    UserType,
    VectorType,
    _casstypes,
    _cqltypes,
    lookup_casstype,
    mkUnrecognizedType,
)
from cassandra.protocol import ResultMessage


# A keyspace/UDT name that cannot collide with anything the driver itself
# uses.  The leading underscores also keep the types created below out of
# the global _casstypes/_cqltypes registries.
_KEYSPACE = '_udt_mapping_test_ks'
_UDT_NAME = '_udt_mapping_test_type'
_FIELD_NAMES = ('field',)


class _MappedClassA(object):
    def __init__(self, **kwargs):
        self.kwargs = kwargs


class _MappedClassB(object):
    def __init__(self, **kwargs):
        self.kwargs = kwargs


def _write_string(s):
    encoded = s.encode('utf-8')
    return struct.pack('>H', len(encoded)) + encoded


def _udt_option(keyspace, udt_name, field_names=_FIELD_NAMES):
    """Encode a USER type option (option id 48) as it arrives on the wire."""
    out = struct.pack('>H', 48)
    out += _write_string(keyspace)
    out += _write_string(udt_name)
    out += struct.pack('>H', len(field_names))
    for field_name in field_names:
        out += _write_string(field_name)
        out += struct.pack('>H', 9)  # Int32Type
    return out


def _udt_value(value):
    """Encode a UDT value (a tuple of one int field) the way it arrives."""
    return struct.pack('>i', 4) + struct.pack('>i', value)  # length, int


def _read_udt_type(user_type_map):
    """Read a UDT type the way ResultMessage.read_type() does."""
    return ResultMessage.read_type(
        io.BytesIO(_udt_option(_KEYSPACE, _UDT_NAME)), user_type_map)


class UdtMappedClassTest(unittest.TestCase):

    def setUp(self):
        UserType.evict_udt_class(_KEYSPACE, _UDT_NAME)

    def tearDown(self):
        UserType.evict_udt_class(_KEYSPACE, _UDT_NAME)

    # -- the mapping is part of the class identity -------------------------

    def test_different_mappings_give_different_classes(self):
        cls_a = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES,
                                        (Int32Type,), _MappedClassA)
        cls_b = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES,
                                        (Int32Type,), _MappedClassB)
        cls_none = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES,
                                           (Int32Type,))

        self.assertIsNot(cls_a, cls_b)
        self.assertIsNot(cls_a, cls_none)
        self.assertIsNot(cls_b, cls_none)

        self.assertIs(cls_a.mapped_class, _MappedClassA)
        self.assertIs(cls_b.mapped_class, _MappedClassB)
        self.assertIsNone(cls_none.mapped_class)

    def test_same_mapping_reuses_the_cached_class(self):
        cls_a = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES,
                                        (Int32Type,), _MappedClassA)
        cls_a2 = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES,
                                         (Int32Type,), _MappedClassA)
        self.assertIs(cls_a, cls_a2)

    def test_evict_udt_class_removes_every_mapping(self):
        mappings = (_MappedClassA, _MappedClassB, None)
        originals = [UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES,
                                             (Int32Type,), m) for m in mappings]

        UserType.evict_udt_class(_KEYSPACE, _UDT_NAME)

        for mapped_class, original in zip(mappings, originals):
            self.assertIsNot(
                original,
                UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES,
                                        (Int32Type,), mapped_class))

    # -- through the protocol path -----------------------------------------

    def test_unregistered_cluster_does_not_clobber_a_registered_mapping(self):
        """A cluster without a registration must not clear another one's."""
        registered = {'_udt_mapping_test_ks': {'_udt_mapping_test_type': _MappedClassA}}

        cls_registered = _read_udt_type(registered)
        self.assertIs(cls_registered.mapped_class, _MappedClassA)

        # a second cluster, in the same process, that never registered the UDT
        cls_unregistered = _read_udt_type({})

        self.assertIsNot(cls_registered, cls_unregistered)
        self.assertIsNone(cls_unregistered.mapped_class)
        # ... and the first cluster keeps its own mapping
        self.assertIs(cls_registered.mapped_class, _MappedClassA)

    def test_clusters_with_different_mappings_are_independent(self):
        map_a = {'_udt_mapping_test_ks': {'_udt_mapping_test_type': _MappedClassA}}
        map_b = {'_udt_mapping_test_ks': {'_udt_mapping_test_type': _MappedClassB}}

        cls_a = _read_udt_type(map_a)
        cls_b = _read_udt_type(map_b)

        self.assertIsNot(cls_a, cls_b)
        self.assertIs(cls_a.mapped_class, _MappedClassA)
        self.assertIs(cls_b.mapped_class, _MappedClassB)

    def test_deserialization_uses_the_registered_class(self):
        cls_a = _read_udt_type(
            {'_udt_mapping_test_ks': {'_udt_mapping_test_type': _MappedClassA}})
        cls_b = _read_udt_type({})

        value_a = cls_a.deserialize_safe(_udt_value(5), 5)
        value_b = cls_b.deserialize_safe(_udt_value(5), 5)

        self.assertIsInstance(value_a, _MappedClassA)
        self.assertEqual(value_a.kwargs, {'field': 5})
        # the unregistered cluster gets the plain namedtuple
        self.assertNotIsInstance(value_b, _MappedClassA)
        self.assertEqual(tuple(value_b), (5,))

    # -- through the cass-type-string path ---------------------------------

    def test_apply_parameters_resolves_the_mapping(self):
        """UserType.apply_parameters() must resolve the mapping too.

        This is the path used when a UDT is described by a Cassandra type
        string rather than by a USER type option.
        """
        keyspace_type = mkUnrecognizedType(_KEYSPACE)
        udt_name_type = mkUnrecognizedType(hexlify(_UDT_NAME.encode()).decode())
        subtypes = [keyspace_type, udt_name_type, Int32Type]
        names = [None, None, hexlify(_FIELD_NAMES[0].encode()).decode()]

        user_type_map = {'_udt_mapping_test_ks': {'_udt_mapping_test_type': _MappedClassA}}

        cls = UserType.apply_parameters(subtypes, names, user_type_map)
        self.assertIs(cls.mapped_class, _MappedClassA)

        # and the same UDT without a mapping is a different class
        cls_unmapped = UserType.apply_parameters(subtypes, names, None)
        self.assertIsNot(cls, cls_unmapped)
        self.assertIsNone(cls_unmapped.mapped_class)

    def test_lookup_casstype_resolves_the_mapping(self):
        """lookup_casstype() must pass the user_type_map down."""
        hex_name = hexlify(_UDT_NAME.encode()).decode()
        hex_field = hexlify(_FIELD_NAMES[0].encode()).decode()
        type_string = ('org.apache.cassandra.db.marshal.UserType({ks},{name},'
                       '{field}:org.apache.cassandra.db.marshal.Int32Type)'
                       .format(ks=_KEYSPACE, name=hex_name, field=hex_field))

        user_type_map = {'_udt_mapping_test_ks': {'_udt_mapping_test_type': _MappedClassA}}

        cls = lookup_casstype(type_string, user_type_map)
        self.assertIs(cls.mapped_class, _MappedClassA)

        cls_unmapped = lookup_casstype(type_string)
        self.assertIsNone(cls_unmapped.mapped_class)
        self.assertIsNot(cls, cls_unmapped)


    def test_nested_mappings_reuse_outer_and_collection_classes(self):
        """An unmapped outer UDT must not churn when its inner mapping alternates."""
        outer_name = _UDT_NAME + '_outer'
        self.addCleanup(UserType.evict_udt_class, _KEYSPACE, outer_name)

        def read_list_of_outer(mapped):
            inner = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES,
                                            (Int32Type,), mapped)
            outer = UserType.make_udt_class(_KEYSPACE, outer_name, ('child',), (inner,))
            return ListType.apply_parameters((outer,), None)

        list_a, list_b = read_list_of_outer(_MappedClassA), read_list_of_outer(_MappedClassB)
        cache_size = len(ListType._apply_parameters_cache)
        for _ in range(10):
            self.assertIs(read_list_of_outer(_MappedClassA), list_a)
            self.assertIs(read_list_of_outer(_MappedClassB), list_b)
        self.assertEqual(len(ListType._apply_parameters_cache), cache_size)

    def test_udt_with_a_vector_field_is_reused(self):
        """Re-reading unchanged metadata must not grow the UDT and collection caches."""
        marshal = 'org.apache.cassandra.db.marshal.'
        vector = marshal + 'VectorType(%sVectorType(%sInt32Type, 3), 2)' % (marshal, marshal)
        type_string = '%sListType(%sUserType(%s,%s,%s:%s))' % (
            marshal, marshal, _KEYSPACE, hexlify(_UDT_NAME.encode()).decode(),
            hexlify(_FIELD_NAMES[0].encode()).decode(), vector)
        custom_option = struct.pack('>H', 0) + _write_string(type_string)
        user_option = (struct.pack('>HH', 32, 48) + _write_string(_KEYSPACE) + _write_string(_UDT_NAME)
                       + struct.pack('>H', 1) + _write_string(_FIELD_NAMES[0])
                       + struct.pack('>H', 0) + _write_string(vector))

        def read(option, mapped):
            return ResultMessage.read_type(io.BytesIO(option), {_KEYSPACE: {_UDT_NAME: mapped}})

        # The type string and the USER option share the UDT class; each has its own list class.
        first = {(option, mapped): read(option, mapped)
                 for option in (custom_option, user_option) for mapped in (_MappedClassA, _MappedClassB)}
        for mapped in (_MappedClassA, _MappedClassB):
            udt = first[custom_option, mapped].subtypes[0]
            self.assertIs(udt.mapped_class, mapped)
            self.assertIs(first[user_option, mapped].subtypes[0], udt)

        sizes = len(UserType._cache), len(ListType._apply_parameters_cache)
        for _ in range(5):
            for (option, mapped), cls in first.items():
                self.assertIs(read(option, mapped), cls)
        self.assertEqual((len(UserType._cache), len(ListType._apply_parameters_cache)), sizes)

    def test_vectors_of_differently_mapped_udts_are_different(self):
        def vector_of(mapped):
            udt = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES, (Int32Type,), mapped)
            return VectorType.apply_parameters([udt, 2], None)

        vector_a, vector_b = vector_of(_MappedClassA), vector_of(_MappedClassB)
        self.assertIs(vector_a.subtype.mapped_class, _MappedClassA)
        self.assertIs(vector_b.subtype.mapped_class, _MappedClassB)
        self.assertIs(vector_of(_MappedClassA), vector_a)

    def test_clusters_with_different_field_lists_do_not_evict_each_other(self):
        """Two clusters may hold different versions of a UDT; alternating reads must not churn."""
        def read(field_names):
            udt = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, field_names, (Int32Type,) * len(field_names))
            return ListType.apply_parameters((udt,))

        old, new = read(_FIELD_NAMES), read(_FIELD_NAMES + ('added',))
        for _ in range(3):
            self.assertIs(read(_FIELD_NAMES), old)
            self.assertIs(read(_FIELD_NAMES + ('added',)), new)

    def test_evict_udt_class_also_evicts_udts_nesting_it(self):
        outer_name = _UDT_NAME + '_outer'
        self.addCleanup(UserType.evict_udt_class, _KEYSPACE, outer_name)
        inner = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES, (Int32Type,))
        UserType.make_udt_class(_KEYSPACE, outer_name, ('child',), (inner,))
        UserType.evict_udt_class(_KEYSPACE, _UDT_NAME)
        self.assertFalse([k for k in UserType._cache if k[0] == _KEYSPACE])

    def test_evict_udt_class_also_evicts_udts_nesting_it_in_a_collection(self):
        outer_name = _UDT_NAME + '_outer_list'
        self.addCleanup(UserType.evict_udt_class, _KEYSPACE, outer_name)
        inner = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES, (Int32Type,))
        UserType.make_udt_class(_KEYSPACE, outer_name, ('children',),
                                (ListType.apply_parameters((inner,)),))
        UserType.evict_udt_class(_KEYSPACE, _UDT_NAME)
        self.assertFalse([k for k in UserType._cache if k[0] == _KEYSPACE])

    def test_evict_udt_class_also_evicts_collections_and_vectors_of_it(self):
        inner = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES, (Int32Type,))
        kept = VectorType.apply_parameters([Int32Type, 2], None)
        sizes = len(ListType._apply_parameters_cache), len(VectorType._vector_cache)
        ListType.apply_parameters((VectorType.apply_parameters([inner, 2], None),))
        UserType.evict_udt_class(_KEYSPACE, _UDT_NAME)
        self.assertEqual((len(ListType._apply_parameters_cache), len(VectorType._vector_cache)), sizes)
        self.assertIs(VectorType.apply_parameters([Int32Type, 2], None), kept)

    def test_unknown_server_type_does_not_grow_the_caches(self):
        for name in ('org.apache.cassandra.db.marshal.UdtMappingUnknownType', '_UdtMappingUnknownType'):
            self.addCleanup(_casstypes.pop, name, None)
            self.addCleanup(_cqltypes.pop, "'%s'" % name, None)

            def read():
                field = lookup_casstype(name)
                udt = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES[:1], (field,))
                return field, udt, ListType.apply_parameters((field,))

            with self.subTest(name=name):
                first, second = read(), read()
                self.assertEqual(first[0].typename, "'%s'" % name)
                for a, b in zip(first, second):
                    self.assertIs(a, b)

    def test_evict_finds_a_udt_built_on_an_already_evicted_class(self):
        """A reader still holding the evicted inner class may cache an outer UDT built on it."""
        outer_name = _UDT_NAME + '_outer_late'
        self.addCleanup(UserType.evict_udt_class, _KEYSPACE, outer_name)
        inner = UserType.make_udt_class(_KEYSPACE, _UDT_NAME, _FIELD_NAMES, (Int32Type,))
        UserType.evict_udt_class(_KEYSPACE, _UDT_NAME)
        UserType.make_udt_class(_KEYSPACE, outer_name, ('child',), (inner,))
        UserType.evict_udt_class(_KEYSPACE, _UDT_NAME)
        self.assertFalse([k for k in UserType._cache if k[0] == _KEYSPACE])

    def test_keyspace_named_like_the_udt(self):
        """Creating a UDT class registers its name, which then also matches the keyspace token."""
        name = 'udtmappingsamename'  # no leading underscore, so it is registered
        self.addCleanup(_cqltypes.pop, name, None)
        self.addCleanup(_casstypes.pop, name, None)
        self.addCleanup(UserType.evict_udt_class, name, name)
        type_string = 'org.apache.cassandra.db.marshal.UserType(%s,%s,%s:org.apache.cassandra.db.marshal.Int32Type)' % (
            name, hexlify(name.encode()).decode(), hexlify(_FIELD_NAMES[0].encode()).decode())
        user_type_map = {name: {name: _MappedClassA}}
        first = lookup_casstype(type_string, user_type_map)
        self.assertEqual((first.keyspace, first.mapped_class), (name, _MappedClassA))
        self.assertIs(lookup_casstype(type_string, user_type_map), first)


if __name__ == '__main__':
    unittest.main()
