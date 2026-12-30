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
import warnings

from binascii import unhexlify
import logging
from unittest.mock import Mock, patch
import os
from threading import Thread
import uuid

import cassandra
from cassandra.connection import DefaultEndPoint, UnixSocketEndPoint
from cassandra.cqltypes import cqltype_to_python, python_to_cqltype, strip_frozen
from cassandra.marshal import uint16_unpack, uint16_pack
from cassandra.metadata import (Murmur3Token, MD5Token,
                                BytesToken, ReplicationStrategy,
                                NetworkTopologyStrategy,
                                LocalStrategy, protect_name,
                                protect_names, protect_value, is_valid_name,
                                UserType, KeyspaceMetadata, get_schema_parser,
                                _UnknownStrategy, ColumnMetadata, TableMetadata,
                                IndexMetadata, Function, Aggregate,
                                Metadata, TokenMap, ReplicationFactor,
                                SchemaParserV22, SchemaParserV3,
                                SchemaParserV4, TableMetadataV3,
                                RegisteredTableExtension, _RegisteredExtensionType,
                                _ConsistencyMode, _consistency_mode_from_string)
from cassandra.policies import SimpleConvictionPolicy
from cassandra.pool import Host
from cassandra.tablets import Tablet
from tests.util import assertCountEqual
import pytest


log = logging.getLogger(__name__)


class ReplicationFactorTest(unittest.TestCase):

    def test_replication_factor_parsing(self):
        rf = ReplicationFactor.create('3')
        assert rf.all_replicas == 3
        assert rf.full_replicas == 3
        assert rf.transient_replicas == None
        assert str(rf) == '3'

        rf = ReplicationFactor.create('3/1')
        assert rf.all_replicas == 3
        assert rf.full_replicas == 2
        assert rf.transient_replicas == 1
        assert str(rf) == '3/1'

        with pytest.raises(ValueError):
            ReplicationFactor.create('3/')
        with pytest.raises(ValueError):
            ReplicationFactor.create('a/1')
        with pytest.raises(ValueError):
            ReplicationFactor.create('a')
        with pytest.raises(ValueError):
            ReplicationFactor.create('3/a')

    def test_replication_factor_equality(self):
        assert ReplicationFactor.create('3/1') == ReplicationFactor.create('3/1')
        assert ReplicationFactor.create('3') == ReplicationFactor.create('3')
        assert ReplicationFactor.create('3') != ReplicationFactor.create('3/1')
        assert ReplicationFactor.create('3') != ReplicationFactor.create('3/1')



class StrategiesTest(unittest.TestCase):

    def test_replication_strategy(self):
        """
        Basic code coverage testing that ensures different ReplicationStrategies
        can be initiated using parameters correctly.
        """

        rs = ReplicationStrategy()

        assert rs.create('OldNetworkTopologyStrategy', None) == _UnknownStrategy('OldNetworkTopologyStrategy', None)
        fake_options_map = {'options': 'map'}
        uks = rs.create('OldNetworkTopologyStrategy', fake_options_map)
        assert uks == _UnknownStrategy('OldNetworkTopologyStrategy', fake_options_map)
        assert uks.make_token_replica_map({}, []) == {}

        fake_options_map = {'dc1': '3'}
        assert isinstance(rs.create('NetworkTopologyStrategy', fake_options_map), NetworkTopologyStrategy)
        assert rs.create('NetworkTopologyStrategy', fake_options_map).dc_replication_factors == NetworkTopologyStrategy(fake_options_map).dc_replication_factors

        fake_options_map = {'options': 'map'}
        assert rs.create('NetworkTopologyStrategy', fake_options_map) is None

        fake_options_map = {'options': 'map'}
        assert isinstance(rs.create('LocalStrategy', fake_options_map), LocalStrategy)

        fake_options_map = {'dc1': 3}
        assert isinstance(rs.create('NetworkTopologyStrategy', fake_options_map), NetworkTopologyStrategy)
        assert rs.create('NetworkTopologyStrategy', fake_options_map).dc_replication_factors == NetworkTopologyStrategy(fake_options_map).dc_replication_factors

        assert rs.create('xxxxxxxx', fake_options_map) == _UnknownStrategy('xxxxxxxx', fake_options_map)

        with pytest.raises(NotImplementedError):
            rs.make_token_replica_map(None, None)
        with pytest.raises(NotImplementedError):
            rs.export_for_schema()

    def test_simple_replication_type_parsing(self):
        """ Test equality between passing numeric and string replication factor for NTS """
        rs = ReplicationStrategy()

        nts_int = rs.create('NetworkTopologyStrategy', {'dc1': 3})
        nts_str = rs.create('NetworkTopologyStrategy', {'dc1': '3'})

        assert nts_int.export_for_schema() == nts_str.export_for_schema()
        assert nts_int == nts_str

        # make token replica map
        ring = [MD5Token(0), MD5Token(1), MD5Token(2)]
        hosts = [Host('dc1.{}'.format(host), SimpleConvictionPolicy, datacenter='dc1', rack='rack1', host_id=uuid.uuid4()) for host in range(3)]
        token_to_host = dict(zip(ring, hosts))
        assert nts_int.make_token_replica_map(token_to_host, ring) == nts_str.make_token_replica_map(token_to_host, ring)

    def test_transient_replication_parsing(self):
        """ Test that we can PARSE a transient replication factor for NetworkTopologyStrategy """
        rs = ReplicationStrategy()

        nts_transient = rs.create('NetworkTopologyStrategy', {'dc1': '3/1'})
        assert nts_transient.dc_replication_factors_info['dc1'] == ReplicationFactor(3, 1)
        assert nts_transient.dc_replication_factors['dc1'] == 2
        assert "'dc1': '3/1'" in nts_transient.export_for_schema()

        nts_str = rs.create('NetworkTopologyStrategy', {'dc1': '2'})
        assert nts_transient != nts_str

        # make token replica map
        ring = [MD5Token(0), MD5Token(1), MD5Token(2)]
        hosts = [Host('dc1.{}'.format(host), SimpleConvictionPolicy, datacenter='dc1', rack='rack1', host_id=uuid.uuid4()) for host in range(3)]
        token_to_host = dict(zip(ring, hosts))
        assert nts_transient.make_token_replica_map(token_to_host, ring) == nts_str.make_token_replica_map(token_to_host, ring)

    def test_nts_replication_parsing(self):
        """ Test equality between passing numeric and string replication factor for NTS """
        rs = ReplicationStrategy()

        nts_int = rs.create('NetworkTopologyStrategy', {'dc1': 3, 'dc2': 5})
        nts_str = rs.create('NetworkTopologyStrategy', {'dc1': '3', 'dc2': '5'})

        assert nts_int.dc_replication_factors['dc1'] == 3
        assert nts_str.dc_replication_factors['dc1'] == 3
        assert nts_int.dc_replication_factors_info['dc1'] == ReplicationFactor(3)
        assert nts_str.dc_replication_factors_info['dc1'] == ReplicationFactor(3)

        assert nts_int.export_for_schema() == nts_str.export_for_schema()
        assert nts_int == nts_str

        # make token replica map
        ring = [MD5Token(0), MD5Token(1), MD5Token(2)]
        hosts = [Host('dc1.{}'.format(host), SimpleConvictionPolicy, host_id=uuid.uuid4()) for host in range(3)]
        token_to_host = dict(zip(ring, hosts))
        assert nts_int.make_token_replica_map(token_to_host, ring) == nts_str.make_token_replica_map(token_to_host, ring)

    def test_nts_transient_parsing(self):
        """ Test that we can PARSE a transient replication factor for NTS """
        rs = ReplicationStrategy()

        nts_transient = rs.create('NetworkTopologyStrategy', {'dc1': '3/1', 'dc2': '5/1'})
        assert nts_transient.dc_replication_factors_info['dc1'] == ReplicationFactor(3, 1)
        assert nts_transient.dc_replication_factors_info['dc2'] == ReplicationFactor(5, 1)
        assert nts_transient.dc_replication_factors['dc1'] == 2
        assert nts_transient.dc_replication_factors['dc2'] == 4
        assert "'dc1': '3/1', 'dc2': '5/1'" in nts_transient.export_for_schema()

        nts_str = rs.create('NetworkTopologyStrategy', {'dc1': '3', 'dc2': '5'})
        assert nts_transient != nts_str

        # make token replica map
        ring = [MD5Token(0), MD5Token(1), MD5Token(2)]
        hosts = [Host('dc1.{}'.format(host), SimpleConvictionPolicy, host_id=uuid.uuid4()) for host in range(3)]
        token_to_host = dict(zip(ring, hosts))
        assert nts_transient.make_token_replica_map(token_to_host, ring) == nts_str.make_token_replica_map(token_to_host, ring)

    def test_nts_make_token_replica_map(self):
        token_to_host_owner = {}

        dc1_1 = Host('dc1.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc1_2 = Host('dc1.2', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc1_3 = Host('dc1.3', SimpleConvictionPolicy, host_id=uuid.uuid4())
        for host in (dc1_1, dc1_2, dc1_3):
            host.set_location_info('dc1', 'rack1')
        token_to_host_owner[MD5Token(0)] = dc1_1
        token_to_host_owner[MD5Token(100)] = dc1_2
        token_to_host_owner[MD5Token(200)] = dc1_3

        dc2_1 = Host('dc2.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc2_2 = Host('dc2.2', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc2_1.set_location_info('dc2', 'rack1')
        dc2_2.set_location_info('dc2', 'rack1')
        token_to_host_owner[MD5Token(1)] = dc2_1
        token_to_host_owner[MD5Token(101)] = dc2_2

        dc3_1 = Host('dc3.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc3_1.set_location_info('dc3', 'rack3')
        token_to_host_owner[MD5Token(2)] = dc3_1

        ring = [MD5Token(0),
                MD5Token(1),
                MD5Token(2),
                MD5Token(100),
                MD5Token(101),
                MD5Token(200)]

        nts = NetworkTopologyStrategy({'dc1': 2, 'dc2': 2, 'dc3': 1})
        replica_map = nts.make_token_replica_map(token_to_host_owner, ring)

        assertCountEqual(replica_map[MD5Token(0)], (dc1_1, dc1_2, dc2_1, dc2_2, dc3_1))

    def test_nts_token_performance(self):
        """
        When rf exceeds the number of nodes available, the replica map must
        only contain the nodes that exist (one replica set per token), not
        iterate to build replicas for nodes that don't exist.

        @since 3.7
        @jira_ticket PYTHON-379
        @expected_result 1500 rf with 3 nodes produces the same replica map as 3 rf

        @test_category metadata
        """

        token_to_host_owner = {}
        ring = []
        dc1hostnum = 3
        current_token = 0
        vnodes_per_host = 500
        for i in range(dc1hostnum):

            host = Host('dc1.{0}'.format(i), SimpleConvictionPolicy, host_id=uuid.uuid4())
            host.set_location_info('dc1', "rack1")
            for vnode_num in range(vnodes_per_host):
                md5_token = MD5Token(current_token+vnode_num)
                token_to_host_owner[md5_token] = host
                ring.append(md5_token)
            current_token += 1000

        expected_replicas = set(token_to_host_owner.values())

        replica_map_rf3 = NetworkTopologyStrategy({'dc1': 3}).make_token_replica_map(
            token_to_host_owner, ring)
        replica_map_rf1500 = NetworkTopologyStrategy({'dc1': 1500}).make_token_replica_map(
            token_to_host_owner, ring)

        for replica_map in (replica_map_rf3, replica_map_rf1500):
            assert set(replica_map) == set(ring)
            assert all(
                len(replicas) == dc1hostnum
                and set(replicas) == expected_replicas
                for replicas in replica_map.values()
            )
        assert replica_map_rf1500 == replica_map_rf3

    def test_nts_make_token_replica_map_multi_rack(self):
        token_to_host_owner = {}

        # (A) not enough distinct racks, first skipped is used
        dc1_1 = Host('dc1.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc1_2 = Host('dc1.2', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc1_3 = Host('dc1.3', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc1_4 = Host('dc1.4', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc1_1.set_location_info('dc1', 'rack1')
        dc1_2.set_location_info('dc1', 'rack1')
        dc1_3.set_location_info('dc1', 'rack2')
        dc1_4.set_location_info('dc1', 'rack2')
        token_to_host_owner[MD5Token(0)] = dc1_1
        token_to_host_owner[MD5Token(100)] = dc1_2
        token_to_host_owner[MD5Token(200)] = dc1_3
        token_to_host_owner[MD5Token(300)] = dc1_4

        # (B) distinct racks, but not contiguous
        dc2_1 = Host('dc2.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc2_2 = Host('dc2.2', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc2_3 = Host('dc2.3', SimpleConvictionPolicy, host_id=uuid.uuid4())
        dc2_1.set_location_info('dc2', 'rack1')
        dc2_2.set_location_info('dc2', 'rack1')
        dc2_3.set_location_info('dc2', 'rack2')
        token_to_host_owner[MD5Token(1)] = dc2_1
        token_to_host_owner[MD5Token(101)] = dc2_2
        token_to_host_owner[MD5Token(201)] = dc2_3

        ring = [MD5Token(0),
                MD5Token(1),
                MD5Token(100),
                MD5Token(101),
                MD5Token(200),
                MD5Token(201),
                MD5Token(300)]

        nts = NetworkTopologyStrategy({'dc1': 3, 'dc2': 2})
        replica_map = nts.make_token_replica_map(token_to_host_owner, ring)

        token_replicas = replica_map[MD5Token(0)]
        assertCountEqual(token_replicas, (dc1_1, dc1_2, dc1_3, dc2_1, dc2_3))

    def test_nts_make_token_replica_map_empty_dc(self):
        host = Host('1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        host.set_location_info('dc1', 'rack1')
        token_to_host_owner = {MD5Token(0): host}
        ring = [MD5Token(0)]
        nts = NetworkTopologyStrategy({'dc1': 1, 'dc2': 0})

        replica_map = nts.make_token_replica_map(token_to_host_owner, ring)
        assert set(replica_map[MD5Token(0)]) == set([host])

    def test_nts_export_for_schema(self):
        strategy = NetworkTopologyStrategy({'dc1': '1', 'dc2': '2'})
        assert "{'class': 'NetworkTopologyStrategy', 'dc1': '1', 'dc2': '2'}" == strategy.export_for_schema()

    def test_simple_strategy_make_token_replica_map(self):
        host1 = Host('1', SimpleConvictionPolicy, datacenter='dc1', rack='rack1', host_id=uuid.uuid4())
        host2 = Host('2', SimpleConvictionPolicy, datacenter='dc1', rack='rack1', host_id=uuid.uuid4())
        host3 = Host('3', SimpleConvictionPolicy, datacenter='dc1', rack='rack1', host_id=uuid.uuid4())
        token_to_host_owner = {
            MD5Token(0): host1,
            MD5Token(100): host2,
            MD5Token(200): host3
        }
        ring = [MD5Token(0), MD5Token(100), MD5Token(200)]

        rf1_replicas = NetworkTopologyStrategy({'dc1': '1'}).make_token_replica_map(token_to_host_owner, ring)
        assertCountEqual(rf1_replicas[MD5Token(0)], [host1])
        assertCountEqual(rf1_replicas[MD5Token(100)], [host2])
        assertCountEqual(rf1_replicas[MD5Token(200)], [host3])

        rf2_replicas = NetworkTopologyStrategy({'dc1': '2'}).make_token_replica_map(token_to_host_owner, ring)
        assertCountEqual(rf2_replicas[MD5Token(0)], [host1, host2])
        assertCountEqual(rf2_replicas[MD5Token(100)], [host2, host3])
        assertCountEqual(rf2_replicas[MD5Token(200)], [host3, host1])

        rf3_replicas = NetworkTopologyStrategy({'dc1': '3'}).make_token_replica_map(token_to_host_owner, ring)
        assertCountEqual(rf3_replicas[MD5Token(0)], [host1, host2, host3])
        assertCountEqual(rf3_replicas[MD5Token(100)], [host2, host3, host1])
        assertCountEqual(rf3_replicas[MD5Token(200)], [host3, host1, host2])

    def test_ss_equals(self):
        assert NetworkTopologyStrategy({'dc1': '1'}) != NetworkTopologyStrategy({'dc1': 2})


class NameEscapingTest(unittest.TestCase):

    def test_protect_name(self):
        """
        Test cassandra.metadata.protect_name output
        """
        assert protect_name('tests') == 'tests'
        assert protect_name('test\'s') == '"test\'s"'
        assert protect_name('test\'s') == "\"test's\""
        assert protect_name('tests ?!@#$%^&*()') == '"tests ?!@#$%^&*()"'
        assert protect_name('1') == '"1"'
        assert protect_name('1test') == '"1test"'

    def test_protect_names(self):
        """
        Test cassandra.metadata.protect_names output
        """
        assert protect_names(['tests']) == ['tests']
        assert protect_names(
            [
                'tests',
                'test\'s',
                'tests ?!@#$%^&*()',
                '1'
            ]) == [
            'tests',
            "\"test's\"",
            '"tests ?!@#$%^&*()"',
            '"1"'
        ]

    def test_protect_value(self):
        """
        Test cassandra.metadata.protect_value output
        """
        assert protect_value(True) == "true"
        assert protect_value(False) == "false"
        assert protect_value(3.14) == '3.14'
        assert protect_value(3) == '3'
        assert protect_value('test') == "'test'"
        assert protect_value('test\'s') == "'test''s'"
        assert protect_value(None) == 'NULL'

    def test_is_valid_name(self):
        """
        Test cassandra.metadata.is_valid_name output
        """
        assert is_valid_name(None) == False
        assert is_valid_name('test') == True
        assert is_valid_name('Test') == False
        assert is_valid_name('t_____1') == True
        assert is_valid_name('test1') == True
        assert is_valid_name('1test1') == False

        invalid_keywords = cassandra.metadata.cql_keywords - cassandra.metadata.cql_keywords_unreserved
        for keyword in invalid_keywords:
            assert is_valid_name(keyword) == False


class GetReplicasTest(unittest.TestCase):
    def _get_replicas(self, token_klass):
        tokens = [token_klass(i) for i in range(0, (2 ** 127 - 1), 2 ** 125)]
        hosts = [Host("ip%d" % i, SimpleConvictionPolicy, datacenter="dc1", rack="rack1", host_id=uuid.uuid4()) for i in range(len(tokens))]
        token_to_primary_replica = dict(zip(tokens, hosts))
        keyspace = KeyspaceMetadata("ks", True, "NetworkTopologyStrategy", {"dc1": "1"})
        metadata = Mock(spec=Metadata, keyspaces={'ks': keyspace})
        token_map = TokenMap(token_klass, token_to_primary_replica, tokens, metadata)

        # tokens match node tokens exactly
        for token, expected_host in zip(tokens, hosts):
            replicas = token_map.get_replicas("ks", token)
            assert set(replicas) == {expected_host}

        # shift the tokens back by one
        for token, expected_host in zip(tokens, hosts):
            replicas = token_map.get_replicas("ks", token_klass(token.value - 1))
            assert set(replicas) == {expected_host}

        # shift the tokens forward by one
        for i, token in enumerate(tokens):
            replicas = token_map.get_replicas("ks", token_klass(token.value + 1))
            expected_host = hosts[(i + 1) % len(hosts)]
            assert set(replicas) == {expected_host}

    def test_murmur3_tokens(self):
        self._get_replicas(Murmur3Token)

    def test_md5_tokens(self):
        self._get_replicas(MD5Token)

    def test_bytes_tokens(self):
        self._get_replicas(BytesToken)


class DropTableMetadataTest(unittest.TestCase):
    """Metadata._drop_table should invalidate tablets for the dropped table."""

    def setUp(self):
        """Set up metadata containing a table with a tablet record."""
        self.metadata = Metadata()
        keyspace = KeyspaceMetadata("ks", True, "NetworkTopologyStrategy", {"dc1": "1"})
        keyspace.tables["tb"] = TableMetadata("ks", "tb")
        self.metadata.keyspaces["ks"] = keyspace
        self.metadata._tablets.add_tablet("ks", "tb", Tablet(0, 100, [("host1", 0)]))

    def test_drop_table_invalidates_tablets(self):
        """Dropping a known table removes its tablet and table metadata."""
        self.metadata._drop_table("ks", "tb")

        assert self.metadata._tablets.table_has_tablets("ks", "tb") is False
        assert "tb" not in self.metadata.keyspaces["ks"].tables

    def test_drop_table_invalidates_tablets_for_unknown_keyspace(self):
        """Dropping a table in an unknown keyspace still removes its tablet metadata."""
        self.metadata._tablets.add_tablet("unknown", "tb", Tablet(0, 100, [("host1", 0)]))
        self.metadata._drop_table("unknown", "tb")

        assert self.metadata._tablets.table_has_tablets("unknown", "tb") is False


class AddTableMetadataTest(unittest.TestCase):
    """KeyspaceMetadata._add_table_metadata keeps tables, indexes and views consistent."""

    def setUp(self):
        self.ks = KeyspaceMetadata("ks", True, "NetworkTopologyStrategy", {"dc1": "1"})

    @staticmethod
    def _table(name, *index_names):
        t = TableMetadata("ks", name)
        for i in index_names:
            t.indexes[i] = IndexMetadata("ks", name, i, "COMPOSITES", {})
        return t

    def test_first_add(self):
        t = self._table("t", "i1", "i2")
        self.ks._add_table_metadata(t)
        assert self.ks.tables == {"t": t}
        assert self.ks.indexes == t.indexes
        assert t.views == {}

    def test_first_add_without_indexes(self):
        t = self._table("t")
        self.ks._add_table_metadata(t)
        assert self.ks.tables == {"t": t}
        assert self.ks.indexes == {}

    def test_replace_with_changed_indexes(self):
        self.ks._add_table_metadata(self._table("t", "i1"))
        new = self._table("t", "i1", "i2")
        self.ks._add_table_metadata(new)
        assert self.ks.tables["t"] is new
        assert self.ks.indexes == new.indexes
        assert self.ks.indexes["i1"] is new.indexes["i1"]

    def test_replace_with_removed_indexes(self):
        other = self._table("other", "o1")
        self.ks._add_table_metadata(other)
        self.ks._add_table_metadata(self._table("t", "i1", "i2"))
        new = self._table("t", "i2")
        self.ks._add_table_metadata(new)
        assert set(self.ks.indexes) == {"o1", "i2"}
        assert self.ks.indexes["i2"] is new.indexes["i2"]
        assert self.ks.indexes["o1"] is other.indexes["o1"]

    def test_replace_dropping_all_indexes(self):
        self.ks._add_table_metadata(self._table("t", "i1"))
        self.ks._add_table_metadata(self._table("t"))
        assert self.ks.indexes == {}

    def test_replace_carries_views_over(self):
        old = self._table("t")
        self.ks._add_table_metadata(old)
        view = Mock(base_table_name="t")
        view.name = "v"
        self.ks._add_view_metadata(view)
        new = self._table("t")
        self.ks._add_table_metadata(new)
        assert new.views == {"v": view}
        assert self.ks.views == {"v": view}

    def test_write_reaches_maps_swapped_in_by_keyspace_refresh(self):
        # If the maps are reassigned mid-call, the table and index writes must
        # land in the current maps, not stale ones.
        ks = self.ks
        live_tables, live_indexes = {}, {}

        class SwappingTables(dict):
            def get(self, *args):
                ks.tables, ks.indexes = live_tables, live_indexes
                return dict.get(self, *args)

        ks.tables = SwappingTables()
        t = self._table("t", "i1")
        ks._add_table_metadata(t)
        assert live_tables == {"t": t}
        assert live_indexes == t.indexes

    def test_stale_index_removal_reaches_swapped_maps(self):
        ks = self.ks
        old = self._table("t", "i1", "i2")
        ks._add_table_metadata(old)
        live_tables, live_indexes = {"t": old}, dict(ks.indexes)

        class SwappingTables(dict):
            def get(self, *args):
                ks.tables, ks.indexes = live_tables, live_indexes
                return dict.get(self, *args)

        ks.tables = SwappingTables(ks.tables)
        new = self._table("t", "i2")
        ks._add_table_metadata(new)
        assert live_tables == {"t": new}
        assert live_indexes == new.indexes

    def test_index_name_moved_to_another_table_survives_refresh(self):
        # DROP INDEX i1; CREATE INDEX i1 ON b; b is refreshed before a.
        self.ks._add_table_metadata(self._table("a", "i1"))
        b = self._table("b", "i1")
        self.ks._add_table_metadata(b)
        self.ks._add_table_metadata(self._table("a"))
        assert self.ks.indexes == b.indexes

    def test_index_name_moved_to_another_table_survives_drop(self):
        self.ks._add_table_metadata(self._table("a", "i1"))
        b = self._table("b", "i1")
        self.ks._add_table_metadata(b)
        self.ks._drop_table_metadata("a")
        assert self.ks.indexes == b.indexes

    def test_overlapping_refreshes_of_one_table_drop_its_index(self):
        # Two unsynchronized refreshes of "a" interleave; the later one dropped i1.
        self.ks._add_table_metadata(self._table("a", "i1"))
        self.ks.indexes.update(self._table("a", "i1").indexes)  # first refresh's add
        self.ks._add_table_metadata(self._table("a"))
        assert self.ks.indexes == {}

    def test_index_reused_during_cleanup_survives(self):
        # While "a"'s cleanup is between its ownership check and its removal of i1,
        # another thread's refresh of "b" reuses the name.
        for new_a in (self._table("a"), None):  # refresh of "a", drop of "a"
            with self.subTest(drop=new_a is None):
                md = Metadata()
                ks = md.keyspaces["ks"] = KeyspaceMetadata("ks", True, "SimpleStrategy", {"replication_factor": "1"})
                ks._add_table_metadata(self._table("a", "i1"))
                b = self._table("b", "i1")
                parser = Mock()
                parser.get_table.side_effect = lambda keyspaces, keyspace, table: b if table == "b" else new_a

                def refresh(table):
                    md.refresh(Mock(), 1, target_type="TABLE", keyspace="ks", table=table)

                other = Thread(target=refresh, args=("b",))

                class RacingIndexes(dict):
                    def get(self, *args):
                        index = dict.get(self, *args)
                        other.start()
                        other.join(0.5)  # completes here unless it is locked out
                        return index

                ks.indexes = RacingIndexes(ks.indexes)
                with patch("cassandra.metadata.get_schema_parser", return_value=parser):
                    refresh("a")
                    other.join(10)
                assert not other.is_alive()
                assert ks.tables["b"] is b
                assert ks.indexes == b.indexes

    def test_view_name_moved_to_another_table_survives_drop(self):
        for base in ("a", "b"):
            self.ks._add_table_metadata(self._table(base))
            view = Mock(base_table_name=base)
            view.name = "v"
            self.ks._add_view_metadata(view)
        self.ks._drop_table_metadata("a")
        assert self.ks.views == {"v": view}

    def test_update_keyspace_publishes_with_preserved_maps(self):
        md = Metadata()
        old = KeyspaceMetadata("ks", True, "SimpleStrategy", {"replication_factor": "1"})
        old._add_table_metadata(self._table("t", "i1"))
        md.keyspaces["ks"] = old
        seen = []

        class Recording(dict):
            def __setitem__(self, k, v):
                seen.append((v.tables, v.indexes))
                dict.__setitem__(self, k, v)

        md.keyspaces = Recording(md.keyspaces)
        md._update_keyspace(KeyspaceMetadata("ks", True, "SimpleStrategy", {"replication_factor": "1"}))
        assert seen == [(old.tables, old.indexes)]


class Murmur3TokensTest(unittest.TestCase):

    def test_murmur3_init(self):
        murmur3_token = Murmur3Token(cassandra.metadata.MIN_LONG - 1)
        assert str(murmur3_token) == '<Murmur3Token: -9223372036854775809>'

    def test_python_vs_c(self):
        from cassandra.murmur3 import _murmur3 as mm3_python
        try:
            from cassandra.cmurmur3 import murmur3 as mm3_c

            iterations = 100
            for _ in range(iterations):
                for len in range(0, 32):  # zero to one block plus full range of tail lengths
                    key = os.urandom(len)
                    assert mm3_python(key) == mm3_c(key)

        except ImportError:
            raise unittest.SkipTest('The cmurmur3 extension is not available')

    def test_murmur3_python(self):
        from cassandra.murmur3 import _murmur3
        self._verify_hash(_murmur3)

    def test_murmur3_c(self):
        try:
            from cassandra.cmurmur3 import murmur3
            self._verify_hash(murmur3)
        except ImportError:
            raise unittest.SkipTest('The cmurmur3 extension is not available')

    def _verify_hash(self, fn):
        assert fn(b'123') == -7468325962851647638
        assert fn(b'\x00\xff\x10\xfa\x99' * 10) == 5837342703291459765
        assert fn(b'\xfe' * 8) == -8927430733708461935
        assert fn(b'\x10' * 8) == 1446172840243228796
        assert fn(str(cassandra.metadata.MAX_LONG).encode()) == 7162290910810015547


class MD5TokensTest(unittest.TestCase):

    def test_md5_tokens(self):
        md5_token = MD5Token(cassandra.metadata.MIN_LONG - 1)
        assert md5_token.hash_fn('123') == 42767516990368493138776584305024125808
        assert md5_token.hash_fn(str(cassandra.metadata.MAX_LONG)) == 28528976619278518853815276204542453639
        assert str(md5_token) == '<MD5Token: %s>' % -9223372036854775809


class BytesTokensTest(unittest.TestCase):

    def test_bytes_tokens(self):
        bytes_token = BytesToken(unhexlify(b'01'))
        assert bytes_token.value == b'\x01'
        assert str(bytes_token) == "<BytesToken: %s>" % bytes_token.value
        assert bytes_token.hash_fn('123') == '123'
        assert bytes_token.hash_fn(123) == 123
        assert bytes_token.hash_fn(str(cassandra.metadata.MAX_LONG)) == str(cassandra.metadata.MAX_LONG)

    def test_from_string(self):
        from_unicode = BytesToken.from_string('0123456789abcdef')
        from_bin = BytesToken.from_string(b'0123456789abcdef')
        assert from_unicode == from_bin
        assert isinstance(from_unicode.value, bytes)
        assert isinstance(from_bin.value, bytes)

    def test_comparison(self):
        tok = BytesToken.from_string('0123456789abcdef')
        token_high_order = uint16_unpack(tok.value[0:2])
        assert BytesToken(uint16_pack(token_high_order - 1)) < tok
        assert BytesToken(uint16_pack(token_high_order + 1)) > tok

    def test_comparison_unicode(self):
        value = b'\'_-()"\xc2\xac'
        t0 = BytesToken(value)
        t1 = BytesToken.from_string('00')
        assert t0 > t1
        assert not t0 < t1


class KeyspaceMetadataTest(unittest.TestCase):

    @staticmethod
    def _keyspace(consistency_mode=None):
        keyspace = KeyspaceMetadata('test', True, 'NetworkTopologyStrategy', dict(dc1=3))
        if consistency_mode is not None:
            keyspace._consistency_mode = consistency_mode
        return keyspace

    def test_as_cql_query_omits_eventual_consistency(self):
        # Eventual consistency is the server's default, so it must not be
        # spelled out -- including for a keyspace whose mode was never set,
        # which is every keyspace on a non-Scylla cluster.
        assert 'consistency' not in self._keyspace().as_cql_query()
        assert 'consistency' not in self._keyspace(_ConsistencyMode.EVENTUAL).as_cql_query()

    def test_as_cql_query_includes_consistency_mode(self):
        # A recreated keyspace has to keep its consistency mode, or the copy
        # silently loses strong consistency.
        assert self._keyspace(_ConsistencyMode.GLOBAL).as_cql_query() == (
            "CREATE KEYSPACE test WITH replication = "
            "{'class': 'NetworkTopologyStrategy', 'dc1': '3'} "
            " AND consistency = 'global' AND durable_writes = true")
        assert self._keyspace(_ConsistencyMode.LOCAL).as_cql_query() == (
            "CREATE KEYSPACE test WITH replication = "
            "{'class': 'NetworkTopologyStrategy', 'dc1': '3'} "
            " AND consistency = 'local' AND durable_writes = true")

    def test_export_as_string_includes_consistency_mode(self):
        # export_as_string() appends the statement terminator and is what a
        # schema dump goes through, so the option has to survive that path too.
        exported = self._keyspace(_ConsistencyMode.GLOBAL).export_as_string()
        assert "AND consistency = 'global' AND durable_writes = true;" in exported

    def test_export_as_string_user_types(self):
        keyspace_name = 'test'
        keyspace = KeyspaceMetadata(keyspace_name, True, 'NetworkTopologyStrategy', dict(dc1=3))
        keyspace.user_types['a'] = UserType(keyspace_name, 'a', ['one', 'two'], ['c', 'int'])
        keyspace.user_types['b'] = UserType(keyspace_name, 'b', ['one', 'two', 'three'], ['d', 'int', 'a'])
        keyspace.user_types['c'] = UserType(keyspace_name, 'c', ['one'], ['int'])
        keyspace.user_types['d'] = UserType(keyspace_name, 'd', ['one'], ['c'])

        assert """CREATE KEYSPACE test WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': '3'}  AND durable_writes = true;

CREATE TYPE test.c (
    one int
);

CREATE TYPE test.a (
    one c,
    two int
);

CREATE TYPE test.d (
    one c
);

CREATE TYPE test.b (
    one d,
    two int,
    three a
);""" == keyspace.export_as_string()


class TableMetadataV3ToCQLTest(unittest.TestCase):

    @staticmethod
    def _table(options=None):
        table = TableMetadataV3('ks', 'tbl', options=options)
        pk = ColumnMetadata(table, 'k', 'int')
        table.columns['k'] = pk
        table.columns['v'] = ColumnMetadata(table, 'v', 'text')
        table.partition_key.append(pk)
        return table

    def test_as_cql_query_formats_map_and_scalar_options(self):
        table = self._table(options={
            'compaction': {'class': 'SizeTieredCompactionStrategy'},
            'comment': None,
            'gc_grace_seconds': 864000,
        })

        assert table.as_cql_query() == (
            "CREATE TABLE ks.tbl (k int PRIMARY KEY, v text) WITH "
            "compaction = {'class': 'SizeTieredCompactionStrategy'} "
            "AND gc_grace_seconds = 864000")

    def test_as_cql_query_formatted(self):
        assert self._table(options={'comment': 'c'}).as_cql_query(formatted=True) == (
            "CREATE TABLE ks.tbl (\n"
            "    k int PRIMARY KEY,\n"
            "    v text\n"
            ") WITH comment = 'c'")

    def test_registered_extension_cql_follows_table(self):
        class _TestExtension(RegisteredTableExtension):
            name = 'unit_test_ext'

            @classmethod
            def after_table_cql(cls, table_meta, ext_key, ext_blob):
                return "-- %s %s %s;" % (table_meta.name, ext_key, ext_blob.decode('utf-8'))

        try:
            assert _RegisteredExtensionType._extension_registry['unit_test_ext'] is _TestExtension
            table = self._table()
            table.extensions = {'unit_test_ext': b'blob', 'unregistered_ext': b'x'}

            exported = table.export_as_string()

            assert exported.endswith(";\n\n-- tbl unit_test_ext blob;")
            assert 'unregistered_ext' not in exported
        finally:
            del _RegisteredExtensionType._extension_registry['unit_test_ext']

    def test_keyspace_strips_qualified_strategy_class(self):
        keyspace = KeyspaceMetadata(
            'ks', True, 'org.apache.cassandra.locator.NetworkTopologyStrategy', {'dc1': 1})

        assert keyspace.as_cql_query() == (
            "CREATE KEYSPACE ks WITH replication = "
            "{'class': 'NetworkTopologyStrategy', 'dc1': '1'}  AND durable_writes = true")


class KeyspaceConsistencyTabletInvalidationTest(unittest.TestCase):
    """
    Metadata._update_keyspace must drop cached tablets when a keyspace's
    strong-consistency mode changes, not only when its replication strategy
    changes. A tablet cached while the keyspace was eventually consistent has no
    leader ordering, so it must not survive an eventual->global flip and then be
    misread as a leader hint by TokenAwarePolicy.make_query_plan.
    """

    def _ks_meta(self, strongly_consistent):
        meta = KeyspaceMetadata('ks', True, 'NetworkTopologyStrategy', {'replication_factor': '1'})
        meta._consistency_mode = _ConsistencyMode.GLOBAL if strongly_consistent else _ConsistencyMode.EVENTUAL
        return meta

    def _add_cached_tablet(self, metadata):
        tablet = Tablet(first_token=-100, last_token=100,
                        replicas=[(uuid.uuid4(), 0)], tablet_version=1)
        metadata._tablets.add_tablet('ks', 'tbl', tablet)

    def test_consistency_flip_drops_tablets(self):
        metadata = Metadata()
        metadata._update_keyspace(self._ks_meta(strongly_consistent=False))
        self._add_cached_tablet(metadata)
        assert metadata._tablets.table_has_tablets('ks', 'tbl')

        # Same replication strategy, consistency flips False -> True: the stale
        # tablet cache must be dropped.
        metadata._update_keyspace(self._ks_meta(strongly_consistent=True))
        assert not metadata._tablets.table_has_tablets('ks', 'tbl')

    def test_no_consistency_change_keeps_tablets(self):
        metadata = Metadata()
        metadata._update_keyspace(self._ks_meta(strongly_consistent=False))
        self._add_cached_tablet(metadata)
        assert metadata._tablets.table_has_tablets('ks', 'tbl')

        # No replication change and no consistency change: cache is preserved.
        metadata._update_keyspace(self._ks_meta(strongly_consistent=False))
        assert metadata._tablets.table_has_tablets('ks', 'tbl')


class ScyllaKeyspaceConsistencyParsingTest(unittest.TestCase):
    """
    SchemaParserV3 maps the server's per-keyspace consistency option to
    KeyspaceMetadata._consistency_mode, on the bulk path (rows collected by
    _query_all, folded into a map by _aggregate_results) and on the
    single-keyspace path (a filtered read). A transient failure reading the
    consistency table propagates so the schema refresh aborts and the previously
    known metadata is retried, rather than being reset to eventual.

    Which modes actually get leader-aware routing is TokenAwarePolicy's business
    and is covered in tests/unit/test_policies.py.
    """

    def _parser_with_rows(self, rows):
        # Build the parser without a connection and drive only the aggregation
        # step; _query_all's batching is exercised by the integration tests.
        parser = SchemaParserV3.__new__(SchemaParserV3)
        parser.scylla_keyspaces_result = rows
        return parser

    def test_consistency_modes_are_mapped_from_rows(self):
        # The mode the server reported is kept verbatim, so 'local' stays
        # distinguishable from 'eventual' even though ScyllaDB does not implement
        # it yet and the driver treats the two alike.
        parser = self._parser_with_rows([
            {'keyspace_name': 'g', 'consistency': 'global'},
            {'keyspace_name': 'l', 'consistency': 'local'},
            {'keyspace_name': 'e', 'consistency': 'eventual'},
            {'keyspace_name': 'n', 'consistency': None},
        ])
        modes = {row["keyspace_name"]: _consistency_mode_from_string(row.get("consistency"))
                 for row in parser.scylla_keyspaces_result}
        assert modes['g'] == _ConsistencyMode.GLOBAL
        assert modes['l'] == _ConsistencyMode.LOCAL
        assert modes['e'] == _ConsistencyMode.EVENTUAL
        assert modes['n'] == _ConsistencyMode.EVENTUAL

    def test_keyspace_absent_from_the_map_is_eventual(self):
        # Covers the whole-cluster fallbacks too: no rows is what a skipped read
        # (no TABLETS_ROUTING_V2) and a missing table/column both produce.
        parser = SchemaParserV3.__new__(SchemaParserV3)
        parser.keyspace_consistency_modes = {'g': _ConsistencyMode.GLOBAL}
        assert parser.keyspace_consistency_modes.get(
            'absent', _ConsistencyMode.EVENTUAL) == _ConsistencyMode.EVENTUAL

    def test_single_keyspace_read_is_filtered_and_mapped(self):
        # The single-keyspace refresh path must not read the whole table; it
        # restricts the query to the keyspace being refreshed.
        parser = SchemaParserV3.__new__(SchemaParserV3)
        parser.connection = Mock(features=Mock(tablets_routing_v2=True))
        queries = []

        def _fake_query_build_row(query_string, build_func):
            queries.append(query_string)
            return {'keyspace_name': 'g', 'consistency': 'global'}
        parser._query_build_row = _fake_query_build_row

        assert parser._query_keyspace_consistency_mode('g') == _ConsistencyMode.GLOBAL
        assert len(queries) == 1
        assert "WHERE keyspace_name = 'g'" in queries[0]

    def test_single_keyspace_read_is_skipped_without_v2(self):
        # Without the extension there is nothing to route for, so the query is
        # not issued at all and the keyspace is eventually consistent.
        parser = SchemaParserV3.__new__(SchemaParserV3)
        parser.connection = Mock(features=Mock(tablets_routing_v2=False))

        def _fail(*args, **kwargs):
            raise AssertionError("scylla_keyspaces must not be queried without V2")
        parser._query_build_row = _fail

        assert parser._query_keyspace_consistency_mode('g') == _ConsistencyMode.EVENTUAL

    def test_consistency_string_mapping_is_case_insensitive(self):
        # The option is a free-form string on the wire, so the mapping must not
        # depend on the case the server happens to use. Anything unrecognized --
        # including a null, which is how an eventually-consistent keyspace is
        # reported -- falls back to eventual rather than failing the refresh.
        assert _consistency_mode_from_string('GLOBAL') == _ConsistencyMode.GLOBAL
        assert _consistency_mode_from_string('Global') == _ConsistencyMode.GLOBAL
        assert _consistency_mode_from_string('global') == _ConsistencyMode.GLOBAL
        assert _consistency_mode_from_string('LOCAL') == _ConsistencyMode.LOCAL
        assert _consistency_mode_from_string('eventual') == _ConsistencyMode.EVENTUAL
        assert _consistency_mode_from_string(None) == _ConsistencyMode.EVENTUAL
        assert _consistency_mode_from_string('something-new') == _ConsistencyMode.EVENTUAL

    def test_read_failure_propagates(self):
        # A transient failure reading system_schema.scylla_keyspaces must
        # propagate (not be swallowed into "eventual"), so the schema refresh
        # aborts and the previously known consistency modes are retried.
        parser = SchemaParserV3.__new__(SchemaParserV3)
        # The control connection must have negotiated V2 to reach the read;
        # otherwise the query is skipped and no failure could propagate.
        parser.connection = Mock(features=Mock(tablets_routing_v2=True))

        def _raise_timeout(*args, **kwargs):
            raise cassandra.OperationTimedOut("scylla_keyspaces read timed out")
        parser._query_build_row = _raise_timeout

        with pytest.raises(cassandra.OperationTimedOut):
            parser._query_keyspace_consistency_mode('g')


class UserTypesTest(unittest.TestCase):

    def test_as_cql_query(self):
        field_types = ['varint', 'ascii', 'frozen<tuple<varint, ascii>>']
        udt = UserType("ks1", "mytype", ["a", "b", "c"], field_types)
        assert "CREATE TYPE ks1.mytype (a varint, b ascii, c frozen<tuple<varint, ascii>>)" == udt.as_cql_query(formatted=False)

        assert """CREATE TYPE ks1.mytype (
    a varint,
    b ascii,
    c frozen<tuple<varint, ascii>>
);""" == udt.export_as_string()

    def test_as_cql_query_name_escaping(self):
        udt = UserType("MyKeyspace", "MyType", ["AbA", "keyspace"], ['ascii', 'ascii'])
        assert 'CREATE TYPE "MyKeyspace"."MyType" ("AbA" ascii, "keyspace" ascii)' == udt.as_cql_query(formatted=False)


class UserDefinedFunctionTest(unittest.TestCase):
    def test_as_cql_query_removes_frozen(self):
        func = Function(
            "ks1", "myfunction", ["frozen<tuple<int, text>>"], ["a"],
            "int", "java", "return 0;", True, False, False, False
        )
        expected_result = (
            "CREATE FUNCTION ks1.myfunction(a tuple<int, text>) "
            "CALLED ON NULL INPUT "
            "RETURNS int "
            "LANGUAGE java "
            "AS $$return 0;$$"
        )
        assert expected_result == func.as_cql_query(formatted=False)


class UserDefinedAggregateTest(unittest.TestCase):
    def test_as_cql_query_removes_frozen(self):
        aggregate = Aggregate("ks1", "myaggregate", ["frozen<tuple<int>>"], "statefunc", "frozen<tuple<int>>", "finalfunc", "(0)", "tuple<int>", False)
        expected_result = (
            "CREATE AGGREGATE ks1.myaggregate(tuple<int>) "
            "SFUNC statefunc "
            "STYPE tuple<int> "
            "FINALFUNC finalfunc "
            "INITCOND (0)"
        )
        assert expected_result == aggregate.as_cql_query(formatted=False)


class IndexTest(unittest.TestCase):

    def test_build_index_as_cql(self):
        column_meta = Mock()
        column_meta.name = 'column_name_here'
        column_meta.table.name = 'table_name_here'
        column_meta.table.keyspace_name = 'keyspace_name_here'
        column_meta.table.columns = {column_meta.name: column_meta}
        parser = get_schema_parser(Mock(), '2.1.0', None, 0.1, None)

        row = {'index_name': 'index_name_here', 'index_type': 'index_type_here'}
        index_meta = parser._build_index_metadata(column_meta, row)
        assert index_meta.as_cql_query() == 'CREATE INDEX index_name_here ON keyspace_name_here.table_name_here (column_name_here)'

        row['index_options'] = '{ "class_name": "class_name_here" }'
        row['index_type'] = 'CUSTOM'
        index_meta = parser._build_index_metadata(column_meta, row)
        assert index_meta.as_cql_query() == "CREATE CUSTOM INDEX index_name_here ON keyspace_name_here.table_name_here (column_name_here) USING 'class_name_here'"


class SchemaParserLookupTests(unittest.TestCase):

    def test_cassandra_4_versions_use_v4_parser(self):
        for server_version in (
                '4.0-SNAPSHOT',
                '4.0.0-SNAPSHOT',
                '4.0-alpha',
                '4.0.0'):
            with self.subTest(server_version=server_version):
                parser = get_schema_parser(
                    Mock(), server_version, None, 0.1, None)

                assert isinstance(parser, SchemaParserV4)

    def test_cassandra_3_prereleases_use_v3_parser(self):
        for server_version in ('3.0-SNAPSHOT', '3.0.0-SNAPSHOT'):
            with self.subTest(server_version=server_version):
                parser = get_schema_parser(
                    Mock(), server_version, None, 0.1, None)

                assert isinstance(parser, SchemaParserV3)

    def test_scylla_release_versions_use_matching_parser(self):
        for server_version, parser_class in (
                ('3.0.8', SchemaParserV3),
                ('2.2.19', SchemaParserV22),
                ('2025.1.0', SchemaParserV4)):
            with self.subTest(server_version=server_version):
                parser = get_schema_parser(
                    Mock(), server_version, None, 0.1, None)

                assert isinstance(parser, parser_class)

    def test_missing_versions_fall_back_to_v22_parser(self):
        connection = Mock()
        connection.wait_for_response.return_value = (False, None)

        with self.assertLogs('cassandra.metadata', level='WARNING') as logs:
            parser = get_schema_parser(connection, None, None, 0.1, None)

        assert isinstance(parser, SchemaParserV22)
        assert 'release_version' in logs.output[0]

    @staticmethod
    def _system_local_connection(release_version):
        def response(column_name, value):
            result = Mock()
            result.column_names = [column_name]
            result.parsed_rows = [[value]]
            return result

        def mock_system_local(query, *args, **kwargs):
            if "release_version" in query.query:
                return (True, response("release_version", release_version))
            raise AssertionError("unexpected query: %s" % query.query)

        connection = Mock()
        connection.wait_for_response.side_effect = mock_system_local
        return connection

    def test_null_release_version_falls_back_to_v22_parser(self):
        connection = self._system_local_connection(None)

        with self.assertLogs('cassandra.metadata', level='WARNING') as logs:
            parser = get_schema_parser(connection, None, None, 0.1, None)

        assert type(parser) is SchemaParserV22
        assert 'empty value' in logs.output[0]

    def test_failed_release_version_query_logs_error(self):
        connection = Mock()
        connection.wait_for_response.return_value = (False, Exception("timed out"))

        with self.assertLogs('cassandra.metadata', level='WARNING') as logs:
            parser = get_schema_parser(connection, None, None, 0.1, None)

        assert type(parser) is SchemaParserV22
        assert 'timed out' in logs.output[0]

    def test_scylla_release_version_from_system_local_uses_v3_parser(self):
        connection = self._system_local_connection('3.0.8')

        with self.assertNoLogs('cassandra.metadata', level='WARNING'):
            parser = get_schema_parser(connection, None, None, 0.1, None)

        assert type(parser) is SchemaParserV3
        # Only release_version is read; the DSE-only dse_version is not queried.
        assert connection.wait_for_response.call_count == 1

    def test_empty_release_version_is_read_from_system_local(self):
        connection = self._system_local_connection('3.0.8')

        parser = get_schema_parser(connection, '', None, 0.1, None)

        assert type(parser) is SchemaParserV3
        assert connection.wait_for_response.called

    def test_refresh_uses_control_connection_host_id_for_versions(self):
        metadata = Metadata()
        host_id = uuid.uuid4()
        host = Host(
            UnixSocketEndPoint('/tmp/maintenance.sock'),
            SimpleConvictionPolicy,
            host_id=host_id)
        host.release_version = '3.11.0'
        metadata.add_or_return_host(host)

        connection = Mock()
        connection.endpoint = DefaultEndPoint('192.168.1.0')
        connection.original_endpoint = connection.endpoint
        connection._control_connection_host_id = host_id
        parser = Mock()
        parser.get_all_keyspaces.return_value = ()

        with patch('cassandra.metadata.get_schema_parser',
                   return_value=parser) as get_parser:
            metadata.refresh(connection, 0.1)

        get_parser.assert_called_once_with(
            connection, '3.11.0', None, 0.1, None, None)

        metadata.remove_host(host)
        replacement = Host(connection.endpoint, SimpleConvictionPolicy,
                           host_id=uuid.uuid4())
        replacement.release_version = '4.0.0'
        metadata.add_or_return_host(replacement)
        with patch('cassandra.metadata.get_schema_parser',
                   return_value=parser) as get_parser:
            metadata.refresh(connection, 0.1)

        get_parser.assert_called_once_with(
            connection, None, None, 0.1, None, None)


class SchemaParserPagingTest(unittest.TestCase):
    """_SchemaParser._handle_results follows paging_state across pages."""

    @staticmethod
    def _page(names, paging_state=None):
        return Mock(column_names=['keyspace_name'],
                    parsed_rows=[(n,) for n in names],
                    paging_state=paging_state)

    def _parser(self, *responses):
        connection = Mock()
        connection.wait_for_response.side_effect = list(responses)
        # Imported here so the shared import list above stays untouched.
        from cassandra.metadata import _SchemaParser
        return _SchemaParser(connection, timeout=1, fetch_size=100,
                             metadata_request_timeout=None)

    def test_reads_all_pages(self):
        parser = self._parser((True, self._page(['b'], b'p2')),
                              (True, self._page(['c'])))
        rows = parser._handle_results(True, self._page(['a'], b'p1'),
                                      query_msg=Mock())
        assert [r['keyspace_name'] for r in rows] == ['a', 'b', 'c']

    def test_expected_failure_on_later_page_stops_paging(self):
        parser = self._parser((True, self._page(['b'], b'p2')),
                              (False, cassandra.InvalidRequest('gone')))
        with self.assertLogs('cassandra.metadata', level='WARNING') as logs:
            rows = parser._handle_results(True, self._page(['a'], b'p1'),
                                          expected_failures=(cassandra.InvalidRequest,),
                                          query_msg=Mock(query='SELECT * FROM system_schema.x'))
        assert [r['keyspace_name'] for r in rows] == ['a', 'b']
        assert len(logs.records) == 1
        assert 'system_schema.x' in logs.output[0]
        assert 'gone' in logs.output[0]
        assert parser.connection.wait_for_response.call_count == 2

    def test_expected_failure_on_second_page(self):
        parser = self._parser((False, cassandra.InvalidRequest('gone')))
        rows = parser._handle_results(True, self._page(['a'], b'p1'),
                                      expected_failures=(cassandra.InvalidRequest,),
                                      query_msg=Mock())
        assert [r['keyspace_name'] for r in rows] == ['a']

    def test_unexpected_failure_on_later_page_raises(self):
        parser = self._parser((True, self._page(['b'], b'p2')),
                              (False, cassandra.OperationTimedOut('slow')))
        with pytest.raises(cassandra.OperationTimedOut):
            parser._handle_results(True, self._page(['a'], b'p1'),
                                   expected_failures=(cassandra.InvalidRequest,),
                                   query_msg=Mock())


class UnicodeIdentifiersTests(unittest.TestCase):
    """
    Exercise cql generation with unicode characters. Keyspace, Table, and Index names
    cannot have special chars because C* names files by those identifiers, but they are
    tested anyway.

    Looking for encoding errors like PYTHON-447
    """

    name = b'\'_-()"\xc2\xac'.decode('utf-8')

    def test_keyspace_name(self):
        km = KeyspaceMetadata(self.name, False, 'NetworkTopologyStrategy', {'dc1': 1})
        km.export_as_string()

    def test_table_name(self):
        tm = TableMetadata(self.name, self.name)
        tm.export_as_string()

    def test_column_name_single_partition(self):
        tm = TableMetadata('ks', 'table')
        cm = ColumnMetadata(tm, self.name, u'int')
        tm.columns[cm.name] = cm
        tm.partition_key.append(cm)
        tm.export_as_string()

    def test_column_name_single_partition_single_clustering(self):
        tm = TableMetadata('ks', 'table')
        cm = ColumnMetadata(tm, self.name, u'int')
        tm.columns[cm.name] = cm
        tm.partition_key.append(cm)
        cm = ColumnMetadata(tm, self.name + 'x', u'int')
        tm.columns[cm.name] = cm
        tm.clustering_key.append(cm)
        tm.export_as_string()

    def test_column_name_multiple_partition(self):
        tm = TableMetadata('ks', 'table')
        cm = ColumnMetadata(tm, self.name, u'int')
        tm.columns[cm.name] = cm
        tm.partition_key.append(cm)
        cm = ColumnMetadata(tm, self.name + 'x', u'int')
        tm.columns[cm.name] = cm
        tm.partition_key.append(cm)
        tm.export_as_string()

    def test_index(self):
        im = IndexMetadata(self.name, self.name, self.name, kind='', index_options={'target': self.name})
        log.debug(im.export_as_string())
        im = IndexMetadata(self.name, self.name, self.name, kind='CUSTOM', index_options={'target': self.name, 'class_name': 'Class'})
        log.debug(im.export_as_string())
        # PYTHON-1008
        im = IndexMetadata(self.name, self.name, self.name, kind='CUSTOM', index_options={'target': self.name, 'class_name': 'Class', 'delimiter': self.name})
        log.debug(im.export_as_string())

    def test_function(self):
        fm = Function(keyspace=self.name, name=self.name,
                      argument_types=(u'int', u'int'),
                      argument_names=(u'x', u'y'),
                      return_type=u'int', language=u'language',
                      body=self.name, called_on_null_input=False,
                      deterministic=True,
                      monotonic=False, monotonic_on=(u'x',))
        fm.export_as_string()

    def test_aggregate(self):
        am = Aggregate(self.name, self.name, (u'text',), self.name, u'text', self.name, self.name, u'text', True)
        am.export_as_string()

    def test_user_type(self):
        um = UserType(self.name, self.name, [self.name, self.name], [u'int', u'text'])
        um.export_as_string()


class FunctionToCQLTests(unittest.TestCase):

    base_vars = {
        'keyspace': 'ks_name',
        'name': 'function_name',
        'argument_types': (u'int', u'int'),
        'argument_names': (u'x', u'y'),
        'return_type': u'int',
        'language': u'language',
        'body': 'body',
        'called_on_null_input': False,
        'deterministic': True,
        'monotonic': False,
        'monotonic_on': ()
    }

    def _function_with_kwargs(self, **kwargs):
        return Function(**dict(self.base_vars,
                               **kwargs)
                        )

    def test_non_monotonic(self):
        assert 'MONOTONIC' not in self._function_with_kwargs(
            monotonic=False,
            monotonic_on=()
        ).export_as_string()

    def test_monotonic_all(self):
        mono_function = self._function_with_kwargs(
            monotonic=True,
            monotonic_on=()
        )
        assert 'MONOTONIC LANG' in mono_function.as_cql_query(formatted=False)
        assert 'MONOTONIC\n    LANG' in mono_function.as_cql_query(formatted=True)

    def test_monotonic_one(self):
        mono_on_function = self._function_with_kwargs(
            monotonic=False,
            monotonic_on=('x',)
        )
        assert 'MONOTONIC ON x LANG' in mono_on_function.as_cql_query(formatted=False)
        assert 'MONOTONIC ON x\n    LANG' in mono_on_function.as_cql_query(formatted=True)

    def test_nondeterministic(self):
        assert 'DETERMINISTIC' not in self._function_with_kwargs(
            deterministic=False
        ).as_cql_query(formatted=False)

    def test_deterministic(self):
        assert 'DETERMINISTIC' in self._function_with_kwargs(
            deterministic=True
        ).as_cql_query(formatted=False)
        assert 'DETERMINISTIC\n' in self._function_with_kwargs(
            deterministic=True
        ).as_cql_query(formatted=True)


class AggregateToCQLTests(unittest.TestCase):
    base_vars = {
        'keyspace': 'ks_name',
        'name': 'function_name',
        'argument_types': (u'int', u'int'),
        'state_func': 'funcname',
        'state_type': u'int',
        'return_type': u'int',
        'final_func': None,
        'initial_condition': '0',
        'deterministic': True
    }

    def _aggregate_with_kwargs(self, **kwargs):
        return Aggregate(**dict(self.base_vars,
                                **kwargs)
                         )

    def test_nondeterministic(self):
        assert 'DETERMINISTIC' not in self._aggregate_with_kwargs(
            deterministic=False
        ).as_cql_query(formatted=True)

    def test_deterministic(self):
        for formatted in (True, False):
            query = self._aggregate_with_kwargs(
                deterministic=True
            ).as_cql_query(formatted=formatted)
            assert query.endswith('DETERMINISTIC'), "'DETERMINISTIC' not found in {}".format(query)


class HostsTests(unittest.TestCase):
    def test_replace_host_endpoints_publishes_chain_and_swap(self):
        for destinations in ((1, 2, 3), (1, 0)):
            metadata = Metadata()
            endpoints = [DefaultEndPoint('127.0.0.%s' % i)
                         for i in range(1, 5)]
            old = [Host(endpoint, SimpleConvictionPolicy, host_id=uuid.uuid4())
                   for endpoint in endpoints[:3]]
            for host in old:
                metadata.add_or_return_host(host)
            moves = [(host, Host(endpoints[index], SimpleConvictionPolicy,
                                 host_id=host.host_id))
                     for host, index in zip(old[:len(destinations)],
                                            destinations)]

            metadata.replace_host_endpoints(moves)

            for host, replacement in moves:
                assert metadata.get_host_by_host_id(host.host_id) is replacement
                assert metadata.get_host(replacement.endpoint) is replacement
                assert not metadata.remove_host(host)

    def test_replace_host_endpoints_rejects_invalid_batch_atomically(self):
        metadata = Metadata()
        endpoints = [DefaultEndPoint('127.0.0.%s' % i)
                     for i in range(1, 4)]
        old = [Host(endpoint, SimpleConvictionPolicy, host_id=uuid.uuid4())
               for endpoint in endpoints]
        for host in old:
            metadata.add_or_return_host(host)

        valid = (old[0], Host(endpoints[1], SimpleConvictionPolicy,
                              host_id=old[0].host_id))
        invalid = (old[1], Host(endpoints[2], SimpleConvictionPolicy,
                                host_id=old[1].host_id))
        with self.assertRaisesRegex(ValueError, "belongs to another host"):
            metadata.replace_host_endpoints([valid, invalid])
        for host in old:
            assert metadata.get_host_by_host_id(host.host_id) is host
            assert metadata.get_host(host.endpoint) is host

        stale = Host(old[1].endpoint, SimpleConvictionPolicy,
                     host_id=old[1].host_id)
        with self.assertRaisesRegex(ValueError, "no longer current"):
            metadata.replace_host_endpoints([valid, (stale, invalid[1])])
        wrong_id = Host(endpoints[2], SimpleConvictionPolicy,
                        host_id=uuid.uuid4())
        with self.assertRaisesRegex(ValueError, "preserve host_id"):
            metadata.replace_host_endpoints([valid, (old[1], wrong_id)])
        duplicate_endpoint = Host(endpoints[1], SimpleConvictionPolicy,
                                  host_id=old[2].host_id)
        with self.assertRaisesRegex(ValueError, "more than once"):
            metadata.replace_host_endpoints(
                [valid, (old[2], duplicate_endpoint)])
        for host in old:
            assert metadata.get_host_by_host_id(host.host_id) is host
            assert metadata.get_host(host.endpoint) is host

    def test_replace_host_endpoint_preserves_id_and_reindexes(self):
        metadata = Metadata()
        old_endpoint = DefaultEndPoint('127.0.0.1')
        new_endpoint = DefaultEndPoint('127.0.0.2')
        old = Host(old_endpoint, SimpleConvictionPolicy, host_id=uuid.uuid4())
        replacement = Host(new_endpoint, SimpleConvictionPolicy,
                           host_id=old.host_id)
        metadata.add_or_return_host(old)

        metadata.replace_host_endpoint(old, replacement)

        assert metadata.get_host_by_host_id(old.host_id) is replacement
        assert metadata.get_host(old_endpoint) is None
        assert metadata.get_host(new_endpoint) is replacement
        assert not metadata.remove_host(old)
        assert not metadata.remove_host_by_host_id(old.host_id, old_endpoint)
        assert metadata.get_host_by_host_id(old.host_id) is replacement

    def test_replace_host_endpoint_rejects_conflicting_owner(self):
        metadata = Metadata()
        old = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
        owner = Host('127.0.0.2', SimpleConvictionPolicy, host_id=uuid.uuid4())
        replacement = Host(owner.endpoint, SimpleConvictionPolicy,
                           host_id=old.host_id)
        metadata.add_or_return_host(old)
        metadata.add_or_return_host(owner)

        with self.assertRaisesRegex(ValueError, "belongs to another host"):
            metadata.replace_host_endpoint(old, replacement)

        assert metadata.get_host(old.endpoint) is old
        assert metadata.get_host(owner.endpoint) is owner

    def test_replace_host_publishes_new_endpoint_owner(self):
        metadata = Metadata()
        endpoint = DefaultEndPoint('127.0.0.1')
        old = Host(endpoint, SimpleConvictionPolicy, host_id=uuid.uuid4())
        replacement = Host(endpoint, SimpleConvictionPolicy,
                           host_id=uuid.uuid4())
        metadata.add_or_return_host(old)
        metadata._tablets.add_tablet('ks', 'tbl',
                                     Tablet(0, 100, [(old.host_id, 0)]))

        host, new, replaced = metadata._add_or_replace_host(replacement)

        assert host is replacement
        assert new
        assert replaced is old
        assert metadata.get_host(endpoint) is replacement
        assert metadata.get_host_by_host_id(old.host_id) is None
        assert not metadata._tablets.table_has_tablets('ks', 'tbl')

    def test_host_identity_depends_on_host_id(self):
        host_id = uuid.uuid4()
        original = Host('127.0.0.1', SimpleConvictionPolicy, host_id=host_id)
        moved = Host('127.0.0.2', SimpleConvictionPolicy, host_id=host_id)
        reborn = Host('127.0.0.1', SimpleConvictionPolicy,
                      host_id=uuid.uuid4())

        assert original == moved
        assert hash(original) == hash(moved)
        assert original != reborn
        assert len({original, moved, reborn}) == 2

    def test_endpoint_index_survives_removal_of_previous_owner(self):
        metadata = Metadata()
        endpoint = DefaultEndPoint('127.0.0.1')
        old = Host(endpoint, SimpleConvictionPolicy, host_id=uuid.uuid4())
        new = Host(endpoint, SimpleConvictionPolicy, host_id=uuid.uuid4())
        metadata.add_or_return_host(old)
        metadata.add_or_return_host(new)

        assert metadata.remove_host(old)
        assert metadata.get_host(endpoint) is new
        assert metadata.get_host_by_host_id(new.host_id) is new

    def test_endpoint_index_survives_stale_host_id_removal(self):
        metadata = Metadata()
        endpoint = DefaultEndPoint('127.0.0.1')
        missing_endpoint = DefaultEndPoint('127.0.0.2')
        host = Host(endpoint, SimpleConvictionPolicy, host_id=uuid.uuid4())
        metadata.add_or_return_host(host)

        assert not metadata.remove_host_by_host_id(uuid.uuid4(), missing_endpoint)
        assert metadata.get_host(endpoint) is host

    def test_endpoint_reindex_keeps_new_owner(self):
        metadata = Metadata()
        old_endpoint = DefaultEndPoint('127.0.0.1')
        new_endpoint = DefaultEndPoint('127.0.0.2')
        moved = Host(old_endpoint, SimpleConvictionPolicy, host_id=uuid.uuid4())
        replacement = Host(old_endpoint, SimpleConvictionPolicy, host_id=uuid.uuid4())
        metadata.add_or_return_host(moved)
        metadata.add_or_return_host(replacement)

        current = Host(new_endpoint, SimpleConvictionPolicy, host_id=moved.host_id)
        metadata.replace_host_endpoint(moved, current)
        assert metadata.get_host(old_endpoint) is replacement
        assert metadata.get_host(new_endpoint) is current
        assert moved.endpoint == old_endpoint

    def test_iterate_all_hosts_and_modify(self):
        """
        PYTHON-572
        """
        metadata = Metadata()
        metadata.add_or_return_host(Host('dc1.1', SimpleConvictionPolicy, host_id=uuid.uuid4()))
        metadata.add_or_return_host(Host('dc1.2', SimpleConvictionPolicy, host_id=uuid.uuid4()))

        assert len(metadata.all_hosts()) == 2

        for host in metadata.all_hosts():  # this would previously raise in Py3
            metadata.remove_host(host)

        assert len(metadata.all_hosts()) == 0


class MetadataHelpersTest(unittest.TestCase):
    """ For any helper functions that need unit tests """
    def test_strip_frozen(self):
        self.longMessage = True

        argument_to_expected_results = [
            ('int', 'int'),
            ('tuple<text>', 'tuple<text>'),
            (r'map<"!@#$%^&*()[]\ frozen >>>", int>', r'map<"!@#$%^&*()[]\ frozen >>>", int>'),  # A valid UDT name
            ('frozen<tuple<text>>', 'tuple<text>'),
            (r'frozen<map<"!@#$%^&*()[]\ frozen >>>", int>>', r'map<"!@#$%^&*()[]\ frozen >>>", int>'),
            ('frozen<map<frozen<tuple<int, frozen<list<text>>, int>>, frozen<map<int, frozen<tuple<int>>>>>>',
             'map<tuple<int, list<text>, int>, map<int, tuple<int>>>'),
        ]
        for argument, expected_result in argument_to_expected_results:
            result = strip_frozen(argument)
            assert result == expected_result, "strip_frozen() arg: {}".format(argument)

    def test_cqltype_backslash_escape(self):
        """Verify that UDT names containing backslashes don't trigger SyntaxWarning (python-driver#750)."""
        udt_input = r'map<"!@#$%^&*()[]\ frozen >>>", int>'

        # Parsing must not emit SyntaxWarning
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            result = cqltype_to_python(udt_input)
        syntax_warnings = [w for w in caught if issubclass(w.category, SyntaxWarning)]
        self.assertEqual(syntax_warnings, [], 'cqltype_to_python emitted SyntaxWarning')

        # Parsed result should preserve the quoted UDT name with backslash
        self.assertEqual(result[0], 'map')
        self.assertIsInstance(result[1], list)
        self.assertEqual(result[1][0], r'"!@#$%^&*()[]\ frozen >>>"')
        self.assertEqual(result[1][1], 'int')

        # Round-trip: python_to_cqltype(cqltype_to_python(x)) == x
        round_tripped = python_to_cqltype(result)
        self.assertEqual(round_tripped, udt_input)

    def test_cqltype_single_quote_in_identifier(self):
        """Verify that UDT names containing single quotes parse and round-trip correctly."""
        udt_input = 'map<"it\'s", int>'

        result = cqltype_to_python(udt_input)

        self.assertEqual(result[0], 'map')
        self.assertIsInstance(result[1], list)
        self.assertEqual(result[1][0], '"it\'s"')
        self.assertEqual(result[1][1], 'int')

        # Round-trip: python_to_cqltype(cqltype_to_python(x)) == x
        round_tripped = python_to_cqltype(result)
        self.assertEqual(round_tripped, udt_input)


class TableExportConcurrentRefreshTest(unittest.TestCase):
    def test_export_tolerates_refresh_of_related_schema(self):
        from unittest.mock import Mock, patch

        for attribute in ("indexes", "triggers", "views"):
            with self.subTest(attribute=attribute):
                table = TableMetadata("ks", "table")
                items = getattr(table, attribute)
                first, second = Mock(), Mock()
                items.update(first=first, second=second)

                def refresh(*args, **kwargs):
                    # A schema refresh can replace entries while CQL export
                    # calls the first object's formatter on another thread.
                    items.clear()
                    return "FIRST"

                first.as_cql_query.side_effect = refresh
                second.as_cql_query.return_value = "SECOND"
                with patch.object(table, "as_cql_query", return_value="TABLE"):
                    exported = table._all_as_cql()
                self.assertIn("FIRST;", exported)
                self.assertIn("SECOND;", exported)
                self.assertEqual(items, {})
