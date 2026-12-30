# Copyright DataStax, Inc.
#
# Licensed under the DataStax DSE Driver License;
# you may not use this file except in compliance with the License.
#
# You may obtain a copy of the License at
#
# http://www.datastax.com/terms/datastax-dse-driver-license-terms
import unittest

import itertools
import uuid
from functools import total_ordering

from cassandra.connection import (ClientRoutesEndPoint, DefaultEndPoint, EndPoint,
                                  SniEndPoint, SniEndPointFactory, UnixSocketEndPoint)

from unittest.mock import patch


def socket_getaddrinfo(*args):
    return [
        (0, 0, 0, '', ('127.0.0.1', 30002)),
        (0, 0, 0, '', ('127.0.0.2', 30002)),
        (0, 0, 0, '', ('127.0.0.3', 30002))
    ]


class SniEndPointTest(unittest.TestCase):

    def setUp(self):
        getaddrinfo_patcher = patch('socket.getaddrinfo', socket_getaddrinfo)
        getaddrinfo_patcher.start()
        self.addCleanup(getaddrinfo_patcher.stop)
        self.endpoint_factory = SniEndPointFactory("proxy.datastax.com", 30002)

    def test_sni_endpoint_properties(self):

        endpoint = self.endpoint_factory.create_from_sni('test')
        assert endpoint.address == 'proxy.datastax.com'
        assert endpoint.port == 30002
        assert endpoint._server_name == 'test'
        assert str(endpoint) == 'proxy.datastax.com:30002:test'

    def test_endpoint_equality(self):
        assert DefaultEndPoint('10.0.0.1') != self.endpoint_factory.create_from_sni('10.0.0.1')

        assert self.endpoint_factory.create_from_sni('10.0.0.1') == self.endpoint_factory.create_from_sni('10.0.0.1')

        assert self.endpoint_factory.create_from_sni('10.0.0.1') != self.endpoint_factory.create_from_sni('10.0.0.0')

        assert self.endpoint_factory.create_from_sni('10.0.0.1') != SniEndPointFactory("proxy.datastax.com", 9999).create_from_sni('10.0.0.1')

    def test_endpoint_order_uses_server_name(self):
        node_a = self.endpoint_factory.create_from_sni('node-a')
        node_b = self.endpoint_factory.create_from_sni('node-b')

        assert node_a != node_b
        assert node_a < node_b
        assert node_b > node_a
        assert sorted([node_b, node_a]) == [node_a, node_b]

    def test_endpoint_resolve(self):
        ips = ['127.0.0.1', '127.0.0.2', '127.0.0.3']
        it = itertools.cycle(ips)

        endpoint = self.endpoint_factory.create_from_sni('test')
        for i in range(10):
            (address, _) = endpoint.resolve()
            assert address == next(it)

    def test_create_from_sni_distributes_initial_resolution(self):
        endpoints = [self.endpoint_factory.create_from_sni('node{}'.format(i))
                     for i in range(3)]

        assert [endpoint.resolve()[0] for endpoint in endpoints] == [
            '127.0.0.1', '127.0.0.2', '127.0.0.3']
        # Each endpoint continues round-robin from its own initial address.
        assert [endpoint.resolve()[0] for endpoint in endpoints] == [
            '127.0.0.2', '127.0.0.3', '127.0.0.1']

    def test_create_distributes_initial_resolution_and_preserves_node_domain(self):
        factory = SniEndPointFactory(
            "proxy.datastax.com", 30002, node_domain='nodes.example.com')
        endpoints = [factory.create({'host_id': 'host{}'.format(i)})
                     for i in range(3)]

        assert [endpoint._server_name for endpoint in endpoints] == [
            'host0.nodes.example.com',
            'host1.nodes.example.com',
            'host2.nodes.example.com']
        assert [endpoint.resolve()[0] for endpoint in endpoints] == [
            '127.0.0.1', '127.0.0.2', '127.0.0.3']

    def test_initial_resolution_index_does_not_change_tls_cache_identity(self):
        first = self.endpoint_factory.create_from_sni('node1')
        self.endpoint_factory.create_from_sni('other-node')
        same_node = self.endpoint_factory.create_from_sni('node1')

        assert first._index != same_node._index
        assert first.tls_session_cache_key == same_node.tls_session_cache_key
        assert first == same_node

    def test_tls_session_cache_key_distinguishes_server_names(self):
        # All SNI endpoints behind a proxy share an address and port, so the
        # server name has to be part of the key or they would share sessions.
        one = self.endpoint_factory.create_from_sni('node1')
        other = self.endpoint_factory.create_from_sni('node2')

        assert one.tls_session_cache_key != other.tls_session_cache_key
        assert one.tls_session_cache_key == \
            self.endpoint_factory.create_from_sni('node1').tls_session_cache_key
        assert one.tls_session_cache_key != DefaultEndPoint(
            'proxy.datastax.com', 30002).tls_session_cache_key


class TlsSessionCacheKeyTest(unittest.TestCase):

    def test_default_endpoint_key(self):
        assert DefaultEndPoint('10.0.0.1', 9042).tls_session_cache_key == ('10.0.0.1', 9042)
        assert DefaultEndPoint('10.0.0.1', 9042).tls_session_cache_key != \
            DefaultEndPoint('10.0.0.1', 9142).tls_session_cache_key

    def test_unix_socket_endpoint_key(self):
        assert UnixSocketEndPoint('/tmp/a').tls_session_cache_key != \
            UnixSocketEndPoint('/tmp/b').tls_session_cache_key

    def test_client_routes_endpoint_key_follows_the_node_not_the_route(self):
        host_id = uuid.uuid4()
        endpoint = ClientRoutesEndPoint(host_id, handler=None,
                                        original_address='10.0.0.1',
                                        original_port=9042)
        other = ClientRoutesEndPoint(uuid.uuid4(), handler=None,
                                     original_address='10.0.0.1',
                                     original_port=9042)

        assert endpoint.tls_session_cache_key == (host_id, '10.0.0.1', 9042)
        assert endpoint.tls_session_cache_key != other.tls_session_cache_key

    def test_an_override_replaces_the_endpoints_own_identity(self):
        # An endpoint built to reach a node another one already describes -- the
        # shard-aware port alias -- carries that node's key so both share one
        # cached session.
        node = DefaultEndPoint('10.0.0.1', 9042)
        alias = DefaultEndPoint('10.0.0.1', 19142)
        assert alias.tls_session_cache_key != node.tls_session_cache_key

        alias._tls_session_cache_key_override = node.tls_session_cache_key

        assert alias.tls_session_cache_key == node.tls_session_cache_key

    def test_an_override_applies_to_every_endpoint_type(self):
        # The override lives on the base property, so a subclass that gives its
        # own identity still honours it.
        endpoints = [DefaultEndPoint('10.0.0.1'),
                     UnixSocketEndPoint('/tmp/a'),
                     ClientRoutesEndPoint(uuid.uuid4(), None, '10.0.0.1', 9042),
                     SniEndPointFactory("proxy", 30002).create_from_sni('node1')]
        for endpoint in endpoints:
            endpoint._tls_session_cache_key_override = ('the', 'node')
            assert endpoint.tls_session_cache_key == ('the', 'node'), endpoint

    def test_keys_are_hashable(self):
        # Keys are used as dict keys in SSLSessionCache.
        for endpoint in (DefaultEndPoint('10.0.0.1'),
                         UnixSocketEndPoint('/tmp/a'),
                         ClientRoutesEndPoint(uuid.uuid4(), None, '10.0.0.1', 9042)):
            hash(endpoint.tls_session_cache_key)


def _endpoints_in_sort_order():
    """
    Return endpoints of every built-in kind in the order they sort in. Some
    share their address, or their address and port, with an endpoint of
    another kind: comparing such endpoints field by field used to fail or
    give answers that depended on the order of the operands.
    """
    return [
        UnixSocketEndPoint('/tmp/a.sock'),
        UnixSocketEndPoint('/tmp/cql.sock'),
        DefaultEndPoint('/tmp/cql.sock', 9042),
        DefaultEndPoint('10.0.0.1', 9042),
        DefaultEndPoint('10.0.0.1', 9142),
        DefaultEndPoint('proxy.example.com', 9042),
        SniEndPoint('proxy.example.com', 'node-a', 9042),
        SniEndPoint('proxy.example.com', 'node-b', 9042),
        ClientRoutesEndPoint(uuid.UUID(int=1), None, '10.0.0.1', 9042),
        ClientRoutesEndPoint(uuid.UUID(int=1), None, '10.0.0.1'),
        ClientRoutesEndPoint(uuid.UUID(int=2), None, '10.0.0.1', 9042),
    ]


@total_ordering
class _AddressEndPoint(EndPoint):
    """An application-defined endpoint kind with its own ordering."""

    def __init__(self, address):
        self._address = address

    @property
    def address(self):
        return self._address

    def __eq__(self, other):
        return isinstance(other, _AddressEndPoint) and self.address == other.address

    def __hash__(self):
        return hash(self.address)

    def __lt__(self, other):
        return self.address < other.address


class EndPointOrderingTest(unittest.TestCase):

    def test_sorts_endpoints_of_mixed_kinds(self):
        expected = _endpoints_in_sort_order()
        for shift in range(len(expected)):
            endpoints = expected[shift:] + expected[:shift]
            assert sorted(endpoints) == expected
            assert sorted(reversed(endpoints)) == expected

    def test_comparisons_agree_with_equality_for_every_pair(self):
        # The two lists hold distinct but equal objects, so that equal
        # endpoints are compared as well.
        for (i, a), (j, b) in itertools.product(
                enumerate(_endpoints_in_sort_order()),
                enumerate(_endpoints_in_sort_order())):
            assert (a < b) == (i < j), (a, b)
            assert (a <= b) == (i <= j), (a, b)
            assert (a > b) == (i > j), (a, b)
            assert (a >= b) == (i >= j), (a, b)
            assert (a == b) == (i == j), (a, b)
            if a == b:
                assert hash(a) == hash(b), (a, b)

    def test_subclass_sorts_with_the_kind_it_derives_from(self):
        class AliasEndPoint(DefaultEndPoint):
            pass

        alias = AliasEndPoint('10.0.0.1', 9042)
        default = DefaultEndPoint('10.0.0.1', 9042)

        assert alias == default and default == alias
        assert not alias < default and not default < alias
        assert UnixSocketEndPoint('/tmp/cql.sock') < alias < DefaultEndPoint('10.0.0.2', 9042)
        assert alias < SniEndPoint('10.0.0.1', 'node-a', 9042)

    def test_other_objects_decide_comparisons_with_them(self):
        endpoint = DefaultEndPoint('10.0.0.1', 9042)

        assert endpoint.__lt__('10.0.0.1') is NotImplemented
        with self.assertRaises(TypeError):
            endpoint < '10.0.0.2'
        with self.assertRaises(TypeError):
            sorted([UnixSocketEndPoint('/tmp/cql.sock'), 9042])

        custom = _AddressEndPoint('10.0.0.0')
        assert endpoint.__lt__(custom) is NotImplemented
        # Both operand orders reach the custom kind's own ordering.
        assert custom < endpoint and endpoint > custom
        assert not endpoint < custom and not custom > endpoint
