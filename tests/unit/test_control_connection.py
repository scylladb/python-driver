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

import gc
import unittest
import uuid
import weakref

from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event, Thread
from unittest.mock import Mock, ANY, call, patch

import pytest

from cassandra import (AuthenticationFailed, InvalidRequest, OperationTimedOut,
                       SchemaTargetType, SchemaChangeType,
                       UnresolvableContactPoints)
from cassandra._lifecycle import LifecycleCoordinator, EndpointMoveRejected
from cassandra.protocol import ResultMessage, RESULT_KIND_ROWS
from cassandra.protocol_features import ProtocolFeatures
from cassandra.cluster import (Cluster, ControlConnection, _Scheduler,
                               ProfileManager, EXEC_PROFILE_DEFAULT,
                               ExecutionProfile,
                               ControlConnectionQueryFallback,
                               NoHostAvailable, _ControlReconnectionHandler)
from cassandra.pool import Host, _ReconnectionHandler
from cassandra.metadata import Metadata
from cassandra.connection import (Connection, ConnectionException, ConnectionShutdown, ConnectionBusy, EndPoint,
                                  DefaultEndPoint,
                                  DefaultEndPointFactory, UnixSocketEndPoint,
                                  SniEndPointFactory,
                                  ClientRoutesEndPointFactory,
                                  ResponseWaiter)
from cassandra.policies import (DCAwareRoundRobinPolicy, HostDistance,
                                SimpleConvictionPolicy, RoundRobinPolicy,
                                ConstantReconnectionPolicy,
                                ExponentialReconnectionPolicy,
                                IdentityTranslator)
from tests.unit.utils import new_owned_pool, new_session_with_pool_state

PEER_IP = "foobar"

HOST_ID_1 = uuid.UUID(int=1)
HOST_ID_2 = uuid.UUID(int=2)
HOST_ID_3 = uuid.UUID(int=3)
HOST_ID_4 = uuid.UUID(int=4)
HOST_ID_6 = uuid.UUID(int=6)
HOST_ID_7 = uuid.UUID(int=7)


class MockMetadata(object):

    def __init__(self):
        self.hosts = {
            HOST_ID_1: Host(endpoint=DefaultEndPoint("192.168.1.0"), conviction_policy_factory=SimpleConvictionPolicy, host_id=HOST_ID_1),
            HOST_ID_2: Host(endpoint=DefaultEndPoint("192.168.1.1"), conviction_policy_factory=SimpleConvictionPolicy, host_id=HOST_ID_2),
            HOST_ID_3: Host(endpoint=DefaultEndPoint("192.168.1.2"), conviction_policy_factory=SimpleConvictionPolicy, host_id=HOST_ID_3)
        }
        self._host_id_by_endpoint = {
            DefaultEndPoint("192.168.1.0"): HOST_ID_1,
            DefaultEndPoint("192.168.1.1"): HOST_ID_2,
            DefaultEndPoint("192.168.1.2"): HOST_ID_3,
        }
        for host in self.hosts.values():
            host.set_up()
            host.release_version = "3.11"

        self.cluster_name = None
        self.partitioner = None
        self.token_map = {}
        self.removed_hosts = []

    def get_host(self, endpoint_or_address, port=None):
        if not isinstance(endpoint_or_address, EndPoint):
            for host in self.hosts.values():
                if (host.address == endpoint_or_address and
                        (port is None or host.broadcast_rpc_port is None or host.broadcast_rpc_port == port)):
                    return host
        else:
            host_id = self._host_id_by_endpoint.get(endpoint_or_address)
            return self.hosts.get(host_id)

    def get_host_by_host_id(self, host_id):
        return self.hosts.get(host_id)

    def all_hosts(self):
        return self.hosts.values()

    def rebuild_token_map(self, partitioner, token_map):
        self.partitioner = partitioner
        self.token_map = token_map

    def add_or_return_host(self, host):
        try:
            return self.hosts[host.host_id], False
        except KeyError:
            self._host_id_by_endpoint[host.endpoint] = host.host_id
            self.hosts[host.host_id] = host
            return host, True

    def update_host(self, host, old_endpoint):
        host, created = self.add_or_return_host(host)
        if self._host_id_by_endpoint.get(old_endpoint) == host.host_id:
            self._host_id_by_endpoint.pop(old_endpoint)
        self._host_id_by_endpoint[host.endpoint] = host.host_id

    def replace_host_endpoint(self, old_host, replacement):
        if self._host_id_by_endpoint.get(old_host.endpoint) == old_host.host_id:
            self._host_id_by_endpoint.pop(old_host.endpoint)
        self.hosts[old_host.host_id] = replacement
        self._host_id_by_endpoint[replacement.endpoint] = replacement.host_id

    def replace_host_endpoints(self, replacements):
        for old_host, _ in replacements:
            if self.hosts.get(old_host.host_id) is not old_host:
                raise ValueError("Host is no longer current in metadata")
            if self._host_id_by_endpoint.get(old_host.endpoint) == old_host.host_id:
                self._host_id_by_endpoint.pop(old_host.endpoint)
        for _, replacement in replacements:
            self.hosts[replacement.host_id] = replacement
            self._host_id_by_endpoint[replacement.endpoint] = replacement.host_id

    def _update_host_location(self, host, datacenter, rack):
        if self.hosts.get(host.host_id) is not host:
            return False
        host.set_location_info(datacenter, rack)
        return True

    def remove_host(self, host):
        if self.hosts.get(host.host_id) is not host:
            return False
        if self._host_id_by_endpoint.get(host.endpoint) == host.host_id:
            self._host_id_by_endpoint.pop(host.endpoint)
        return bool(self.hosts.pop(host.host_id, False))

    def all_hosts_items(self):
        return list(self.hosts.items())

    def remove_host_by_host_id(self, host_id, endpoint=None):
        host = self.hosts.get(host_id)
        if host is None or (endpoint is not None and host.endpoint != endpoint):
            self.removed_hosts.append(False)
            return False
        if endpoint and self._host_id_by_endpoint.get(endpoint) == host_id:
            self._host_id_by_endpoint.pop(endpoint)
        removed_host = self.hosts.pop(host_id, False)
        self.removed_hosts.append(removed_host)
        return bool(removed_host)


class MockCluster(object):

    max_schema_agreement_wait = 5
    profile_manager = ProfileManager()
    reconnection_policy = ConstantReconnectionPolicy(2)
    address_translator = IdentityTranslator()
    down_host = None
    contact_points = []
    is_shutdown = False

    def __init__(self):
        self._lifecycle = LifecycleCoordinator(self)
        self.metadata = MockMetadata()
        self.sessions = []
        self.added_hosts = []
        self.scheduler = Mock(spec=_Scheduler)
        self.executor = Mock(spec=ThreadPoolExecutor)
        self.profile_manager.profiles[EXEC_PROFILE_DEFAULT] = ExecutionProfile(RoundRobinPolicy())
        self.endpoint_factory = DefaultEndPointFactory().configure(self)
        self.ssl_options = None

    def add_host(self, endpoint, datacenter, rack, signal=False,
                 refresh_nodes=True, host_id=None,
                 reconcile_pools_on_failure=False,
                 replace_existing_id=True):
        host = Host(endpoint, SimpleConvictionPolicy, datacenter, rack, host_id=host_id)
        host, _ = self.metadata.add_or_return_host(host)
        self.added_hosts.append(host)
        return host, True

    def remove_host(self, host, trigger_reconciliation=True,
                    suppress_callback_errors=False, refresh_nodes=True):
        if self.metadata.remove_host(host):
            host._is_removed = True
            self.metadata.removed_hosts.append(host)

    def replace_host_endpoint(self, host, endpoint, datacenter, rack):
        replacement = Host(
            endpoint, SimpleConvictionPolicy, datacenter, rack,
            host_id=host.host_id)
        self.metadata.replace_host_endpoint(host, replacement)
        host._is_removed = True
        return replacement

    def replace_hosts_endpoints(self, moves):
        replacements = [
            (host, Host(endpoint, SimpleConvictionPolicy, datacenter, rack,
                        host_id=host.host_id))
            for host, endpoint, datacenter, rack in moves]
        self.metadata.replace_host_endpoints(replacements)
        for host, _ in replacements:
            host._is_removed = True
        return [replacement for _, replacement in replacements]

    def on_up(self, host):
        pass

    def on_down(self, host, is_host_addition, expect_host_to_be_down=False):
        self.down_host = host


def _node_meta_results(local_results, peer_results):
    """
    creates a pair of ResultMessages from (col_names, parsed_rows)
    """
    local_response = ResultMessage(kind=RESULT_KIND_ROWS)
    local_response.column_names = local_results[0]
    local_response.parsed_rows = local_results[1]

    peer_response = ResultMessage(kind=RESULT_KIND_ROWS)
    peer_response.column_names = peer_results[0]
    peer_response.parsed_rows = peer_results[1]

    return peer_response, local_response


class MockConnection(object):

    is_defunct = False
    is_closed = False

    def __init__(self):
        self.endpoint = DefaultEndPoint("192.168.1.0")
        self.original_endpoint = self.endpoint
        self.features = ProtocolFeatures()
        self.local_results = [
            ["rpc_address", "schema_version", "cluster_name", "data_center", "rack", "partitioner", "release_version", "tokens", "host_id", "listen_address"],
            [["192.168.1.0", "a", "foocluster", "dc1", "rack1", "Murmur3Partitioner", "2.2.0", ["0", "100", "200"], HOST_ID_1, "192.168.1.0"]]
        ]

        self.peer_results = [
            ["rpc_address", "peer", "schema_version", "data_center", "rack", "tokens", "host_id"],
            [["192.168.1.1", "10.0.0.1", "a", "dc1", "rack1", ["1", "101", "201"], HOST_ID_2],
             ["192.168.1.2", "10.0.0.2", "a", "dc1", "rack1", ["2", "102", "202"], HOST_ID_3]]
        ]

        self.peer_results_v2 = [
            ["native_address",  "native_port", "peer", "peer_port", "schema_version", "data_center", "rack", "tokens", "host_id"],
            [["192.168.1.1", 9042, "10.0.0.1", 7042, "a", "dc1", "rack1", ["1", "101", "201"], HOST_ID_2],
             ["192.168.1.2", 9042, "10.0.0.2", 7040, "a", "dc1", "rack1", ["2", "102", "202"], HOST_ID_3]]
        ]
        self.wait_for_responses = Mock(return_value=_node_meta_results(self.local_results, self.peer_results))

    def close(self):
        self.is_closed = True


class TestLocalPortMetadata:

    def setup_method(self):
        self.cluster = MockCluster()
        self.cluster.metadata_request_timeout = None
        self.cluster._client_routes_handler = None
        self.connection = MockConnection()
        self.connection.register_watchers = Mock()
        self.cluster.connection_factory = Mock(return_value=self.connection)
        self.control = ControlConnection(self.cluster, 1, 0, 0, 0)
        self.control._refresh_schema = Mock()
        self.local_row = dict(zip(self.connection.local_results[0],
                                  self.connection.local_results[1][0]))
        self.local_row.update(broadcast_address='192.168.1.0',
                              broadcast_port=7001, rpc_port=9042)
        self.peer_result = _node_meta_results(
            self.connection.local_results, self.connection.peer_results)[0]
        self.connection.wait_for_responses = Mock(side_effect=self._responses)
        self.connection.wait_for_response = Mock(
            side_effect=self._local_response)

    def _local_response(self, message, **kwargs):
        if 'FROM system.local' in message.query:
            projection = message.query.split(' FROM system.local', 1)[0][7:]
            columns = projection.split(', ')
            result = ResultMessage(kind=RESULT_KIND_ROWS)
            result.column_names = columns
            result.parsed_rows = [
                [self.local_row[column] for column in columns]]
        else:
            result = self.peer_result
        if kwargs.get('fail_on_error') is False:
            return True, result
        return result

    def _responses(self, peers_query, local_query, **kwargs):
        results = self.peer_result, self._local_response(local_query)
        if kwargs.get('fail_on_error') is False:
            return tuple((True, result) for result in results)
        return results

    def _use_real_response_helpers(self):
        connection = Connection(self.connection.endpoint)
        connection.register_watchers = Mock()
        connection.close = Mock(side_effect=lambda: setattr(
            connection, 'is_closed', True))

        def send(message, request_id, callback):
            if 'broadcast_port' in message.query:
                result = InvalidRequest('Undefined column name broadcast_port')
            elif 'FROM system.local' in message.query:
                result = self._local_response(message)
            else:
                result = self.peer_result
            callback(result)

        connection.send_msg = Mock(side_effect=send)
        self.connection = connection
        self.cluster.connection_factory.return_value = connection

    @pytest.mark.parametrize('version', ['4.0.0', '4.1.8', '5.0.2'])
    @pytest.mark.parametrize('tokens_enabled', [True, False])
    def test_initial_connection_discovers_local_ports(
            self, version, tokens_enabled):
        self.local_row['release_version'] = version
        self.control._token_meta_enabled = tokens_enabled

        candidate = self.control._try_connect(self.connection.endpoint)
        assert candidate is self.connection

        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        assert host.broadcast_port == 7001
        assert host.broadcast_rpc_port == 9042
        self.connection.wait_for_response.assert_called_once()
        query = self.connection.wait_for_response.call_args.args[0].query
        assert ('tokens' in query) is tokens_enabled

    @pytest.mark.parametrize('tokens_enabled', [True, False])
    def test_refresh_retains_local_ports(self, tokens_enabled):
        self.local_row['release_version'] = '4.0.0'
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.release_version = '4.0.0'
        self.control._token_meta_enabled = tokens_enabled
        self.control._connection = self.connection

        assert self.control.refresh_node_list_and_token_map()

        assert host.broadcast_port == 7001
        assert host.broadcast_rpc_port == 9042
        query = self.connection.wait_for_responses.call_args.args[1].query
        assert ('tokens' in query) is tokens_enabled
        self.connection.wait_for_responses.assert_called_once()
        self.connection.wait_for_response.assert_not_called()

    @pytest.mark.parametrize('version,scylla', [
        ('2.2.0', False), ('3.11.19', False), (None, False),
        ('unknown', False),
        ('4.6.0', True), ('2025.1.0', True)])
    @pytest.mark.parametrize('tokens_enabled', [True, False])
    def test_unsupported_servers_keep_compatible_projection(
            self, version, scylla, tokens_enabled):
        self.local_row['release_version'] = version
        self.local_row.pop('broadcast_port')
        self.local_row.pop('rpc_port')
        self.connection.features.sharding_info = object() if scylla else None
        self.control._token_meta_enabled = tokens_enabled
        # Ignore remembered versions when querying a new connection.
        remembered_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        remembered_host.release_version = '5.0.0'

        self.control._try_connect(self.connection.endpoint)
        self.control._connection = self.connection
        assert self.control.refresh_node_list_and_token_map()

        self.connection.wait_for_response.assert_not_called()
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        assert host.broadcast_port is None
        assert host.broadcast_rpc_port is None

    @pytest.mark.parametrize('version', ['4.0.0.681', '2025.1.0'])
    @pytest.mark.parametrize('tokens_enabled', [True, False])
    def test_rejected_port_columns_keep_compatible_metadata(
            self, version, tokens_enabled):
        self.local_row['release_version'] = version
        self.local_row.pop('broadcast_port')
        self.local_row.pop('rpc_port')
        self.control._token_meta_enabled = tokens_enabled
        self._use_real_response_helpers()

        candidate = self.control._try_connect(self.connection.endpoint)
        assert candidate is self.connection
        assert not candidate.is_closed
        assert not candidate.is_defunct
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        assert host.broadcast_port is None
        assert host.broadcast_rpc_port is None
        assert self.connection.send_msg.call_count == 3

        self.control._connection = candidate
        assert self.control.refresh_node_list_and_token_map()

        query = self.connection.send_msg.call_args.args[0].query
        assert 'broadcast_port' not in query
        assert 'rpc_port' not in query
        assert ('tokens' in query) is tokens_enabled
        assert self.connection.send_msg.call_count == 5
        self.connection.close.assert_not_called()

        # Rejection belongs to this connection, not every future server.
        new_connection = MockConnection()
        new_query = self.control._get_local_query(new_connection, '4.0.0')
        assert 'broadcast_port' in new_query
        assert 'rpc_port' in new_query

    @pytest.mark.parametrize('tokens_enabled', [True, False])
    def test_refresh_rejected_port_columns_retries_compatible_projection(
            self, tokens_enabled):
        self.local_row['release_version'] = '4.0.0'
        self.local_row.pop('broadcast_port')
        self.local_row.pop('rpc_port')
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.release_version = '4.0.0'
        self.control._token_meta_enabled = tokens_enabled
        self._use_real_response_helpers()
        self.control._connection = self.connection

        assert self.control.refresh_node_list_and_token_map()
        assert self.connection.send_msg.call_count == 3
        assert self.control.refresh_node_list_and_token_map()
        assert self.connection.send_msg.call_count == 5
        assert not self.connection.is_defunct
        self.connection.close.assert_not_called()
        assert host.broadcast_port is None
        assert host.broadcast_rpc_port is None
        query = self.connection.send_msg.call_args.args[0].query
        assert 'broadcast_port' not in query
        assert 'rpc_port' not in query
        assert ('tokens' in query) is tokens_enabled

    @pytest.mark.parametrize('tokens_enabled', [True, False])
    def test_refresh_remembers_rejection_when_compatible_retry_times_out(
            self, tokens_enabled):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.release_version = '4.0.0'
        self.control._token_meta_enabled = tokens_enabled
        self.control._timeout = 0
        self._use_real_response_helpers()
        self.control._connection = self.connection
        self.control._submit = Mock(return_value=object())
        send = self.connection.send_msg.side_effect
        pending = []

        def withhold_compatible_reply(message, request_id, callback):
            if ('FROM system.local' in message.query and
                    'broadcast_port' not in message.query):
                pending.append((message, callback))
            else:
                send(message, request_id, callback)

        self.connection.send_msg.side_effect = withhold_compatible_reply
        try:
            assert not self.control.refresh_node_list_and_token_map()
            self.control._submit.assert_called_once_with(
                self.control._reconnect)
            assert self.control._connection is self.connection
            assert not self.connection.is_closed
            assert not self.connection.is_defunct
            assert self.connection.send_msg.call_count == 3
        finally:
            for message, callback in pending:
                callback(self._local_response(message))
            self.connection.send_msg.side_effect = send

        assert self.control.refresh_node_list_and_token_map()
        assert self.connection.send_msg.call_count == 5
        query = self.connection.send_msg.call_args.args[0].query
        assert 'broadcast_port' not in query
        assert 'rpc_port' not in query
        assert ('tokens' in query) is tokens_enabled
        self.connection.close.assert_not_called()

    @pytest.mark.parametrize('timeout', [None, 1])
    @pytest.mark.parametrize('tokens_enabled', [True, False])
    def test_refresh_pipelines_peer_and_local_requests(
            self, timeout, tokens_enabled):
        self.local_row['release_version'] = '4.0.0'
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.release_version = '4.0.0'
        self._use_real_response_helpers()
        self.control._connection = self.connection
        self.control._timeout = timeout
        self.control._token_meta_enabled = tokens_enabled
        requests = []

        def send(message, request_id, callback):
            requests.append((message, callback))
            if len(requests) == 2:
                for pending, respond in reversed(requests):
                    respond(self._local_response(pending))

        deliver = ResponseWaiter.deliver

        def require_both_requests(waiter, timeout=None):
            assert len(requests) == 2, 'Waiting before sending both requests'
            assert waiter.event.is_set(), 'Waiting for undelivered responses'
            return deliver(waiter, timeout)

        self.connection.send_msg.side_effect = send
        with patch.object(ResponseWaiter, 'deliver', require_both_requests):
            self.control._refresh_node_list_and_token_map(self.connection)

        assert host.broadcast_port == 7001
        assert host.broadcast_rpc_port == 9042
        assert ('tokens' in requests[1][0].query) is tokens_enabled
        assert self.connection.send_msg.call_count == 2
        assert self.connection.in_flight == 0
        assert not self.connection.is_defunct
        self.connection.close.assert_not_called()

    @pytest.mark.parametrize('local_rejected', [True, False])
    def test_refresh_peer_error_does_not_disable_local_ports(
            self, local_rejected):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.release_version = '4.0.0'
        self._use_real_response_helpers()

        def peer_error(message, request_id, callback):
            if 'FROM system.peers' in message.query:
                callback(InvalidRequest('Invalid peers projection'))
            elif local_rejected:
                callback(InvalidRequest('Invalid local projection'))
            else:
                callback(self._local_response(message))

        self.connection.send_msg.side_effect = peer_error
        with pytest.raises(InvalidRequest, match='Invalid peers projection'):
            self.control._refresh_node_list_and_token_map(self.connection)
        assert self.connection.is_defunct
        self.connection.close.assert_called_once_with()
        assert self.connection.send_msg.call_count == 2
        assert '_local_port_columns_supported' not in vars(self.connection)

    def test_refresh_local_operational_error_defuncts_connection(self):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.release_version = '4.0.0'
        self._use_real_response_helpers()

        def local_error(message, request_id, callback):
            if 'FROM system.peers' in message.query:
                callback(self.peer_result)
            else:
                callback(ConnectionException('local connection lost'))

        self.connection.send_msg.side_effect = local_error
        with pytest.raises(ConnectionException, match='local connection lost'):
            self.control._refresh_node_list_and_token_map(self.connection)
        assert self.connection.is_defunct
        self.connection.close.assert_called_once_with()
        assert self.connection.send_msg.call_count == 2
        assert '_local_port_columns_supported' not in vars(self.connection)

    def test_refresh_peer_error_waits_for_local_response(self):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.release_version = '4.0.0'
        self._use_real_response_helpers()
        self.control._timeout = 0
        pending = []

        def withhold_local(message, request_id, callback):
            if 'FROM system.peers' in message.query:
                callback(InvalidRequest('Invalid peers projection'))
            else:
                pending.append((message, callback))

        self.connection.send_msg.side_effect = withhold_local
        try:
            with pytest.raises(OperationTimedOut):
                self.control._refresh_node_list_and_token_map(self.connection)
            assert self.connection.send_msg.call_count == 2
            assert not self.connection.is_defunct
            assert '_local_port_columns_supported' not in vars(self.connection)
        finally:
            for message, callback in pending:
                callback(self._local_response(message))
        assert self.connection.in_flight == 0

    @pytest.mark.parametrize('error', [OperationTimedOut(),
                                     ConnectionException('connection lost')])
    def test_port_query_failure_closes_candidate_connection(self, error):
        self.local_row['release_version'] = '4.0.0'
        self.connection.wait_for_response.side_effect = error

        with pytest.raises(type(error)):
            self.control._try_connect(self.connection.endpoint)

        assert self.connection.is_closed


class FakeTime(object):

    def __init__(self):
        self.clock = 0

    def time(self):
        return self.clock

    def sleep(self, amount):
        self.clock += amount


class ControlConnectionTest(unittest.TestCase):

    _matching_schema_preloaded_results = _node_meta_results(
        local_results=(["rpc_address", "schema_version", "cluster_name", "data_center", "rack", "partitioner", "release_version", "tokens", "host_id", "listen_address"],
                       [["192.168.1.0", "a", "foocluster", "dc1", "rack1", "Murmur3Partitioner", "2.2.0", ["0", "100", "200"], HOST_ID_1, "192.168.1.0"]]),
        peer_results=(["rpc_address", "peer", "schema_version", "data_center", "rack", "tokens", "host_id"],
                      [["192.168.1.1", "10.0.0.1", "a", "dc1", "rack1", ["1", "101", "201"], HOST_ID_2],
                       ["192.168.1.2", "10.0.0.2", "a", "dc1", "rack1", ["2", "102", "202"], HOST_ID_3]]))

    _nonmatching_schema_preloaded_results = _node_meta_results(
        local_results=(["rpc_address", "schema_version", "cluster_name", "data_center", "rack", "partitioner", "release_version", "tokens", "host_id", "listen_address"],
                       [["192.168.1.0", "a", "foocluster", "dc1", "rack1", "Murmur3Partitioner", "2.2.0", ["0", "100", "200"], HOST_ID_1, "192.168.1.0"]]),
        peer_results=(["rpc_address", "peer", "schema_version", "data_center", "rack", "tokens", "host_id"],
                      [["192.168.1.1", "10.0.0.1", "a", "dc1", "rack1", ["1", "101", "201"], HOST_ID_2],
                       ["192.168.1.2", "10.0.0.2", "b", "dc1", "rack1", ["2", "102", "202"], HOST_ID_3]]))

    def setUp(self):
        self.cluster = MockCluster()
        self.connection = MockConnection()
        self.time = FakeTime()

        self.control_connection = ControlConnection(self.cluster, 1, 0, 0, 0)
        self.control_connection._connection = self.connection
        self.control_connection._time = self.time
        self.cluster.control_connection = self.control_connection

    def _route_change(self):
        self.cluster._client_routes_handler = Mock()
        self.control_connection._signal_error = Mock()
        self.control_connection._handle_client_routes_change({
            "change_type": "UPDATE_NODES",
            "connection_ids": ["proxy"],
            "host_ids": [str(HOST_ID_1)],
        })

    def _run_route_refresh(self):
        args = self.cluster.scheduler.schedule_unique.call_args.args
        args[1](*args[2:])

    def test_route_change_before_control_connection_is_installed(self):
        self.control_connection._connection = None
        self._route_change()
        self._run_route_refresh()
        handler = self.cluster._client_routes_handler
        handler.handle_client_routes_change.assert_not_called()
        self.control_connection._signal_error.assert_not_called()

        # Installing the connection schedules the retained event once.
        self.cluster.scheduler.schedule_unique.reset_mock()
        self.control_connection._set_new_connection(self.connection)
        self.cluster.scheduler.schedule_unique.assert_called_once()
        self._run_route_refresh()
        handler.handle_client_routes_change.assert_called_once_with(
            self.connection, 1, ANY, ("proxy",), (str(HOST_ID_1),))
        self.control_connection._signal_error.assert_not_called()

    def test_route_refresh_uses_connection_current_at_dispatch(self):
        self._route_change()
        replacement = MockConnection()
        self.control_connection._connection = replacement
        self._run_route_refresh()
        handler = self.cluster._client_routes_handler
        handler.handle_client_routes_change.assert_called_once_with(
            replacement, 1, ANY, ("proxy",), (str(HOST_ID_1),))

    def test_route_refresh_recovers_failed_installed_connection(self):
        """Retain events and recover without relying on heartbeats."""
        self.control_connection.reconnect = Mock()
        for state in ("is_closed", "is_defunct"):
            with self.subTest(state=state):
                self.connection = MockConnection()
                self.control_connection._connection = self.connection
                setattr(self.connection, state, True)
                self.control_connection.reconnect.reset_mock()
                self._route_change()
                self._run_route_refresh()
                handler = self.cluster._client_routes_handler
                handler.handle_client_routes_change.assert_not_called()
                self.control_connection.reconnect.assert_called_once_with()
                self.control_connection._signal_error.assert_not_called()
                self.cluster.scheduler.schedule_unique.reset_mock()
                replacement = MockConnection()
                self.control_connection._set_new_connection(replacement)
                self.cluster.scheduler.schedule_unique.assert_called_once()
                self._run_route_refresh()
                handler.handle_client_routes_change.assert_called_once_with(
                    replacement, 1, ANY, ("proxy",), (str(HOST_ID_1),))

    def test_route_refresh_parks_after_reconnection_exhaustion(self):
        self.connection.is_defunct = True
        self.control_connection._reconnection_exhausted_connection = \
            self.connection
        self.control_connection.reconnect = Mock()
        self._route_change()
        self._run_route_refresh()
        self.control_connection.reconnect.assert_not_called()
        # No timer is needed while a finite retry policy is exhausted.
        self.assertEqual(
            self.cluster.scheduler.schedule_unique.call_count, 1)
        handler = self.cluster._client_routes_handler
        handler.handle_client_routes_change.assert_not_called()
        self.cluster.scheduler.schedule_unique.reset_mock()
        self.control_connection._set_new_connection(MockConnection())
        self.cluster.scheduler.schedule_unique.assert_called_once()
        self._run_route_refresh()
        handler.handle_client_routes_change.assert_called_once()

    def test_route_refresh_deduplicates_parked_events(self):
        self.control_connection._connection = None
        self._route_change()
        self._run_route_refresh()
        self._run_route_refresh()
        self.cluster.scheduler.schedule_unique.reset_mock()
        self.control_connection._set_new_connection(self.connection)
        self.cluster.scheduler.schedule_unique.assert_called_once()

    def test_route_refresh_discards_parked_events_after_shutdown(self):
        self.control_connection._connection = None
        self._route_change()
        self._run_route_refresh()
        self.control_connection.shutdown()
        self.cluster.scheduler.schedule_unique.reset_mock()
        replacement = MockConnection()
        self.control_connection._set_new_connection(replacement)
        self.assertTrue(replacement.is_closed)
        self.cluster.scheduler.schedule_unique.assert_not_called()
        self.assertFalse(
            self.control_connection._pending_client_routes_refreshes)

    def test_route_refresh_stops_after_shutdown(self):
        self._route_change()
        args = self.cluster.scheduler.schedule_unique.call_args.args
        self.control_connection._is_shutdown = True
        self.cluster.scheduler.schedule_unique.reset_mock()
        args[1](*args[2:])
        self.cluster.scheduler.schedule_unique.assert_not_called()
        handler = self.cluster._client_routes_handler
        handler.handle_client_routes_change.assert_not_called()
        self.control_connection._signal_error.assert_not_called()

    def test_route_refresh_signals_query_failure(self):
        self._route_change()
        handler = self.cluster._client_routes_handler
        handler.handle_client_routes_change.side_effect = RuntimeError()
        self._run_route_refresh()
        self.control_connection._signal_error.assert_called_once_with()

    def _forget_local_host(self):
        endpoint = DefaultEndPoint('192.168.1.0')
        self.cluster.metadata._host_id_by_endpoint.pop(endpoint)
        self.cluster.metadata.hosts.pop(HOST_ID_1)

    def _discover_local_host_over_unix(self):
        maintenance_endpoint = UnixSocketEndPoint('/tmp/maintenance.sock')
        self._forget_local_host()
        self.connection.endpoint = maintenance_endpoint
        self.connection.original_endpoint = maintenance_endpoint
        self.control_connection.refresh_node_list_and_token_map()
        local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        local_host.set_up()
        return maintenance_endpoint, local_host

    def _refresh_control_connection_over_network(self):
        self.connection.endpoint = DefaultEndPoint('192.168.1.0')
        self.connection.original_endpoint = self.connection.endpoint
        self.control_connection.refresh_node_list_and_token_map()

    def _use_cluster_down_handling(
            self, sessions=(),
            fallback=ControlConnectionQueryFallback.Disabled):
        self.cluster.sessions = list(sessions)
        self.cluster._discount_down_events = True
        self.cluster.allow_control_connection_query_fallback = fallback
        self.cluster.profile_manager = Mock()
        self.cluster.profile_manager.distance.return_value = \
            HostDistance.LOCAL
        # The real method reports whether the executor accepted the work.
        self.cluster.on_down_potentially_blocking = Mock(return_value=True)
        self.cluster._restart_reconnector = Mock(return_value=True)
        self.cluster.on_down = Cluster.on_down.__get__(self.cluster)
        self.cluster.signal_connection_failure = \
            Cluster.signal_connection_failure.__get__(self.cluster)

    def _discount_down_for(self, host):
        """Model a session pool that keeps ``host`` up despite a conviction."""
        session = Mock()
        session.get_pool_state.return_value = {host: {'open_count': 1}}
        self._use_cluster_down_handling([session])
        return session

    def test_wait_for_schema_agreement(self):
        """
        Basic test with all schema versions agreeing
        """
        assert self.control_connection._wait_for_schema_agreement()
        # the control connection should not have slept at all
        assert self.time.clock == 0

    @patch('cassandra.cluster.warn')
    def test_wait_for_schema_agreement_warns_about_deprecation(self, mocked_warn):
        assert self.control_connection.wait_for_schema_agreement()

        mocked_warn.assert_called_once()
        warning_args, warning_kwargs = mocked_warn.call_args
        assert 'ControlConnection.wait_for_schema_agreement is deprecated' in str(warning_args[0])
        assert 'Use Session.wait_for_schema_agreement instead.' in str(warning_args[0])
        assert warning_args[1] is DeprecationWarning
        assert warning_kwargs['stacklevel'] == 2

    def test_wait_for_schema_agreement_uses_preloaded_results_if_given(self):
        """
        wait_for_schema_agreement uses preloaded results if given for shared table queries
        """
        preloaded_results = self._matching_schema_preloaded_results
        assert self.control_connection._wait_for_schema_agreement(preloaded_results=preloaded_results)
        # the control connection should not have slept at all
        assert self.time.clock == 0
        # the connection should not have made any queries if given preloaded results
        assert self.connection.wait_for_responses.call_count == 0

    def test_wait_for_schema_agreement_falls_back_to_querying_if_schemas_dont_match_preloaded_result(self):
        """
        wait_for_schema_agreement requery if schema does not match using preloaded results
        """
        preloaded_results = self._nonmatching_schema_preloaded_results
        assert self.control_connection._wait_for_schema_agreement(preloaded_results=preloaded_results)
        # the control connection should not have slept at all
        assert self.time.clock == 0
        assert self.connection.wait_for_responses.call_count == 1

    def test_wait_for_schema_agreement_fails(self):
        """
        Make sure the control connection sleeps and retries
        """
        # change the schema version on one node
        self.connection.peer_results[1][1][2] = 'b'
        assert not self.control_connection._wait_for_schema_agreement()
        # the control connection should have slept until it hit the limit
        assert self.time.clock >= self.cluster.max_schema_agreement_wait

    def test_schema_agreement_caps_retry_sleep_by_remaining_budget(self):
        control = self.control_connection
        self.cluster.max_schema_agreement_wait = 0.1
        self.connection.peer_results[1][1][2] = 'b'
        responses = self.connection.wait_for_responses.return_value
        get_mismatches = control._get_schema_mismatches

        for query_duration, evaluation_duration, expected_sleep in (
                (0, 0, 0.1), (0.09, 0, 0.01), (0, 0.09, 0.01),
                (0.1, 0, None), (0.15, 0, None), (0, 0.1, None)):
            with self.subTest(query_duration=query_duration,
                              evaluation_duration=evaluation_duration):
                clock = FakeTime()
                control._time = clock
                self.connection.wait_for_responses.reset_mock()

                def query(*args, **kwargs):
                    clock.clock += query_duration
                    return responses

                def evaluate(*args):
                    clock.clock += evaluation_duration
                    return get_mismatches(*args)

                self.connection.wait_for_responses.side_effect = query
                with (
                    patch.object(clock, 'sleep', wraps=clock.sleep) as sleep,
                    patch.object(control, '_get_schema_mismatches',
                                 side_effect=evaluate),
                ):
                    assert not control._wait_for_schema_agreement()

                self.connection.wait_for_responses.assert_called_once()
                query_args = self.connection.wait_for_responses.call_args
                assert query_args.kwargs['timeout'] == 0.1
                if expected_sleep is None:
                    sleep.assert_not_called()
                else:
                    sleep.assert_called_once()
                    assert sleep.call_args.args[0] == pytest.approx(
                        expected_sleep)
                assert clock.clock == pytest.approx(
                    max(0.1, query_duration + evaluation_duration))

    def test_wait_for_schema_agreement_preserves_retry_interval(self):
        self.connection.peer_results[1][1][2] = 'b'
        responses = self.connection.wait_for_responses.return_value

        def query(*args, **kwargs):
            if self.connection.wait_for_responses.call_count == 2:
                self.connection.peer_results[1][1][2] = 'a'
            return responses

        self.connection.wait_for_responses.side_effect = query
        with patch.object(self.time, 'sleep', wraps=self.time.sleep) as sleep:
            agreed = self.control_connection._wait_for_schema_agreement(
                wait_time=1)
            assert agreed

        assert self.connection.wait_for_responses.call_count == 2
        sleep.assert_called_once_with(0.2)
        assert self.time.clock == 0.2

    def test_wait_for_schema_agreement_uses_explicit_wait_budget(self):
        self.cluster.max_schema_agreement_wait = 0.05
        self.connection.peer_results[1][1][2] = 'b'

        with patch.object(self.time, 'sleep', wraps=self.time.sleep) as sleep:
            agreed = self.control_connection._wait_for_schema_agreement(
                wait_time=0.1)
            assert not agreed

        sleep.assert_called_once_with(0.1)
        assert self.time.clock == 0.1

    def test_wait_for_schema_agreement_skips_nonpositive_wait_budget(self):
        for wait_time in (0, -1):
            with self.subTest(wait_time=wait_time):
                agreed = self.control_connection._wait_for_schema_agreement(
                    wait_time=wait_time)
                assert agreed

        self.connection.wait_for_responses.assert_not_called()
        assert self.time.clock == 0

    def test_wait_for_schema_agreement_skipping(self):
        """
        If rpc_address or schema_version isn't set, the host should be skipped
        """
        # an entry with no schema_version
        self.connection.peer_results[1].append(
            ["192.168.1.3", "10.0.0.3", None, "dc1", "rack1", ["3", "103", "203"]]
        )
        # an entry with a different schema_version and no rpc_address
        self.connection.peer_results[1].append(
            [None, None, "b", "dc1", "rack1", ["4", "104", "204"]]
        )

        # change the schema version on one of the existing entries
        self.connection.peer_results[1][1][3] = 'c'
        self.cluster.metadata.get_host(DefaultEndPoint('192.168.1.1')).is_up = False

        assert self.control_connection._wait_for_schema_agreement()
        assert self.time.clock == 0

    def test_wait_for_schema_agreement_rpc_lookup(self):
        """
        If the rpc_address is 0.0.0.0, the "peer" column should be used instead.
        """
        self.connection.peer_results[1].append(
            ["0.0.0.0", PEER_IP, "b", "dc1", "rack1", ["3", "103", "203"], HOST_ID_6]
        )
        host = Host(DefaultEndPoint("0.0.0.0"), SimpleConvictionPolicy, host_id=HOST_ID_6)
        self.cluster.metadata.hosts[host.host_id] = host
        self.cluster.metadata._host_id_by_endpoint[DefaultEndPoint(PEER_IP)] = host.host_id
        host.is_up = False

        # even though the new host has a different schema version, it's
        # marked as down, so the control connection shouldn't care
        assert self.control_connection._wait_for_schema_agreement()
        assert self.time.clock == 0

        # but once we mark it up, the control connection will care
        host.is_up = True
        assert not self.control_connection._wait_for_schema_agreement()
        assert self.time.clock >= self.cluster.max_schema_agreement_wait

    def test_schema_versions_do_not_attribute_old_host_id_to_reused_endpoint(self):
        self.connection.peer_results[1][0][2] = 'different-version'
        self.connection.peer_results[1][0][-1] = HOST_ID_4
        peer_result, local_result = _node_meta_results(
            self.connection.local_results, self.connection.peer_results)

        assert self.control_connection._get_schema_mismatches(
            peer_result, local_result, self.connection.endpoint) is None


    def _schema_fallback_session(self):
        host = self.cluster.metadata.get_host(self.connection.endpoint)
        session = new_session_with_pool_state({host: Mock(is_shutdown=False)})
        session.cluster = self.cluster
        session.is_shutdown = False
        session._row_factory = Mock(side_effect=AssertionError("User row factory used"))
        self.cluster.sessions = [session]
        self.control_connection._connection = None
        self.control_connection._set_new_connection(self.connection)
        return host, session

    def test_schema_agreement_connection_loss_without_pool_is_soft_failure(self):
        for state in ("missing", "closed", "defunct", "broken", "busy"):
            with self.subTest(state=state):
                self.setUp()
                if state == "missing":
                    self.control_connection._connection = None
                elif state in ("closed", "defunct"):
                    setattr(self.connection, "is_" + state, True)
                else:
                    error = ConnectionShutdown if state == "broken" else ConnectionBusy
                    self.connection.wait_for_responses.side_effect = error("unavailable")
                assert self.control_connection._wait_for_schema_agreement() is False

    @patch('cassandra.cluster.ResponseFuture')
    def test_schema_agreement_uses_same_host_session_after_connection_loss(self, future):
        for state in ("missing", "closed", "defunct", "broken", "busy"):
            with self.subTest(state=state):
                self.setUp()
                host, session = self._schema_fallback_session()
                if state == "missing":
                    self.control_connection._connection = None
                elif state in ("closed", "defunct"):
                    setattr(self.connection, "is_" + state, True)
                else:
                    error = ConnectionShutdown if state == "broken" else ConnectionBusy
                    self.connection.wait_for_responses.side_effect = error("unavailable")
                future.reset_mock()
                peers, local = _node_meta_results(self.connection.local_results, self.connection.peer_results)
                future.side_effect = [Mock(**{'result.return_value.one.return_value': peers}),
                                      Mock(**{'result.return_value.one.return_value': local})]
                assert self.control_connection._wait_for_schema_agreement() is True
                assert future.call_count == 2
                for args, kwargs in future.call_args_list:
                    assert args[0] is session
                    assert kwargs['host'] is host
                    assert args[1].consistency_level == 1
                    assert args[1].fetch_size is None
                    # Raw metadata must not use the application's row factory.
                    raw = kwargs['row_factory'](['schema_version'], [('a',)])
                    assert raw[0].parsed_rows == [('a',)]
                session.row_factory.assert_not_called()

    @patch('cassandra.cluster.ResponseFuture')
    def test_schema_agreement_does_not_use_another_hosts_pool(self, future):
        host, session = self._schema_fallback_session()
        other = self.cluster.metadata.get_host(DefaultEndPoint('192.168.1.1'))
        session._pools = {other: Mock(is_shutdown=False)}
        self.connection.is_closed = True
        assert self.control_connection._wait_for_schema_agreement() is False
        future.assert_not_called()

    @patch('cassandra.cluster.ResponseFuture')
    def test_schema_agreement_does_not_use_replaced_host_at_same_endpoint(self, future):
        host, session = self._schema_fallback_session()
        replacement = Host(host.endpoint, SimpleConvictionPolicy, host_id=HOST_ID_4)
        self.cluster.metadata.remove_host(host)
        self.cluster.metadata.add_or_return_host(replacement)
        session._pools = {replacement: Mock(is_shutdown=False)}
        self.control_connection._connection = None
        assert self.control_connection._wait_for_schema_agreement() is False
        future.assert_not_called()

    @patch('cassandra.cluster.ResponseFuture')
    def test_schema_agreement_fallback_shares_remaining_timeout(self, future):
        self._schema_fallback_session()
        peers, local = _node_meta_results(self.connection.local_results, self.connection.peer_results)
        def fail_control(*args, **kwargs):
            self.time.sleep(0.4)
            raise ConnectionShutdown("lost")
        self.connection.wait_for_responses.side_effect = fail_control
        def response(*args, **kwargs):
            result = peers if future.call_count == 1 else local
            f = Mock()
            def finish():
                self.time.sleep(0.2)
                return Mock(**{'one.return_value': result})
            f.result.side_effect = finish
            return f
        future.side_effect = response
        assert self.control_connection._wait_for_schema_agreement(wait_time=1) is True
        assert [call.args[3] for call in future.call_args_list] == pytest.approx([0.6, 0.4])

    def _schema_fallback_transport(self):
        from cassandra.cluster import ResponseFuture
        original_result = ResponseFuture.result

        def bounded_result(future):
            assert future._event.wait(1), "schema future was not completed"
            return original_result(future)

        for fixture_patch in (patch('cassandra.cluster.time', self.time),
                              patch.object(ResponseFuture, 'result', bounded_result)):
            fixture_patch.start()
            self.addCleanup(fixture_patch.stop)
        host, session = self._schema_fallback_session()
        self.cluster._default_load_balancing_policy = RoundRobinPolicy()
        self.cluster.connection_class = Mock()
        pool, connection = new_owned_pool(host)
        connection.features.tablets_routing_v1 = False
        connection.features.tablets_routing_v2 = False
        session._pools = {host: pool}
        self.connection.is_closed = True
        return host, pool, connection

    def test_schema_agreement_real_future_uses_raw_rows_and_bounded_borrow(self):
        host, pool, connection = self._schema_fallback_transport()
        peers, local = _node_meta_results(self.connection.local_results, self.connection.peer_results)
        for result in (peers, local):
            result.column_types = []
        def send(message, request_id, cb, **kwargs):
            cb(local if 'system.local' in message.query else peers)
            return 128
        connection.send_msg.side_effect = send
        assert self.control_connection._wait_for_schema_agreement(wait_time=0.05) is True
        assert pool.borrow_connection.call_count == 2
        assert all(0 < c.kwargs['timeout'] <= 0.05 for c in pool.borrow_connection.call_args_list)
        assert connection.in_flight == 0
        assert pool.return_connection.call_count == 2
        assert not connection.orphaned_request_ids

    def test_schema_agreement_releases_borrow_when_host_replaced_during_acquisition(self):
        host, pool, connection = self._schema_fallback_transport()
        borrow = pool.borrow_connection.side_effect
        def replace(**kwargs):
            self.cluster.metadata.remove_host(host)
            self.cluster.metadata.add_or_return_host(
                Host(host.endpoint, SimpleConvictionPolicy, host_id=HOST_ID_4))
            return borrow(**kwargs)
        pool.borrow_connection.side_effect = replace
        assert self.control_connection._wait_for_schema_agreement() is False
        connection.send_msg.assert_not_called()
        pool.return_connection.assert_called_once_with(connection)
        assert connection.in_flight == 0
        assert list(connection.request_ids) == [1]
        self.cluster.connection_class.create_timer.return_value.cancel.assert_called_once()

    def test_schema_agreement_future_timeout_keeps_stream_orphaned(self):
        host, pool, connection = self._schema_fallback_transport()
        def send(message, request_id, cb, **kwargs):
            connection._requests[request_id] = (cb, kwargs['decoder'], kwargs['result_metadata'])
            cb.func.__self__._on_timeout()
            return 128
        connection.send_msg.side_effect = send
        assert self.control_connection._wait_for_schema_agreement() is False
        pool.return_connection.assert_called_once_with(connection, stream_was_orphaned=True)
        assert connection.in_flight == 1
        assert connection.orphaned_request_ids == {1}
        assert not connection.request_ids
        assert not connection._requests

    def test_schema_agreement_future_send_failure_returns_stream(self):
        host, pool, connection = self._schema_fallback_transport()
        connection.send_msg.side_effect = RuntimeError('encoding failed')
        assert self.control_connection._wait_for_schema_agreement() is False
        pool.return_connection.assert_called_once_with(connection)
        assert connection.in_flight == 0
        assert not connection.orphaned_request_ids
        assert list(connection.request_ids) == [1]

    def test_schema_agreement_preserves_default_future_borrow_timeout(self):
        from cassandra.cluster import ResponseFuture
        from cassandra.protocol import QueryMessage
        host, pool, connection = self._schema_fallback_transport()
        session = self.cluster.sessions[0]
        future = ResponseFuture(session, QueryMessage('SELECT now() FROM system.local', 1), None, 0.05, host=host)
        assert future._query(host) == 1
        assert pool.borrow_connection.call_args.kwargs['timeout'] == 2.0
        future._cancel_timer()

    @patch('cassandra.cluster.ResponseFuture')
    def test_schema_agreement_missing_connection_preserves_dse_peers_projection(self, future):
        host, session = self._schema_fallback_session()
        host.dse_version = '6.0.0'
        self.control_connection._uses_peers_v2 = False
        self.control_connection._connection = None
        peers, local = _node_meta_results(self.connection.local_results, self.connection.peer_results)
        future.side_effect = [Mock(**{'result.return_value.one.return_value': peers}),
                              Mock(**{'result.return_value.one.return_value': local})]
        assert self.control_connection._wait_for_schema_agreement() is True
        assert 'native_transport_address' in future.call_args_list[0].args[1].query

    def test_schema_agreement_missing_connection_preserves_skip_and_shutdown(self):
        self.control_connection._connection = None
        assert self.control_connection._wait_for_schema_agreement(wait_time=0) is True
        self.control_connection._is_shutdown = True
        assert self.control_connection._wait_for_schema_agreement() is None

    @patch('cassandra.cluster.ResponseFuture')
    def test_schema_agreement_snapshots_connection_and_host_together(self, future):
        self._schema_fallback_session()
        replacement = MockConnection()
        replacement.endpoint = DefaultEndPoint('192.168.1.1')
        replacement.original_endpoint = replacement.endpoint
        replacement.is_closed = True
        lookup_started, release_lookup = Event(), Event()
        snapshot_started, wait_finished = Event(), Event()
        results, errors = [], []
        original_lock = self.control_connection._lock

        class ObservedLock:
            def __enter__(self):
                if lookup_started.is_set():
                    snapshot_started.set()
                return original_lock.__enter__()

            def __exit__(self, *args):
                return original_lock.__exit__(*args)

        original_lookup = self.control_connection._get_host_for_connection
        peers, local = _node_meta_results(
            self.connection.local_results, self.connection.peer_results)
        future.side_effect = [
            Mock(**{'result.return_value.one.return_value': peers}),
            Mock(**{'result.return_value.one.return_value': local})]

        def lookup(connection):
            if connection is replacement:
                lookup_started.set()
                if not release_lookup.wait(2):
                    raise AssertionError('Host publication was not released')
            return original_lookup(connection)

        def install():
            try:
                self.control_connection._set_new_connection(replacement)
            except Exception as exc:
                errors.append(exc)

        def check():
            try:
                results.append(self.control_connection._wait_for_schema_agreement())
            except Exception as exc:
                errors.append(exc)
            finally:
                wait_finished.set()

        setter, waiter = Thread(target=install), Thread(target=check)
        with patch.object(self.control_connection, '_lock', ObservedLock()), \
                patch.object(self.control_connection, '_get_host_for_connection',
                             side_effect=lookup):
            try:
                setter.start()
                assert lookup_started.wait(1)
                assert self.control_connection._connection is replacement
                waiter.start()
                assert snapshot_started.wait(1)
                assert not wait_finished.is_set()
            finally:
                release_lookup.set()
                setter.join(1)
                if waiter.ident is not None:
                    waiter.join(1)
        assert not setter.is_alive()
        assert not waiter.is_alive()
        assert not errors
        # The new host has no session pool; the previous host's pool is unsafe.
        assert results == [False]
        future.assert_not_called()

    @patch('cassandra.cluster.ResponseFuture')
    def test_schema_agreement_shutdown_during_local_fallback_aborts(self, future):
        self._schema_fallback_session()
        self.connection.is_closed = True
        peers, local = _node_meta_results(
            self.connection.local_results, self.connection.peer_results)
        peers_future = Mock(**{'result.return_value.one.return_value': peers})
        local_future = Mock()
        def finish_local():
            self.control_connection._is_shutdown = True
            return Mock(**{'one.return_value': local})
        local_future.result.side_effect = finish_local
        future.side_effect = [peers_future, local_future]
        assert self.control_connection._wait_for_schema_agreement() is None
        assert future.call_count == 2

    def test_wait_for_schema_agreement_none_timeout(self):
        """
        When control_connection_timeout is None, wait_for_schema_agreement
        should not raise a TypeError on the min() call.
        """
        cc = ControlConnection(self.cluster, timeout=None,
                               schema_event_refresh_window=0,
                               topology_event_refresh_window=0,
                               status_event_refresh_window=0)
        cc._connection = self.connection
        cc._time = self.time
        assert cc._wait_for_schema_agreement()

    def test_refresh_nodes_and_tokens(self):
        self.control_connection.refresh_node_list_and_token_map()
        meta = self.cluster.metadata
        assert meta.partitioner == 'Murmur3Partitioner'
        assert meta.cluster_name == 'foocluster'

        # check token map
        assert sorted(meta.all_hosts()) == sorted(meta.token_map.keys())
        for token_list in meta.token_map.values():
            assert 3 == len(token_list)

        # check datacenter/rack
        for host in meta.all_hosts():
            assert host.datacenter == "dc1"
            assert host.rack == "rack1"

        assert self.connection.wait_for_responses.call_count == 1

    def test_refresh_moves_endpoint_chain_in_one_batch(self):
        metadata = self.cluster.metadata
        old_2 = metadata.get_host_by_host_id(HOST_ID_2)
        old_3 = metadata.get_host_by_host_id(HOST_ID_3)
        self.connection.peer_results[1][0][0] = '192.168.1.2'
        self.connection.peer_results[1][1][0] = '192.168.1.3'
        self.connection.wait_for_responses.return_value = _node_meta_results(
            self.connection.local_results, self.connection.peer_results)

        self.control_connection.refresh_node_list_and_token_map()

        new_2 = metadata.get_host_by_host_id(HOST_ID_2)
        new_3 = metadata.get_host_by_host_id(HOST_ID_3)
        assert new_2 is not old_2 and new_3 is not old_3
        assert metadata.get_host(DefaultEndPoint('192.168.1.1')) is None
        assert metadata.get_host(DefaultEndPoint('192.168.1.2')) is new_2
        assert metadata.get_host(DefaultEndPoint('192.168.1.3')) is new_3
        assert old_2._is_removed and old_3._is_removed
        assert set(metadata.token_map) == set(metadata.all_hosts())

    def test_refresh_swaps_endpoints_in_one_batch(self):
        metadata = self.cluster.metadata
        old_2 = metadata.get_host_by_host_id(HOST_ID_2)
        old_3 = metadata.get_host_by_host_id(HOST_ID_3)
        self.connection.peer_results[1][0][0] = '192.168.1.2'
        self.connection.peer_results[1][1][0] = '192.168.1.1'
        self.connection.wait_for_responses.return_value = _node_meta_results(
            self.connection.local_results, self.connection.peer_results)

        self.control_connection.refresh_node_list_and_token_map()

        new_2 = metadata.get_host_by_host_id(HOST_ID_2)
        new_3 = metadata.get_host_by_host_id(HOST_ID_3)
        assert new_2 is not old_2 and new_3 is not old_3
        assert metadata.get_host(old_2.endpoint) is new_3
        assert metadata.get_host(old_3.endpoint) is new_2
        assert old_2._is_removed and old_3._is_removed
        assert set(metadata.token_map) == set(metadata.all_hosts())

    def test_refresh_sets_local_listen_address_when_rpc_address_changes(self):
        self.connection.local_results[1][0][0] = '192.168.1.4'

        self.control_connection.refresh_node_list_and_token_map()

        local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        assert local_host.endpoint == DefaultEndPoint('192.168.1.4')
        assert local_host.listen_address == '192.168.1.0'

    def test_refresh_sets_local_addresses_without_token_metadata(self):
        self.control_connection._token_meta_enabled = False
        self.connection.local_results[0].append('broadcast_address')
        self.connection.local_results[1][0].append('10.0.0.1')

        for results in (self.connection.local_results, self.connection.peer_results):
            tokens_index = results[0].index('tokens')
            results[0].pop(tokens_index)
            for row in results[1]:
                row.pop(tokens_index)
        self.control_connection.refresh_node_list_and_token_map()

        local_query = self.connection.wait_for_responses.call_args[0][1]
        local_projection = local_query.query.split(" FROM system.local", 1)[0]
        assert 'listen_address' in local_projection
        assert 'broadcast_address' in local_projection
        assert 'tokens' not in local_projection
        local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        assert local_host.listen_address == '192.168.1.0'
        assert local_host.broadcast_address == '10.0.0.1'

    def test_refresh_uses_control_endpoint_for_local_unix_host(self):
        maintenance_endpoint = UnixSocketEndPoint('/tmp/maintenance.sock')
        self._forget_local_host()
        self.connection.endpoint = maintenance_endpoint
        self.connection.original_endpoint = maintenance_endpoint

        self.control_connection.refresh_node_list_and_token_map()

        local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        assert local_host.endpoint == maintenance_endpoint
        assert local_host.broadcast_rpc_address == '192.168.1.0'
        peer_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        assert peer_host.endpoint == DefaultEndPoint('192.168.1.1')
        assert sorted([local_host, peer_host]) == \
            sorted([peer_host, local_host])

    def test_refresh_checks_unix_local_advertised_endpoint_for_duplicates(self):
        self._forget_local_host()
        self.connection.endpoint = UnixSocketEndPoint('/tmp/maintenance.sock')
        self.connection.original_endpoint = \
            UnixSocketEndPoint('/tmp/maintenance.sock')
        self.connection.peer_results[1].append([
            '192.168.1.0', '10.0.0.4', 'a', 'dc1', 'rack1',
            ['4', '104', '204'], HOST_ID_4])

        self.control_connection.refresh_node_list_and_token_map()

        assert self.cluster.metadata.get_host_by_host_id(HOST_ID_4) is None

    def test_refresh_preserves_known_unix_endpoint_when_host_becomes_peer(self):
        maintenance_endpoint = UnixSocketEndPoint('/tmp/maintenance.sock')
        self._forget_local_host()
        self.connection.endpoint = maintenance_endpoint
        self.connection.original_endpoint = maintenance_endpoint
        self.control_connection.refresh_node_list_and_token_map()

        local_results = (
            self.connection.local_results[0],
            [['192.168.1.1', 'a', 'foocluster', 'dc1', 'rack1',
              'Murmur3Partitioner', '2.2.0', ['1', '101', '201'],
              HOST_ID_2, '192.168.1.1']])
        peer_results = (
            self.connection.peer_results[0],
            [['192.168.1.0', '10.0.0.1', 'a', 'dc1', 'rack1',
              ['0', '100', '200'], HOST_ID_1],
             ['192.168.1.2', '10.0.0.2', 'a', 'dc1', 'rack1',
              ['2', '102', '202'], HOST_ID_3]])
        self.connection.endpoint = DefaultEndPoint('192.168.1.1')
        self.connection.original_endpoint = self.connection.endpoint

        self.control_connection._refresh_node_list_and_token_map(
            self.connection,
            preloaded_results=_node_meta_results(local_results, peer_results))

        local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        assert local_host.endpoint == maintenance_endpoint

        peer_results[1][0][2] = 'b'
        peers_response, local_response = _node_meta_results(
            local_results, peer_results)
        mismatches = self.control_connection._get_schema_mismatches(
            peers_response, local_response, self.connection.endpoint)
        assert maintenance_endpoint in mismatches['b']

    def test_refresh_releases_unix_endpoint_reused_by_new_local_host(self):
        maintenance_endpoint = UnixSocketEndPoint('/tmp/maintenance.sock')
        self._forget_local_host()
        self.connection.endpoint = maintenance_endpoint
        self.connection.original_endpoint = maintenance_endpoint
        self.control_connection.refresh_node_list_and_token_map()
        old_local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)

        self.connection.local_results[1][0][0] = '192.168.1.3'
        self.connection.local_results[1][0][8] = HOST_ID_4
        self.connection.peer_results[1].append([
            '192.168.1.0', '10.0.0.1', 'a', 'dc1', 'rack1',
            ['0', '100', '200'], HOST_ID_1])
        self.connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                self.connection.local_results, self.connection.peer_results))

        self.control_connection.refresh_node_list_and_token_map()

        moved_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        assert moved_host is not old_local_host
        assert moved_host.endpoint == DefaultEndPoint('192.168.1.0')
        assert self.cluster.metadata.get_host(moved_host.endpoint) is moved_host
        new_local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_4)
        assert new_local_host.endpoint == maintenance_endpoint
        assert self.cluster.metadata.get_host(maintenance_endpoint) is new_local_host

    def test_refresh_uses_factory_for_local_network_host(self):
        self.connection.original_endpoint = DefaultEndPoint('proxy', 9999)

        self.control_connection.refresh_node_list_and_token_map()

        local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        assert local_host.endpoint == DefaultEndPoint('192.168.1.0')

    def test_schema_query_uses_shard_aware_connection_original_endpoint(self):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        self.connection.endpoint = DefaultEndPoint('192.168.1.0', 19042)
        self.connection.original_endpoint = host.endpoint
        self.control_connection._uses_peers_v2 = False

        query = self.control_connection._get_peers_query(
            self.control_connection.PeersQueryType.PEERS_SCHEMA,
            self.connection)

        assert query == self.control_connection._SELECT_SCHEMA_PEERS_TEMPLATE \
            .format(nt_col_name='rpc_address')

    def test_defunct_tcp_control_reconnects_when_open_pool_discounts_down(self):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.set_up()
        session = Mock()
        session.get_pool_state.return_value = {
            host: {'open_count': 1}}
        self._use_cluster_down_handling([session])
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        assert host.is_up is True
        self.cluster.on_down_potentially_blocking.assert_not_called()
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_defunct_control_reconnects_when_conviction_is_rejected(self):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.set_up()
        self._use_cluster_down_handling()
        self.connection.is_defunct = True
        self.connection.last_error = OperationTimedOut()
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        assert host.is_up is True
        self.cluster.on_down_potentially_blocking.assert_not_called()
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_defunct_control_reconnects_when_host_is_already_down(self):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.set_down()
        self._use_cluster_down_handling()
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        self.cluster.on_down_potentially_blocking.assert_not_called()
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_defunct_control_reconnects_when_host_reconnector_is_active(self):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.set_down()
        host.get_and_set_reconnection_handler(Mock())
        self._use_cluster_down_handling()
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        assert host.is_up is False
        self.cluster.on_down_potentially_blocking.assert_not_called()
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_defunct_control_reconnects_when_pool_creation_is_disabled(self):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.set_up()
        self._use_cluster_down_handling(
            fallback=ControlConnectionQueryFallback.SkipPoolCreation)
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        assert host.is_up is True
        self.cluster.on_down_potentially_blocking.assert_not_called()
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_defunct_control_waits_for_dispatched_down_callback(self):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.set_up()
        self._use_cluster_down_handling()
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        assert host.is_up is False
        self.cluster.on_down_potentially_blocking.assert_called_once_with(
            host, False, host._down_event_generation)
        self.cluster.executor.submit.assert_not_called()

        self.control_connection.on_down(host)

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_signal_error_reconnects_non_defunct_connection(self):
        self.connection.is_defunct = False
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_signal_error_reconnects_when_host_is_unresolved(self):
        self._forget_local_host()
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_signal_error_does_nothing_after_control_connection_shutdown(self):
        self.control_connection._is_shutdown = True
        self.connection.is_defunct = True
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        self.cluster.executor.submit.assert_not_called()

    def test_signal_error_leaves_an_in_flight_reconnection_alone(self):
        # _reconnect() cancels the handler and restarts its schedule from the
        # initial delay, so repeated errors must not keep resetting the backoff.
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.set_down()
        self._use_cluster_down_handling()
        self.control_connection._reconnection_handler = Mock()
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        self.cluster.executor.submit.assert_not_called()

    def _make_reconnection_handler(self):
        handler = _ControlReconnectionHandler(
            self.control_connection, self.cluster.scheduler, iter([1.0]))
        self.control_connection._reconnection_handler = handler
        return handler

    def test_reconnection_handler_releases_its_slot_when_it_gives_up(self):
        handler = self._make_reconnection_handler()

        handler.on_exception(ConnectionException('refused'), None)

        assert self.control_connection._reconnection_handler is None

    def test_reconnection_handler_keeps_its_slot_while_it_retries(self):
        for exc in (ConnectionException('refused'),
                    AuthenticationFailed('bad password')):
            with self.subTest(exc=exc):
                handler = self._make_reconnection_handler()

                assert handler.on_exception(exc, 1.0)

                assert self.control_connection._reconnection_handler is handler

    def test_reconnection_handler_never_releases_a_replacement(self):
        handler = self._make_reconnection_handler()
        replacement = self._make_reconnection_handler()

        handler.on_exception(ConnectionException('refused'), None)

        assert self.control_connection._reconnection_handler is replacement

    def test_reconnection_handler_run_leaves_a_replacement_in_the_slot(self):
        # A finishing handler must not clear a replacement that another thread
        # parked in the slot while it was handing its connection over.
        # _set_new_connection() has already released this handler by then, so
        # clearing again can only evict someone else -- and it would do so
        # without cancelling them, leaving a handler that keeps retrying where
        # reconnect() can no longer see it.
        handler = self._make_reconnection_handler()
        self.control_connection._connection = None
        conn = Mock()
        replacement = []

        def install_and_lose_the_race(new_conn):
            # What _set_new_connection() really does -- release the slot and
            # adopt the connection -- plus another thread winning the race to
            # park a fresh handler in the slot it just emptied.
            self.control_connection._reconnection_handler = None
            self.control_connection._connection = new_conn
            replacement.append(self._make_reconnection_handler())

        with patch.object(handler, 'try_reconnect', return_value=conn), \
                patch.object(self.control_connection, '_set_new_connection',
                             side_effect=install_and_lose_the_race):
            handler.run()

        assert self.control_connection._reconnection_handler is replacement[0]

    def test_reconnection_handler_keeps_the_connection_it_installs(self):
        # run() closes the connection it opened, which is right for the host
        # handler that only probes with it, but this one hands it to the
        # control connection.
        handler = self._make_reconnection_handler()
        self.control_connection._connection = None
        conn = Mock()

        with patch.object(handler, 'try_reconnect', return_value=conn):
            handler.run()

        assert self.control_connection._connection is conn
        conn.close.assert_not_called()

    def test_reconnection_handler_keeps_the_connection_a_failed_install_took(self):
        # Installing the new control connection closes the old one, which runs
        # user callbacks, and one of those may raise. The connection is already
        # adopted by then, so it must not be closed on the way out.
        handler = self._make_reconnection_handler()
        self.control_connection._connection = None
        conn = Mock()

        with patch.object(handler, 'try_reconnect', return_value=conn), \
                patch.object(self.control_connection, '_set_new_connection',
                             side_effect=RuntimeError('listener failed')):
            with self.assertRaises(RuntimeError):
                handler.run()

        conn.close.assert_not_called()

    def test_reconnection_handler_closes_a_connection_it_only_probes_with(self):
        # The plain handler, like the host one, only uses the connection to
        # prove the host is reachable, so run() still closes it for it.
        handler = _ReconnectionHandler(self.cluster.scheduler, iter([1.0]),
                                       Mock())
        conn = Mock()

        with patch.object(handler, 'try_reconnect', return_value=conn):
            handler.run()

        conn.close.assert_called_once_with()

    def test_reconnecting_successfully_releases_a_parked_handler(self):
        # A handler installed by an earlier failure is still backing off when
        # an unrelated reconnect succeeds. Left in the slot it would look like
        # a reconnection in progress to every later error.
        handler = self._make_reconnection_handler()
        self.control_connection._connection = None

        with patch.object(self.control_connection, '_reconnect_internal',
                          return_value=Mock()):
            self.control_connection._reconnect()

        assert self.control_connection._reconnection_handler is None
        assert handler._cancelled

    def test_set_new_connection_closes_a_connection_shutdown_beat(self):
        # shutdown() already closed the control connection, so nothing would
        # ever use this one or close it on our behalf.
        self.control_connection._is_shutdown = True
        conn = Mock()

        self.control_connection._set_new_connection(conn)

        conn.close.assert_called_once_with()
        assert self.control_connection._connection is self.connection

    def test_signal_error_reconnects_once_a_reconnection_has_given_up(self):
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.set_down()
        self._use_cluster_down_handling()
        handler = self._make_reconnection_handler()
        handler.on_exception(ConnectionException('refused'), None)
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_reconnect_collapses_an_attempt_that_has_not_started(self):
        self.cluster.executor.reset_mock()

        self.control_connection.reconnect()
        self.control_connection.reconnect()

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_queued_reconnect_stops_after_shutdown(self):
        self.control_connection.reconnect()
        self.control_connection.shutdown()

        with patch.object(self.control_connection,
                          '_reconnect_internal') as reconnect:
            self.control_connection._reconnect()

        reconnect.assert_not_called()
        assert not self.control_connection._reconnect_pending
        assert self.control_connection._reconnection_handler is None

    def test_reconnect_failure_does_not_start_retries_after_shutdown(self):
        def fail_during_shutdown():
            self.control_connection.shutdown()
            raise NoHostAvailable('no host', {})

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=fail_during_shutdown), \
                patch.object(self.cluster.reconnection_policy,
                             'new_schedule') as new_schedule:
            self.control_connection._reconnect()

        new_schedule.assert_not_called()
        self.cluster.scheduler.schedule.assert_not_called()
        assert self.control_connection._reconnection_handler is None
        assert not self.control_connection._reconnect_pending

    def test_shutdown_discards_a_retained_reconnect_trigger(self):
        self.cluster.executor.reset_mock()

        def fail_during_shutdown():
            self.control_connection.reconnect()
            self.control_connection.shutdown()
            raise RuntimeError('connection attempt failed')

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=fail_during_shutdown):
            with self.assertRaises(RuntimeError):
                self.control_connection._reconnect()

        self.cluster.executor.submit.assert_not_called()
        assert not self.control_connection._reconnect_pending
        assert not self.control_connection._reconnect_requested

    def test_reconnect_is_queued_again_once_the_attempt_starts(self):
        self.cluster.executor.reset_mock()
        self.control_connection.reconnect()
        self.control_connection._connection = None

        with patch.object(self.control_connection, '_reconnect_internal',
                          return_value=Mock()):
            self.control_connection._reconnect()

        self.control_connection.reconnect()

        assert self.cluster.executor.submit.call_args_list == [
            call(self.control_connection._reconnect),
            call(self.control_connection._reconnect)]

    def test_reconnect_does_not_clear_a_flag_a_newer_attempt_claimed(self):
        # _set_new_connection() drops the pending flag as the connection goes
        # in. If that connection errors before the installing attempt returns,
        # the reconnect() it triggers claims the flag, and the finishing
        # attempt must not clear it -- a further trigger would then queue a
        # second attempt that runs alongside the first.
        self.cluster.executor.reset_mock()
        self.control_connection._connection = None
        install = self.control_connection._set_new_connection

        def install_then_lose_the_connection(conn):
            install(conn)
            self.control_connection.reconnect()

        with patch.object(self.control_connection, '_reconnect_internal',
                          return_value=Mock()), \
                patch.object(self.control_connection, '_set_new_connection',
                             side_effect=install_then_lose_the_connection):
            self.control_connection._reconnect()

        assert self.control_connection._reconnect_pending
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

        self.control_connection.reconnect()

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_reconnect_collapses_an_attempt_while_one_is_running(self):
        # _reconnect_internal() walks the whole query plan and can outlast the
        # idle heartbeat, which calls reconnect() through return_connection().
        # Those calls must not queue a second attempt that would cancel the
        # first one's handler and restart its backoff.
        def reconnect_while_running():
            self.cluster.executor.reset_mock()
            self.control_connection.reconnect()
            raise NoHostAvailable('no host', {})

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=reconnect_while_running):
            self.control_connection._reconnect()

        self.cluster.executor.submit.assert_not_called()

    def test_reconnect_handler_owns_trigger_after_dns_failure(self):
        # A trigger arriving during an attempt must not queue duplicate work
        # when that attempt leaves a backoff handler owning future retries.
        def reconnect_while_running():
            self.cluster.executor.reset_mock()
            self.control_connection.reconnect()
            raise UnresolvableContactPoints({})

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=reconnect_while_running):
            self.control_connection._reconnect()

        self.cluster.executor.submit.assert_not_called()
        assert self.control_connection._reconnection_handler is not None
        assert not self.control_connection._reconnect_pending

    def test_reconnect_preserves_trigger_if_new_handler_already_exhausted(self):
        # A zero-delay finite handler can exhaust on another worker before the
        # attempt that started it reaches _finish_reconnect(). It no longer
        # owns retries at that point, so a trigger collapsed in between must
        # be submitted as follow-up work.
        self.cluster.reconnection_policy = ConstantReconnectionPolicy(
            0, max_attempts=1)
        self.connection.is_defunct = True

        def exhaust_then_trigger(_delay, run):
            run()
            self.control_connection.reconnect()

        self.cluster.scheduler.schedule.side_effect = exhaust_then_trigger
        self.cluster.executor.reset_mock()

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            self.control_connection._reconnect()

        assert self.control_connection._reconnection_handler is None
        assert self.control_connection._reconnect_pending
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_reconnect_retries_when_contact_points_cannot_resolve(self):
        # A DNS failure leaves no connection that can trigger a heartbeat, so
        # it must enter the normal reconnection backoff on its own.
        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=UnresolvableContactPoints({})):
            self.control_connection._reconnect()

        assert self.control_connection._reconnection_handler is not None

    def test_connect_does_not_raise_when_shutdown_beats_it(self):
        # shutdown() ran while _reconnect_internal() was connecting, so
        # _set_new_connection() declined to install anything.
        self.control_connection._connection = None
        self.cluster.protocol_version = 4

        def shut_down_and_connect():
            self.control_connection._is_shutdown = True
            return Mock()

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=shut_down_and_connect):
            self.control_connection.connect()

        assert self.control_connection._connection is None

    def test_reconnect_does_not_park_a_handler_after_another_attempt_won(self):
        # Two attempts can overlap: reconnect() only collapses ones that have
        # not started. If this one fails after the other installed a live
        # connection, a handler parked here would block every later
        # reconnect() for the whole backoff and then replace that connection.
        def lose_the_race():
            self.control_connection._connection_generation += 1
            raise NoHostAvailable('no host', {})

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=lose_the_race):
            self.control_connection._reconnect()

        assert self.control_connection._reconnection_handler is None

    def test_reconnect_parks_a_handler_when_no_attempt_won(self):
        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            self.control_connection._reconnect()

        assert self.control_connection._reconnection_handler is not None

    def test_reconnection_handler_closes_the_connection_it_cannot_hand_off(self):
        # The ControlConnection was collected while the handler was backing
        # off. run() has already marked the connection as handed off, so
        # nothing else is left to close it.
        handler = self._make_reconnection_handler()
        owner = Mock()
        handler.control_connection = weakref.proxy(owner)
        del owner
        gc.collect()
        conn = Mock()

        with patch.object(handler, 'try_reconnect', return_value=conn):
            handler.run()

        conn.close.assert_called_once_with()

    def test_reconnect_defers_to_a_handler_left_by_a_failed_attempt(self):
        self.cluster.executor.reset_mock()
        self.control_connection.reconnect()

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            self.control_connection._reconnect()

        handler = self.control_connection._reconnection_handler
        assert handler is not None

        self.control_connection.reconnect()

        # The handler installed by the failed attempt is retrying on its own
        # schedule; starting another attempt would cancel it and restart that
        # schedule from its initial delay.
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)
        assert self.control_connection._reconnection_handler is handler
        assert not handler._cancelled

    def test_reconnect_is_queued_again_after_a_handler_fails_to_start(self):
        # A handler that never got scheduled retries nothing, so it must not
        # be left in the slot for reconnect() to defer to forever.
        self.cluster.scheduler.schedule.side_effect = RuntimeError(
            'scheduler is shut down')

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            with self.assertRaises(RuntimeError):
                self.control_connection._reconnect()

        assert self.control_connection._reconnection_handler is None

        self.cluster.executor.reset_mock()
        self.control_connection.reconnect()

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_returning_a_defunct_connection_does_not_restart_the_backoff(self):
        # The heartbeat hands a defunct control connection back once per
        # idle_heartbeat_interval for as long as it stays defunct. Each of
        # those must leave the parked handler's schedule alone.
        self.cluster.executor.reset_mock()

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            self.control_connection._reconnect()

        handler = self.control_connection._reconnection_handler
        assert handler is not None
        self.cluster.executor.reset_mock()

        self.connection.is_defunct = True
        for _ in range(3):
            self.control_connection.return_connection(self.connection)

        self.cluster.executor.submit.assert_not_called()
        assert self.control_connection._reconnection_handler is handler
        assert not handler._cancelled

    def test_heartbeat_does_not_restart_an_exhausted_finite_schedule(self):
        self.cluster.reconnection_policy = ConstantReconnectionPolicy(
            0, max_attempts=1)
        self.connection.is_defunct = True

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            self.control_connection._reconnect()
            handler = self.control_connection._reconnection_handler
            assert handler is not None

            # Run the only scheduled retry. Its failure exhausts the finite
            # schedule and releases the handler slot.
            handler.run()

        assert self.control_connection._reconnection_handler is None
        self.cluster.executor.reset_mock()
        self.connection.is_defunct = True

        # ConnectionHeartbeat returns this same defunct connection on every
        # interval; none of those passes may create a new retry schedule.
        for _ in range(3):
            self.control_connection.return_connection(self.connection)

        self.cluster.executor.submit.assert_not_called()

    def test_final_handler_attempt_preserves_heartbeat_trigger(self):
        self.cluster.reconnection_policy = ConstantReconnectionPolicy(
            0, max_attempts=1)
        self.connection.is_defunct = True

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            self.control_connection._reconnect()

        handler = self.control_connection._reconnection_handler
        assert handler is not None
        self.cluster.executor.reset_mock()

        def fail_after_heartbeat():
            self.control_connection.return_connection(self.connection)
            raise NoHostAvailable('no host', {})

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=fail_after_heartbeat):
            # The only scheduled retry receives a heartbeat trigger while it
            # is running and then exhausts the finite schedule.
            handler.run()

        assert self.control_connection._reconnection_handler is None
        assert self.control_connection._reconnection_exhausted_connection \
            is None
        assert self.control_connection._reconnect_pending
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_nonfinal_handler_attempt_consumes_heartbeat_trigger(self):
        self.cluster.reconnection_policy = ConstantReconnectionPolicy(
            0, max_attempts=2)
        self.connection.is_defunct = True

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            self.control_connection._reconnect()

        handler = self.control_connection._reconnection_handler
        assert handler is not None
        self.cluster.executor.reset_mock()

        def fail_after_heartbeat():
            self.control_connection.return_connection(self.connection)
            raise NoHostAvailable('no host', {})

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=fail_after_heartbeat):
            # This retry still has another scheduled attempt to own the
            # heartbeat trigger, so it must not start a new schedule.
            handler.run()

        assert self.control_connection._reconnection_handler is handler
        self.cluster.executor.submit.assert_not_called()

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            handler.run()

        assert self.control_connection._reconnection_handler is None
        assert self.control_connection._reconnection_exhausted_connection \
            is self.connection
        self.cluster.executor.submit.assert_not_called()

    def test_older_handler_run_does_not_clear_overlapping_retry_state(self):
        self.connection.is_defunct = True
        handler = _ControlReconnectionHandler(
            self.control_connection, self.cluster.scheduler, iter([0]))
        self.control_connection._reconnection_handler = handler
        second_started = Event()
        finish_second = Event()
        attempts = [0]
        retry_thread = []

        def fail_reconnect():
            attempts[0] += 1
            if attempts[0] == 1:
                raise NoHostAvailable('no host', {})
            second_started.set()
            finish_second.wait(5)
            raise NoHostAvailable('no host', {})

        def start_retry(_delay, run):
            retry_thread.append(Thread(target=run))
            retry_thread[0].start()
            assert second_started.wait(5)

        self.cluster.scheduler.schedule.side_effect = start_retry
        self.cluster.executor.reset_mock()

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=fail_reconnect):
            handler.run()
            try:
                # The zero-delay final retry started before the first run's
                # finally block. The older run must leave its active state set
                # so this heartbeat trigger is preserved if the retry fails.
                assert handler._is_running
                self.control_connection.return_connection(self.connection)
            finally:
                finish_second.set()
                retry_thread[0].join(5)

        assert not retry_thread[0].is_alive()
        assert self.control_connection._reconnection_handler is None
        assert self.control_connection._reconnection_exhausted_connection \
            is None
        assert self.control_connection._reconnect_pending
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_heartbeat_does_not_restart_an_empty_reconnection_schedule(self):
        self.cluster.reconnection_policy = ExponentialReconnectionPolicy(
            1.0, 2.0, max_attempts=0)
        self.connection.is_defunct = True

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            self.control_connection._reconnect()

        assert self.control_connection._reconnection_handler is None
        assert self.control_connection._reconnection_exhausted_connection \
            is self.connection
        self.cluster.executor.reset_mock()

        # No retries means that recurring heartbeat returns must not turn the
        # empty schedule into one fresh immediate attempt per interval.
        for _ in range(3):
            self.control_connection.return_connection(self.connection)

        self.cluster.executor.submit.assert_not_called()

    def test_exhausted_replacement_does_not_suppress_a_later_failure(self):
        self.cluster.reconnection_policy = ConstantReconnectionPolicy(
            0, max_attempts=1)
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)

        # Removing the connected host starts a proactive replacement while
        # the existing control connection is still healthy.
        self.control_connection.on_remove(host)
        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            self.control_connection._reconnect()
            handler = self.control_connection._reconnection_handler
            assert handler is not None
            handler.run()

        assert self.control_connection._reconnection_handler is None
        assert self.control_connection._reconnection_exhausted_connection \
            is None

        # A later, independent failure of the old connection must get a new
        # retry schedule rather than being mistaken for the exhausted one.
        self.cluster.executor.reset_mock()
        self.connection.is_defunct = True
        self.control_connection.return_connection(self.connection)

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_failure_between_proactive_retries_starts_a_fresh_schedule(self):
        self.cluster.reconnection_policy = ConstantReconnectionPolicy(
            0, max_attempts=1)
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)

        # Start a proactive replacement while the existing control connection
        # is healthy, then park the handler between its scheduled attempts.
        self.control_connection.on_remove(host)
        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            self.control_connection._reconnect()

        handler = self.control_connection._reconnection_handler
        assert handler is not None
        assert handler._failed_connection is None
        self.cluster.executor.reset_mock()

        # With heartbeats disabled, this is the only failure notification the
        # connection supplies. The proactive handler must retain it until its
        # own finite schedule exhausts, then start a failure-owned schedule.
        self.connection.is_defunct = True
        self.control_connection.return_connection(self.connection)
        self.cluster.executor.submit.assert_not_called()

        with patch.object(self.control_connection, '_reconnect_internal',
                          side_effect=NoHostAvailable('no host', {})):
            handler.run()

        assert self.control_connection._reconnection_handler is None
        assert self.control_connection._reconnect_pending
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_reconnect_is_queued_again_after_a_rejected_submission(self):
        self.cluster.executor.reset_mock()
        self.cluster.is_shutdown = True
        self.addCleanup(setattr, self.cluster, 'is_shutdown', False)

        self.control_connection.reconnect()

        self.cluster.executor.submit.assert_not_called()

        self.cluster.is_shutdown = False
        self.control_connection.reconnect()

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_reconnect_is_queued_again_after_a_raising_submission(self):
        self.cluster.executor.reset_mock()
        self.cluster.executor.submit.side_effect = RuntimeError(
            'cannot schedule new futures after shutdown')

        with self.assertRaises(RuntimeError):
            self.control_connection.reconnect()

        self.cluster.executor.submit.side_effect = None
        self.cluster.executor.reset_mock()

        self.control_connection.reconnect()

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_defunct_control_reconnects_when_down_dispatch_is_dropped(self):
        # on_down() marks the host down but the executor refuses the DOWN
        # callback, so nothing else will reconnect the control connection.
        host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host.set_up()
        self._use_cluster_down_handling()
        self.cluster.on_down_potentially_blocking = \
            Cluster.on_down_potentially_blocking.__get__(self.cluster)
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()
        self.cluster.executor.submit.side_effect = [
            RuntimeError('cannot schedule new futures'), Mock()]

        self.control_connection._signal_error()

        assert host.is_up is False
        assert self.cluster.executor.submit.call_args_list[-1] == call(
            self.control_connection._reconnect)

    def test_refresh_network_local_preserves_known_unix_endpoint(self):
        maintenance_endpoint, local_host = \
            self._discover_local_host_over_unix()
        host_index = {local_host: object()}

        self._refresh_control_connection_over_network()

        assert self.cluster.metadata.get_host_by_host_id(HOST_ID_1) is local_host
        assert local_host.endpoint == maintenance_endpoint
        assert host_index[local_host] is not None
        assert Cluster.get_control_connection_host(self.cluster) is local_host

        # A DOWN transition discounted because a usable session pool remains
        # queues no control on_down callback, so the reconnect is direct.
        self._discount_down_for(local_host)
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        assert local_host.is_up is True
        self.cluster.on_down_potentially_blocking.assert_not_called()
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_unix_signal_error_reconnects_if_down_notification_suppressed(self):
        _, local_host = self._discover_local_host_over_unix()
        session = self._discount_down_for(local_host)
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        # The discount is what suppresses the notification here, which means
        # the host really was resolved from the Unix endpoint: an unresolved
        # host would reconnect without ever consulting a session pool.
        session.get_pool_state.assert_called_once_with()
        assert local_host.is_up is True
        self.cluster.on_down_potentially_blocking.assert_not_called()
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_tcp_route_mismatch_reconnects_if_down_notification_suppressed(self):
        self.control_connection.refresh_node_list_and_token_map()
        local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        local_host.set_up()
        self.connection.endpoint = DefaultEndPoint('192.168.1.0', 19042)
        self.connection.original_endpoint = local_host.endpoint
        session = self._discount_down_for(local_host)
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        # As above: reaching the discount proves the host was resolved over
        # the original endpoint despite the connection's route mismatch.
        session.get_pool_state.assert_called_once_with()
        assert local_host.is_up is True
        self.cluster.on_down_potentially_blocking.assert_not_called()
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_route_mismatch_signal_error_waits_for_queued_down_reconnect(self):
        _, local_host = self._discover_local_host_over_unix()
        self._refresh_control_connection_over_network()
        connection_error = ConnectionException('control connection failed')
        self.connection.is_defunct = True
        self.connection.last_error = connection_error
        down_notifications = []

        def transition_host_down(host, *_args, **_kwargs):
            host.set_down()
            down_notifications.append(host)
            return True

        self.cluster.signal_connection_failure = Mock(
            side_effect=transition_host_down)
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        self.cluster.signal_connection_failure.assert_called_once_with(
            local_host, connection_error, is_host_addition=False)
        self.cluster.executor.submit.assert_not_called()

        self.control_connection.on_down(down_notifications.pop())

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_route_mismatch_signal_error_reconnects_if_host_already_down(self):
        _, local_host = self._discover_local_host_over_unix()
        self._refresh_control_connection_over_network()
        local_host.set_down()
        self._use_cluster_down_handling()
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        self.cluster.on_down_potentially_blocking.assert_not_called()
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_route_mismatch_signal_error_reconnects_if_host_reconnecting(self):
        _, local_host = self._discover_local_host_over_unix()
        self._refresh_control_connection_over_network()
        local_host.set_down()
        local_host.get_and_set_reconnection_handler(Mock())
        self._use_cluster_down_handling()
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException(
            'control connection failed')
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        assert local_host.is_up is False
        self.cluster.on_down_potentially_blocking.assert_not_called()
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_remove_matches_control_connection_by_host_id(self):
        maintenance_endpoint = UnixSocketEndPoint('/tmp/maintenance.sock')
        self._forget_local_host()
        self.connection.endpoint = maintenance_endpoint
        self.connection.original_endpoint = maintenance_endpoint
        self.control_connection.refresh_node_list_and_token_map()
        local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)

        self.connection.endpoint = DefaultEndPoint('192.168.1.0')
        self.cluster.metadata.hosts.pop(HOST_ID_1)
        self.cluster.metadata._host_id_by_endpoint.pop(maintenance_endpoint)
        self.cluster.executor.reset_mock()

        self.control_connection.on_remove(local_host)

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_down_does_not_match_replacement_at_stale_control_endpoint(self):
        self.control_connection.refresh_node_list_and_token_map()
        old_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        endpoint = old_host.endpoint
        self.cluster.metadata.hosts.pop(HOST_ID_1)

        replacement_host = Host(
            endpoint, SimpleConvictionPolicy, host_id=HOST_ID_4)
        replacement_host.set_up()
        self.cluster.metadata.hosts[HOST_ID_4] = replacement_host
        self.cluster.metadata._host_id_by_endpoint[endpoint] = \
            HOST_ID_4

        connection_error = ConnectionException('old control failed')
        self.connection.is_defunct = True
        self.connection.last_error = connection_error
        self.cluster.signal_connection_failure = Mock(return_value=True)
        self.cluster.executor.reset_mock()

        self.control_connection._signal_error()

        self.cluster.signal_connection_failure.assert_not_called()
        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

        self.control_connection.on_down(replacement_host)

        self.cluster.executor.submit.assert_called_once_with(
            self.control_connection._reconnect)

    def test_refresh_unix_local_preserves_known_network_endpoint(self):
        maintenance_endpoint = UnixSocketEndPoint('/tmp/maintenance.sock')
        local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        host_index = {local_host: object()}
        self.connection.endpoint = maintenance_endpoint
        self.connection.original_endpoint = maintenance_endpoint

        self.control_connection.refresh_node_list_and_token_map()

        assert self.cluster.metadata.get_host_by_host_id(HOST_ID_1) is local_host
        assert local_host.endpoint == DefaultEndPoint('192.168.1.0')
        assert host_index[local_host] is not None

    def test_refresh_nodes_and_tokens_with_invalid_peers(self):
        def refresh_and_validate_added_hosts():
            self.connection.wait_for_responses = Mock(return_value=_node_meta_results(
                self.connection.local_results, self.connection.peer_results))
            self.control_connection.refresh_node_list_and_token_map()
            assert 1 == len(self.cluster.added_hosts)  # only one valid peer found

        # peersV1
        del self.connection.peer_results[:]
        self.connection.peer_results.extend([
            ["rpc_address", "peer", "schema_version", "data_center", "rack", "tokens", "host_id"],
             [["192.168.1.3", "10.0.0.1", "a", "dc1", "rack1", ["1", "101", "201"], HOST_ID_6],
             # all others are invalid
             [None, None, "a", "dc1", "rack1", ["1", "101", "201"], HOST_ID_1],
             ["192.168.1.7", "10.0.0.1", "a", None, "rack1", ["1", "101", "201"], HOST_ID_2],
             ["192.168.1.6", "10.0.0.1", "a", "dc1", None, ["1", "101", "201"], HOST_ID_3],
             ["192.168.1.5", "10.0.0.1", "a", "dc1", "rack1", None, HOST_ID_4],
             ["192.168.1.8", "10.0.0.1", "a", "dc1", "rack1", ["1", "101", "201"], "not-a-uuid"],
             ["192.168.1.9", "10.0.0.1", "a", "dc1", "rack1", ["1", "101", "201"], uuid.UUID(int=0)],
             ["192.168.1.4", "10.0.0.1", "a", "dc1", "rack1", ["1", "101", "201"], None]]])
        refresh_and_validate_added_hosts()

        # peersV2
        del self.cluster.added_hosts[:]
        del self.connection.peer_results[:]
        self.connection.peer_results.extend([
            ["native_address", "native_port", "peer", "peer_port", "schema_version", "data_center", "rack", "tokens", "host_id"],
             [["192.168.1.4", 9042, "10.0.0.1", 7042, "a", "dc1", "rack1", ["1", "101", "201"], HOST_ID_7],
             # all others are invalid
             [None, 9042, None, 7040, "a", "dc1", "rack1", ["2", "102", "202"], HOST_ID_2],
             ["192.168.1.5", 9042, "10.0.0.2", 7040, "a", None, "rack1", ["2", "102", "202"], HOST_ID_2],
             ["192.168.1.5", 9042, "10.0.0.2", 7040, "a", "dc1", None, ["2", "102", "202"], HOST_ID_2],
             ["192.168.1.5", 9042, "10.0.0.2", 7040, "a", "dc1", "rack1", None, HOST_ID_2],
             ["192.168.1.5", 9042, "10.0.0.2", 7040, "a", "dc1", "rack1", ["2", "102", "202"], None]]])
        refresh_and_validate_added_hosts()

    def test_change_ip(self):
        """
        Node IP changes preserve host IDs and update address lookup.
        """
        del self.cluster.added_hosts[:]
        del self.connection.peer_results[:]

        self.connection.peer_results.extend([
            ["rpc_address", "peer", "schema_version", "data_center", "rack", "tokens", "host_id"],
            [["192.168.1.5", "10.0.0.5", "a", "dc1", "rack1", ["2", "102", "202"], HOST_ID_2],
             ["192.168.1.6", "10.0.0.6", "a", "dc1", "rack1", ["3", "103", "203"], HOST_ID_3]]])
        self.connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                self.connection.local_results, self.connection.peer_results))
        self.control_connection.refresh_node_list_and_token_map()
        # all peers are updated
        assert 0 == len(self.cluster.added_hosts)

        assert self.cluster.metadata.get_host('192.168.1.5')
        assert self.cluster.metadata.get_host('192.168.1.6')

        assert 3 == len(self.cluster.metadata.all_hosts())

    def test_local_endpoint_move_reconnects_control_connection(self):
        cluster = Cluster(load_balancing_policy=RoundRobinPolicy())
        self.addCleanup(cluster.shutdown)
        connection = MockConnection()
        control = cluster.control_connection
        control._connection = connection
        control.reconnect = Mock()
        control.refresh_node_list_and_token_map()
        old_host = cluster.metadata.get_host_by_host_id(HOST_ID_1)
        old_endpoint = old_host.endpoint

        connection.local_results[1][0][0] = '192.168.1.4'
        connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                connection.local_results, connection.peer_results))
        control.refresh_node_list_and_token_map()

        replacement = cluster.metadata.get_host_by_host_id(HOST_ID_1)
        assert replacement is not old_host
        assert replacement.endpoint == DefaultEndPoint('192.168.1.4')
        assert cluster.metadata.get_host(old_endpoint) is None
        assert old_host._is_removed
        assert control._get_host_for_connection(connection) is None
        assert not control._connection_matches_host(connection, replacement)
        control.reconnect.assert_called_once_with()

        cluster.signal_connection_failure = Mock()
        connection.is_defunct = True
        connection.last_error = ConnectionException('old route closed')
        control._signal_error()
        cluster.signal_connection_failure.assert_not_called()
        assert control.reconnect.call_count == 2

    def test_unbound_control_socket_is_fenced_before_endpoint_move(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        control = cluster.control_connection
        control.shutdown()
        endpoint = DefaultEndPoint('192.168.1.1')
        old, _ = cluster.add_host(endpoint, signal=False, host_id=HOST_ID_2)
        connection = MockConnection()
        connection.endpoint = endpoint
        connection.original_endpoint = endpoint
        control._connection = connection
        control.reconnect = Mock()

        replacement = cluster.replace_host_endpoint(
            old, DefaultEndPoint('192.168.1.9'))

        assert connection._control_connection_host is old
        assert control._get_host_for_connection(connection) is None
        assert not control._connection_matches_host(connection, replacement)
        control.reconnect.assert_called_once_with()

    def test_endpoint_move_reconnects_bound_control_socket_with_proxy_endpoint(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        control = cluster.control_connection
        control.shutdown()
        old, _ = cluster.add_host(
            DefaultEndPoint('192.168.1.1'), signal=False, host_id=HOST_ID_2)
        connection = MockConnection()
        connection.original_endpoint = DefaultEndPoint('proxy', 9999)
        connection._control_connection_host = old
        control._connection = connection
        control.reconnect = Mock()

        replacement = cluster.replace_host_endpoint(
            old, DefaultEndPoint('192.168.1.9'))

        assert cluster.metadata.get_host_by_host_id(HOST_ID_2) is replacement
        assert control._get_host_for_connection(connection) is None
        control.reconnect.assert_called_once_with()

    def test_control_socket_rebinds_same_endpoint_replacement(self):
        self.control_connection.refresh_node_list_and_token_map()
        old = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        self.connection._control_connection_host = old
        replacement = Host(old.endpoint, SimpleConvictionPolicy,
                           host_id=old.host_id)
        self.cluster.metadata.replace_host_endpoint(old, replacement)
        self.connection.wait_for_responses.return_value = _node_meta_results(
            self.connection.local_results, self.connection.peer_results)

        self.control_connection._refresh_node_list_and_token_map(
            self.connection)

        assert self.connection._control_connection_host is replacement
        assert self.control_connection._get_host_for_connection(
            self.connection) is replacement

    def test_change_ip_uses_host_id_even_when_endpoint_belongs_to_another_host(self):
        old_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        displaced_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_3)
        new_endpoint = displaced_host.endpoint
        self.connection.peer_results[1] = [
            ["192.168.1.2", "10.0.0.5", "a", "dc1", "rack1",
             ["2", "102", "202"], HOST_ID_2]]
        self.connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                self.connection.local_results, self.connection.peer_results))

        def remove_displaced(host, trigger_reconciliation=True,
                             suppress_callback_errors=False):
            self.cluster.metadata.remove_host(host)

        self.cluster.remove_host = Mock(side_effect=remove_displaced)

        self.control_connection.refresh_node_list_and_token_map()

        self.cluster.remove_host.assert_called_once_with(
            displaced_host, trigger_reconciliation=False,
            suppress_callback_errors=True)
        moved_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        assert moved_host is not old_host
        assert moved_host.host_id == old_host.host_id
        assert moved_host.endpoint == new_endpoint
        assert self.cluster.metadata.get_host(new_endpoint) is moved_host
        assert self.cluster.metadata.get_host_by_host_id(HOST_ID_3) is None
        assert old_host not in self.cluster.added_hosts

    def test_moving_endpoint_owner_is_not_removed(self):
        moved_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        endpoint_owner = self.cluster.metadata.get_host_by_host_id(HOST_ID_3)
        self.connection.peer_results[1] = [
            ["192.168.1.2", "10.0.0.5", "a", "dc1", "rack1",
             ["2", "102", "202"], HOST_ID_2],
            ["192.168.1.3", "10.0.0.6", "a", "dc1", "rack1",
             ["3", "103", "203"], HOST_ID_3]]
        self.connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                self.connection.local_results, self.connection.peer_results))
        self.cluster.remove_host = Mock()

        self.control_connection.refresh_node_list_and_token_map()

        self.cluster.remove_host.assert_not_called()
        new_moved_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        new_endpoint_owner = self.cluster.metadata.get_host_by_host_id(HOST_ID_3)
        assert new_moved_host is not moved_host
        assert new_endpoint_owner is not endpoint_owner
        assert self.cluster.metadata.get_host(DefaultEndPoint('192.168.1.2')) is new_moved_host
        assert self.cluster.metadata.get_host(DefaultEndPoint('192.168.1.3')) is new_endpoint_owner

    def test_local_host_id_is_known_before_old_endpoint_owner_moves(self):
        old_local_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        self.connection.local_results[1][0][8] = HOST_ID_4
        self.connection.peer_results[1].append([
            '192.168.1.9', '10.0.0.9', 'a', 'dc1', 'rack1',
            ['4', '104', '204'], HOST_ID_1])
        self.connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                self.connection.local_results, self.connection.peer_results))

        replace_hosts_endpoints = self.cluster.replace_hosts_endpoints

        def check_replacement(moves):
            host = moves[0][0]
            assert host is old_local_host
            assert self.connection._control_connection_host_id == HOST_ID_4
            assert not self.control_connection._connection_matches_host(
                self.connection, host)
            return replace_hosts_endpoints(moves)

        self.cluster.replace_hosts_endpoints = Mock(side_effect=check_replacement)

        self.control_connection._refresh_node_list_and_token_map(self.connection)

        self.cluster.replace_hosts_endpoints.assert_called_once()
        moved_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_1)
        assert moved_host is not old_local_host
        assert moved_host.endpoint == DefaultEndPoint('192.168.1.9')
        assert self.cluster.metadata.get_host_by_host_id(HOST_ID_4).endpoint == \
            DefaultEndPoint('192.168.1.0')

    def test_skipped_local_row_does_not_identify_endpoint_owner_as_control_host(self):
        self.connection.local_results[1][0][8] = HOST_ID_4
        self.connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                self.connection.local_results, self.connection.peer_results))
        metadata = self.cluster.metadata
        endpoint = self.connection.original_endpoint
        endpoint_owner = metadata.get_host_by_host_id(HOST_ID_2)
        get_host = metadata.get_host

        def move_owner_before_local_row(lookup_endpoint):
            if lookup_endpoint == endpoint:
                self.cluster.replace_host_endpoint(
                    endpoint_owner, endpoint,
                    endpoint_owner.datacenter, endpoint_owner.rack)
            return get_host(lookup_endpoint)

        metadata.get_host = Mock(side_effect=move_owner_before_local_row)

        self.control_connection._refresh_node_list_and_token_map(
            self.connection)

        assert metadata.get_host_by_host_id(HOST_ID_4) is None
        assert self.connection._control_connection_host_id == HOST_ID_4
        assert self.control_connection._get_host_for_connection(
            self.connection) is None
        self.connection.is_defunct = True
        self.connection.last_error = ConnectionException('control failed')
        self.cluster.signal_connection_failure = Mock()
        self.control_connection.reconnect = Mock()

        self.control_connection._signal_error()

        self.cluster.signal_connection_failure.assert_not_called()
        self.control_connection.reconnect.assert_called_once_with()

    def test_new_host_waits_for_existing_owner_to_move(self):
        moving_host = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        moved_endpoint = DefaultEndPoint('192.168.1.3')
        self.connection.peer_results[1] = [
            ["192.168.1.1", "10.0.0.4", "a", "dc1", "rack1",
             ["4", "104", "204"], HOST_ID_4],
            ["192.168.1.3", "10.0.0.5", "a", "dc1", "rack1",
             ["2", "102", "202"], HOST_ID_2]]
        self.connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                self.connection.local_results, self.connection.peer_results))
        self.cluster.remove_host = Mock()
        add_host = self.cluster.add_host

        def add_after_move(*args, **kwargs):
            assert self.cluster.metadata.get_host_by_host_id(HOST_ID_2).endpoint == moved_endpoint
            return add_host(*args, **kwargs)

        self.cluster.add_host = Mock(side_effect=add_after_move)

        self.control_connection._refresh_node_list_and_token_map(self.connection)

        self.cluster.remove_host.assert_called_once_with(
            self.cluster.metadata.get_host_by_host_id(HOST_ID_3),
            refresh_nodes=False, suppress_callback_errors=True)
        replacement = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        assert replacement is not moving_host
        assert self.cluster.metadata.get_host(moved_endpoint) is replacement
        assert self.cluster.metadata.get_host(DefaultEndPoint('192.168.1.1')).host_id == HOST_ID_4

    def test_rejected_move_batch_continues_new_hosts_and_token_rebuild(self):
        old = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        absent_owner = self.cluster.metadata.get_host_by_host_id(HOST_ID_3)
        self.connection.peer_results[1] = [
            ['192.168.1.2', '10.0.0.5', 'a', 'dc1', 'rack1',
             ['2', '102', '202'], HOST_ID_2],
            ['192.168.1.4', '10.0.0.4', 'a', 'dc1', 'rack1',
             ['4', '104', '204'], HOST_ID_4]]
        self.connection.wait_for_responses.return_value = _node_meta_results(
            self.connection.local_results, self.connection.peer_results)
        self.cluster.replace_hosts_endpoints = Mock(
            side_effect=EndpointMoveRejected('stale source'))
        self.cluster.remove_host = Mock(
            side_effect=lambda host, **kwargs: self.cluster.metadata.remove_host(host))

        with self.assertLogs('cassandra.cluster', level='WARNING') as logs:
            self.control_connection._refresh_node_list_and_token_map(
                self.connection)

        self.cluster.replace_hosts_endpoints.assert_called_once()
        self.cluster.remove_host.assert_called_once_with(
            absent_owner, trigger_reconciliation=False,
            suppress_callback_errors=True)
        assert self.cluster.metadata.get_host_by_host_id(HOST_ID_2) is old
        assert old.endpoint == DefaultEndPoint('192.168.1.1')
        assert self.cluster.metadata.get_host_by_host_id(HOST_ID_4) is not None
        assert {host.host_id for host in self.cluster.metadata.token_map} == {
            HOST_ID_1, HOST_ID_2, HOST_ID_4}
        assert any('skipping stale batch' in line for line in logs.output)
        assert not any('remains occupied' in line for line in logs.output)

    def test_rejected_batch_keeps_tokens_for_concurrently_replaced_host(self):
        old = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        self.connection.peer_results[1] = [
            ['192.168.1.2', '10.0.0.5', 'a', 'dc1', 'rack1',
             ['2', '102', '202'], HOST_ID_2]]
        self.connection.wait_for_responses.return_value = _node_meta_results(
            self.connection.local_results, self.connection.peer_results)
        current = Host(DefaultEndPoint('192.168.1.9'),
                       SimpleConvictionPolicy, host_id=HOST_ID_2)

        def reject_after_concurrent_move(_moves):
            self.cluster.metadata.replace_host_endpoint(old, current)
            raise EndpointMoveRejected('stale source')

        self.cluster.replace_hosts_endpoints = Mock(
            side_effect=reject_after_concurrent_move)
        self.cluster.remove_host = Mock(
            side_effect=lambda host, **kwargs: self.cluster.metadata.remove_host(host))

        self.control_connection._refresh_node_list_and_token_map(
            self.connection)

        assert self.cluster.metadata.get_host_by_host_id(HOST_ID_2) is current
        assert self.cluster.metadata.token_map[current] == ['2', '102', '202']

    def test_occupied_endpoint_skip_keeps_current_host_tokens(self):
        current = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        other = self.cluster.metadata.get_host_by_host_id(HOST_ID_3)
        get_host = self.cluster.metadata.get_host

        def concurrent_owner(endpoint):
            if endpoint == current.endpoint:
                return other
            return get_host(endpoint)

        self.cluster.metadata.get_host = Mock(side_effect=concurrent_owner)
        self.control_connection.refresh_node_list_and_token_map()

        assert self.cluster.metadata.token_map[current] == ['1', '101', '201']

    def test_changed_endpoint_skip_keeps_current_host_tokens(self):
        old = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        self.connection.peer_results[1] = [
            ['192.168.1.9', '10.0.0.9', 'a', 'dc1', 'rack1',
             ['2', '102', '202'], HOST_ID_2]]
        self.connection.wait_for_responses.return_value = _node_meta_results(
            self.connection.local_results, self.connection.peer_results)
        replace_hosts_endpoints = self.cluster.replace_hosts_endpoints

        def change_after_batch(moves):
            replacements = replace_hosts_endpoints(moves)
            current = replacements[0]
            self.cluster.replace_host_endpoint(
                current, DefaultEndPoint('192.168.1.10'),
                current.datacenter, current.rack)
            return replacements

        self.cluster.replace_hosts_endpoints = Mock(side_effect=change_after_batch)
        self.control_connection.refresh_node_list_and_token_map()

        current = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        assert current is not old
        assert self.cluster.metadata.token_map[current] == ['2', '102', '202']

    def test_unknown_host_discovered_during_refresh_keeps_newer_route(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        control = cluster.control_connection
        connection = MockConnection()
        connection.peer_results[1] = [
            ['192.168.1.4', '10.0.0.4', 'a', 'dc1', 'rack1',
             ['4', '104', '204'], HOST_ID_4]]
        connection.wait_for_responses.return_value = _node_meta_results(
            connection.local_results, connection.peer_results)
        control._connection = connection
        original_lookup = cluster.metadata.get_host_by_host_id
        newer_endpoint = DefaultEndPoint('192.168.1.9')
        discovered = [False]

        def discover_after_lookup(host_id):
            current = original_lookup(host_id)
            if host_id == HOST_ID_4 and not discovered[0]:
                discovered[0] = True
                cluster.add_host(newer_endpoint, signal=False,
                                 host_id=HOST_ID_4)
                return None
            return current

        cluster.metadata.get_host_by_host_id = Mock(
            side_effect=discover_after_lookup)
        control._refresh_node_list_and_token_map(connection)

        host = original_lookup(HOST_ID_4)
        assert host.endpoint == newer_endpoint
        assert cluster.metadata.get_host(DefaultEndPoint('192.168.1.4')) is None

    def test_new_host_does_not_displace_live_unix_endpoint_owner(self):
        self.control_connection.refresh_node_list_and_token_map()
        owner = self.cluster.metadata.get_host_by_host_id(HOST_ID_2)
        unix_endpoint = UnixSocketEndPoint('/tmp/maintenance.sock')
        owner = self.cluster.replace_host_endpoint(
            owner, unix_endpoint, owner.datacenter, owner.rack)

        self.connection.peer_results[1].append([
            '192.168.1.9', '10.0.0.9', 'a', 'dc1', 'rack1',
            ['4', '104', '204'], HOST_ID_4])
        self.connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                self.connection.local_results, self.connection.peer_results))
        create_endpoint = self.cluster.endpoint_factory.create
        self.cluster.endpoint_factory.create = lambda row: (
            unix_endpoint if row.get('host_id') == HOST_ID_4
            else create_endpoint(row))

        self.control_connection.refresh_node_list_and_token_map()

        assert self.cluster.metadata.get_host(unix_endpoint) is owner
        assert self.cluster.metadata.get_host_by_host_id(HOST_ID_4) is None
        assert all(host.host_id != HOST_ID_4 for host in self.cluster.added_hosts)

    def test_concurrent_host_move_does_not_abort_refresh(self):
        self.control_connection.refresh_node_list_and_token_map()
        self.connection.peer_results[1].append([
            '192.168.1.9', '10.0.0.9', 'a', 'dc1', 'rack1',
            ['4', '104', '204'], HOST_ID_4])
        self.connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                self.connection.local_results, self.connection.peer_results))
        add_host = self.cluster.add_host
        concurrent_endpoint = DefaultEndPoint('192.168.1.10')

        def add_during_refresh(endpoint, datacenter, rack, **kwargs):
            if kwargs.get('host_id') == HOST_ID_4:
                concurrent_host = Host(
                    concurrent_endpoint, SimpleConvictionPolicy,
                    host_id=HOST_ID_4)
                self.cluster.metadata.add_or_return_host(concurrent_host)
                raise ValueError('endpoint replacement is required')
            return add_host(endpoint, datacenter, rack, **kwargs)

        self.cluster.add_host = Mock(side_effect=add_during_refresh)
        self.cluster.metadata.rebuild_token_map = Mock()

        with self.assertLogs('cassandra.cluster', level='WARNING'):
            self.control_connection.refresh_node_list_and_token_map(
                force_token_rebuild=True)

        assert (self.cluster.metadata.get_host_by_host_id(HOST_ID_4).endpoint
                == concurrent_endpoint)
        self.cluster.metadata.rebuild_token_map.assert_called_once()

    def test_add_host_value_error_is_not_hidden_by_refresh(self):
        self.connection.peer_results[1].append([
            '192.168.1.9', '10.0.0.9', 'a', 'dc1', 'rack1',
            ['4', '104', '204'], HOST_ID_4])
        self.connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                self.connection.local_results, self.connection.peer_results))
        self.cluster.add_host = Mock(side_effect=ValueError('invalid host'))

        with self.assertRaisesRegex(ValueError, 'invalid host'):
            self.control_connection._refresh_node_list_and_token_map(
                self.connection)

        assert self.cluster.metadata.get_host_by_host_id(HOST_ID_4) is None

    def test_removed_host_captured_in_first_pass_is_skipped(self):
        metadata = Metadata()
        for host in self.cluster.metadata.all_hosts():
            metadata.add_or_return_host(host)
        self.cluster.metadata = metadata
        self.control_connection.refresh_node_list_and_token_map()

        removed_host = metadata.get_host_by_host_id(HOST_ID_2)
        later_host = metadata.get_host_by_host_id(HOST_ID_3)
        old_token_map = metadata.token_map
        assert removed_host in old_token_map.token_to_host_owner.values()
        self.connection.peer_results[1][1][5] = ['3', '103', '203']
        get_host = metadata.get_host
        lookups = []

        def remove_during_second_pass(endpoint):
            lookups.append(endpoint)
            if len(lookups) == 1:
                assert endpoint == DefaultEndPoint('192.168.1.0')
                assert metadata.remove_host(removed_host)
                removed_host._is_removed = True
            return get_host(endpoint)

        with patch.object(metadata, 'get_host', side_effect=remove_during_second_pass):
            with self.assertLogs('cassandra.cluster', level='DEBUG') as logs:
                self.control_connection.refresh_node_list_and_token_map()

        assert len(lookups) == 2  # local and the later peer; removed peer was skipped
        assert any('Skipping stale row for host' in line for line in logs.output)
        assert metadata.get_host_by_host_id(HOST_ID_2) is None
        assert metadata.get_host(removed_host.endpoint) is None
        assert metadata._host_id_by_endpoint.get(removed_host.endpoint) is None
        assert metadata.get_host_by_host_id(HOST_ID_3) is later_host
        assert metadata.get_host(later_host.endpoint) is later_host
        assert metadata.token_map is not old_token_map
        assert removed_host not in metadata.token_map.token_to_host_owner.values()
        assert later_host in metadata.token_map.token_to_host_owner.values()
        assert {token.value for token, host in metadata.token_map.token_to_host_owner.items()
                if host is later_host} == {3, 103, 203}

    def test_add_host_resolves_by_host_id_before_endpoint(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        cluster.on_remove = Mock()
        endpoint = DefaultEndPoint('192.168.1.1')
        moved_endpoint = DefaultEndPoint('192.168.1.9')
        observed_replacement = []

        old, new = cluster.add_host(endpoint, signal=False, host_id=HOST_ID_2)
        assert new
        unknown_id, new = cluster.add_host(endpoint, signal=False)
        assert unknown_id is old
        assert not new
        with self.assertRaisesRegex(ValueError, "requires host addition signaling"):
            cluster.add_host(moved_endpoint, signal=False, host_id=HOST_ID_2)
        assert old.endpoint == endpoint
        with self.assertRaisesRegex(ValueError, "requires host addition signaling"):
            cluster.add_host(endpoint, signal=False, host_id=HOST_ID_4)
        assert cluster.metadata.get_host(endpoint) is old

        def check_replacement_visible(host, trigger_reconciliation,
                                      suppress_callback_errors):
            observed_replacement.append((
                host, trigger_reconciliation, suppress_callback_errors,
                cluster.metadata.get_host(endpoint),
                cluster.metadata.get_host_by_host_id(HOST_ID_2)))

        cluster.on_remove.side_effect = check_replacement_visible
        cluster.on_add = Mock()
        replacement, new = cluster.add_host(endpoint, host_id=HOST_ID_4)
        assert new
        assert replacement is not old
        assert cluster.metadata.get_host(endpoint) is replacement
        assert cluster.metadata.get_host_by_host_id(HOST_ID_2) is None
        assert observed_replacement == [(old, False, True, replacement, None)]
        cluster.on_remove.assert_called_once_with(
            old, trigger_reconciliation=False, suppress_callback_errors=True)

    def test_add_host_replacement_notifies_after_publication(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        endpoint = DefaultEndPoint('192.168.1.1')
        old, _ = cluster.add_host(endpoint, signal=False, host_id=HOST_ID_2)
        events = []

        def on_remove(host, trigger_reconciliation, suppress_callback_errors):
            assert cluster.metadata.get_host(endpoint).host_id == HOST_ID_4
            assert not trigger_reconciliation
            assert suppress_callback_errors
            events.append(('remove', host))

        def on_add(host, refresh_nodes, reconcile_pools_on_failure):
            assert cluster.metadata.get_host(endpoint) is host
            assert reconcile_pools_on_failure
            events.append(('add', host))

        cluster.on_remove = Mock(side_effect=on_remove)
        cluster.on_add = Mock(side_effect=on_add)

        replacement, new = cluster.add_host(endpoint, host_id=HOST_ID_4)

        assert new
        assert events == [('remove', old), ('add', replacement)]

    def test_add_host_replacement_continues_after_removal_callback_failure(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        endpoint = DefaultEndPoint('192.168.1.1')
        old, _ = cluster.add_host(endpoint, signal=False, host_id=HOST_ID_2)
        listener = Mock()
        listener.on_remove.side_effect = RuntimeError('listener failed')
        cluster.register_listener(listener)
        session = Mock()
        session.on_remove.side_effect = RuntimeError('session failed')
        cluster.sessions = (session,)
        reconnector = Mock()
        old.get_and_set_reconnection_handler(reconnector)
        cluster.control_connection.on_remove = Mock(
            side_effect=RuntimeError('control removal failed'))
        cluster.on_add = Mock()

        with self.assertLogs('cassandra.cluster', level='ERROR'):
            replacement, new = cluster.add_host(endpoint, host_id=HOST_ID_4)

        assert new
        assert cluster.metadata.get_host(endpoint) is replacement
        session.on_remove.assert_called_once_with(
            old, trigger_reconciliation=False)
        session.remove_pool.assert_called_once_with(old)
        listener.on_remove.assert_called_once_with(old)
        cluster.control_connection.on_remove.assert_called_once_with(
            old, trigger_reconciliation=False)
        reconnector.cancel.assert_called_once_with()
        cluster.on_add.assert_called_once_with(
            replacement, True, reconcile_pools_on_failure=True)

    def test_add_host_delegates_endpoint_move(self):
        cluster = Cluster(load_balancing_policy=RoundRobinPolicy())
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        old_endpoint = DefaultEndPoint('192.168.1.1')
        new_endpoint = DefaultEndPoint('192.168.1.9')
        old, _ = cluster.add_host(old_endpoint, signal=False, host_id=HOST_ID_2)

        replacement, new = cluster.add_host(new_endpoint, host_id=HOST_ID_2)

        assert not new
        assert replacement is not old
        assert replacement.host_id == old.host_id
        assert cluster.metadata.get_host(old_endpoint) is None
        assert cluster.metadata.get_host(new_endpoint) is replacement
        assert old._is_removed

    def test_direct_endpoint_move_preserves_metadata_before_add_callback(self):
        cluster = Cluster(load_balancing_policy=RoundRobinPolicy())
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        old, _ = cluster.add_host(
            DefaultEndPoint('192.168.1.1'), signal=False, host_id=HOST_ID_2)
        old.broadcast_address = '10.0.0.1'
        old.broadcast_port = 7000
        old.broadcast_rpc_address = '10.0.0.2'
        old.broadcast_rpc_port = 9042
        old.listen_address = '10.0.0.3'
        old.listen_port = 7001
        old.release_version = '4.0'
        old.dse_version = '6.8'
        old.dse_workload = 'Graph'
        old.dse_workloads = {'Graph'}
        old.sharding_info = Mock()
        observed = []
        real_on_add = cluster.on_add

        def check_metadata(host, *args, **kwargs):
            observed.append((
                host.broadcast_address, host.broadcast_port,
                host.broadcast_rpc_address, host.broadcast_rpc_port,
                host.listen_address, host.listen_port,
                host.release_version, host.dse_version,
                host.dse_workload, host.dse_workloads, host.sharding_info))
            return real_on_add(host, *args, **kwargs)

        cluster.on_add = Mock(side_effect=check_metadata)
        replacement = cluster.replace_host_endpoint(
            old, DefaultEndPoint('192.168.1.9'))

        assert observed == [(
            '10.0.0.1', 7000, '10.0.0.2', 9042,
            '10.0.0.3', 7001, '4.0', '6.8',
            'Graph', {'Graph'}, old.sharding_info)]
        assert cluster.metadata.get_host_by_host_id(HOST_ID_2) is replacement

    def test_batch_move_publishes_all_routes_before_lifecycle_callbacks(self):
        cluster = Cluster(load_balancing_policy=RoundRobinPolicy())
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        endpoints = [DefaultEndPoint('192.168.1.%s' % i)
                     for i in (1, 2, 3)]
        old_2, _ = cluster.add_host(endpoints[0], signal=False, host_id=HOST_ID_2)
        old_3, _ = cluster.add_host(endpoints[1], signal=False, host_id=HOST_ID_3)
        old_2.broadcast_rpc_address = '10.0.0.2'
        old_2.release_version = '4.0'
        old_3.broadcast_rpc_address = '10.0.0.3'
        old_3.release_version = '4.1'
        observed = []

        def check_published(host):
            observed.append((host, cluster.metadata.get_host(endpoints[1]),
                             cluster.metadata.get_host(endpoints[2])))
            assert cluster.metadata.get_host_by_host_id(HOST_ID_2) is not old_2
            assert cluster.metadata.get_host_by_host_id(HOST_ID_3) is not old_3
            assert cluster.metadata.get_host_by_host_id(HOST_ID_2).broadcast_rpc_address == '10.0.0.2'
            assert cluster.metadata.get_host_by_host_id(HOST_ID_3).release_version == '4.1'

        listener = Mock()
        listener.on_remove.side_effect = check_published
        cluster.register_listener(listener)
        cluster.on_add = Mock()

        new_2, new_3 = cluster.replace_hosts_endpoints([
            (old_2, endpoints[1], None, None),
            (old_3, endpoints[2], None, None)])

        assert observed == [(old_2, new_2, new_3), (old_3, new_2, new_3)]
        assert old_2._is_removed and old_3._is_removed
        assert cluster.metadata.get_host(endpoints[0]) is None
        assert cluster.on_add.call_args_list == [
            call(new_2, refresh_nodes=False, reconcile_pools_on_failure=True),
            call(new_3, refresh_nodes=False, reconcile_pools_on_failure=True)]

    def test_batch_move_continues_adds_and_reconnects_after_add_failure(self):
        cluster = Cluster(load_balancing_policy=RoundRobinPolicy())
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        cluster.scheduler.schedule = Mock(return_value=True)
        cluster.scheduler.schedule_unique = Mock()
        endpoints = [DefaultEndPoint('192.168.1.%s' % i)
                     for i in (1, 2, 3)]
        old_2, _ = cluster.add_host(endpoints[0], signal=False, host_id=HOST_ID_2)
        old_3, _ = cluster.add_host(endpoints[1], signal=False, host_id=HOST_ID_3)
        connection = Mock()
        connection._control_connection_host = old_2
        cluster.control_connection._connection = connection
        cluster.control_connection.reconnect = Mock()
        real_on_add = cluster.on_add
        real_policy_add = cluster.profile_manager.on_add
        added = []
        failed_once = [False]

        def fail_first_policy_add(host):
            if host.host_id == HOST_ID_2 and not failed_once[0]:
                failed_once[0] = True
                raise RuntimeError('first addition failed')
            return real_policy_add(host)

        def record_add(host, *args, **kwargs):
            added.append(host)
            return real_on_add(host, *args, **kwargs)

        cluster.profile_manager.on_add = Mock(side_effect=fail_first_policy_add)
        cluster.on_add = Mock(side_effect=record_add)
        with self.assertLogs('cassandra.cluster', level='ERROR'):
            new_2, new_3 = cluster.replace_hosts_endpoints([
                (old_2, endpoints[1], None, None),
                (old_3, endpoints[2], None, None)])

        assert added == [new_2, new_3]
        assert old_2._is_removed and old_3._is_removed
        assert cluster.metadata.get_host_by_host_id(HOST_ID_2) is new_2
        assert cluster.metadata.get_host_by_host_id(HOST_ID_3) is new_3
        assert new_3.is_up
        assert new_3 in cluster.profile_manager.default.load_balancing_policy.make_query_plan()
        assert new_2._endpoint_add_retry_pending
        cluster.control_connection.reconnect.assert_called_once_with()

        # A subsequent topology result observes the same endpoints. It must
        # queue the retry without blocking token-map rebuild on query prep.
        refreshed_connection = MockConnection()
        refreshed_connection.peer_results[1][0][0] = '192.168.1.2'
        refreshed_connection.peer_results[1][1][0] = '192.168.1.3'
        refreshed_connection.wait_for_responses.return_value = _node_meta_results(
            refreshed_connection.local_results,
            refreshed_connection.peer_results)
        cluster.control_connection._connection = refreshed_connection
        cluster.control_connection.refresh_node_list_and_token_map()

        assert added.count(new_2) == 1
        assert new_2._endpoint_add_retry_pending
        assert cluster.metadata.token_map is not None
        cluster.scheduler.schedule_unique.assert_called_once_with(
            0, cluster.retry_failed_endpoint_add, new_2)
        cluster.scheduler.schedule_unique.call_args.args[1](
            *cluster.scheduler.schedule_unique.call_args.args[2:])

        # Retry delivery retains its original admission generation and enters
        # the ADD handler directly, without admitting a newer public event.
        assert [entry.args[0] for entry in
                cluster.profile_manager.on_add.call_args_list].count(new_2) == 2
        assert not new_2._endpoint_add_retry_pending
        assert new_2.is_up
        assert new_2 in cluster.profile_manager.default.load_balancing_policy.make_query_plan()
        assert cluster.metadata.get_host_by_host_id(HOST_ID_2) is new_2

    def test_failed_move_add_schedules_recovery_without_topology_refresh(self):
        cluster = Cluster(load_balancing_policy=RoundRobinPolicy())
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        cluster.scheduler.schedule = Mock(return_value=True)
        old, _ = cluster.add_host(
            DefaultEndPoint('192.168.1.1'), signal=False, host_id=HOST_ID_2)
        real_policy_add = cluster.profile_manager.on_add
        failed = [False]

        def fail_once(host):
            if not failed[0]:
                failed[0] = True
                raise RuntimeError('policy callback failed')
            return real_policy_add(host)

        cluster.profile_manager.on_add = Mock(side_effect=fail_once)
        with self.assertLogs('cassandra.cluster', level='ERROR'):
            replacement = cluster.replace_host_endpoint(
                old, DefaultEndPoint('192.168.1.9'))

        cluster.scheduler.schedule.assert_called_once_with(
            1, cluster.retry_failed_endpoint_add, replacement)
        assert replacement._endpoint_add_retry_pending
        cluster.scheduler.schedule.call_args.args[1](
            *cluster.scheduler.schedule.call_args.args[2:])

        assert replacement.is_up
        assert not replacement._endpoint_add_retry_pending
        assert replacement in cluster.profile_manager.default.load_balancing_policy.make_query_plan()

    def test_endpoint_move_retires_old_host_and_pool(self):
        cluster = Cluster(load_balancing_policy=RoundRobinPolicy())
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        cluster._prepare_all_queries = Mock()
        old_endpoint = DefaultEndPoint('192.168.1.1')
        new_endpoint = DefaultEndPoint('192.168.1.9')
        old, _ = cluster.add_host(old_endpoint, signal=False, host_id=HOST_ID_2)
        old.set_up()
        cluster.profile_manager.on_add(old)

        old_pool = Mock(host=old, is_shutdown=False)
        session = new_session_with_pool_state({old: old_pool})
        session.cluster = cluster
        session.is_shutdown = False

        def submit(fn):
            fn()
            future = Future()
            future.set_result(True)
            return future

        session.submit = submit
        session.add_or_renew_pool = Mock(return_value=submit(lambda: None))
        session.update_created_pools = Mock()
        session.shutdown = Mock()
        cluster.sessions.add(session)

        replacement = cluster.replace_host_endpoint(old, new_endpoint)

        assert replacement is not old
        assert replacement.host_id == old.host_id
        assert old._is_removed and old.is_up is False
        assert replacement.is_up is True
        assert cluster.metadata.get_host_by_host_id(HOST_ID_2) is replacement
        assert cluster.metadata.get_host(old_endpoint) is None
        assert cluster.metadata.get_host(new_endpoint) is replacement
        assert old not in session._pools
        old_pool.shutdown.assert_called_once_with()
        session.add_or_renew_pool.assert_called_once_with(
            replacement, is_host_addition=True,
            on_add_reconnection=ANY)
        assert list(cluster.profile_manager.default.load_balancing_policy.make_query_plan()) == [replacement]

    def test_endpoint_move_finishes_after_removal_callback_failures(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        old, _ = cluster.add_host(
            DefaultEndPoint('192.168.1.1'), signal=False, host_id=HOST_ID_2)
        listener = Mock()
        listener.on_remove.side_effect = RuntimeError('listener failed')
        cluster.register_listener(listener)
        session = Mock()
        session.on_remove.side_effect = RuntimeError('session failed')
        cluster.sessions = (session,)
        cluster.control_connection.on_remove = Mock(
            side_effect=RuntimeError('control removal failed'))
        cluster.on_add = Mock()

        with self.assertLogs('cassandra.cluster', level='ERROR'):
            replacement = cluster.replace_host_endpoint(
                old, DefaultEndPoint('192.168.1.9'))

        assert old._is_removed
        assert cluster.metadata.get_host_by_host_id(HOST_ID_2) is replacement
        session.remove_pool.assert_called_once_with(old)
        listener.on_remove.assert_called_once_with(old)
        cluster.on_add.assert_called_once_with(
            replacement, refresh_nodes=False,
            reconcile_pools_on_failure=True)

    def test_same_endpoint_with_new_host_id_removes_old_session_pool(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()

        hosts = []
        for host_id, address in (
                (HOST_ID_1, "192.168.1.0"),
                (HOST_ID_2, "192.168.1.1"),
                (HOST_ID_3, "192.168.1.2")):
            host, _ = cluster.add_host(
                DefaultEndPoint(address), datacenter="dc1", rack="rack1",
                signal=False, host_id=host_id)
            host.set_up()
            hosts.append(host)

        old_host = hosts[1]
        listener = Mock()
        observed_replacement = []

        def check_replacement_visible(removed):
            current = cluster.metadata.get_host(old_host.endpoint)
            observed_replacement.append((removed, current))

        listener.on_remove.side_effect = check_replacement_visible
        cluster.register_listener(listener)
        old_pool = Mock(host=old_host, is_shutdown=False)
        retained_pools = {
            host: Mock(
                host=host, is_shutdown=False,
                host_distance=HostDistance.LOCAL)
            for host in (hosts[0], hosts[2])
        }
        removal_future = Future()
        addition_future = Future()
        session = new_session_with_pool_state(retained_pools)
        session.cluster = cluster
        session._pools[old_host] = old_pool
        session.is_shutdown = False

        def submit(fn, *args, **kwargs):
            fn(*args, **kwargs)
            return removal_future

        session.submit = submit
        session._profile_manager = Mock()
        session._profile_manager.distance.return_value = HostDistance.LOCAL
        session.add_or_renew_pool = Mock(return_value=addition_future)
        session.shutdown = Mock()
        cluster.sessions.add(session)

        connection = MockConnection()
        connection.peer_results[1][0][-1] = HOST_ID_4
        connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                connection.local_results, connection.peer_results))
        control_connection = ControlConnection(cluster, 1, 2, 0, 0)
        control_connection._connection = connection
        cluster.control_connection = control_connection
        control_connection.refresh_node_list_and_token_map()

        assert connection.wait_for_responses.call_count == 1
        assert old_host not in session._pools
        old_pool.shutdown.assert_called_once_with()
        assert cluster.metadata.get_host_by_host_id(HOST_ID_2) is None
        listener.on_remove.assert_called_once_with(old_host)
        replacement = cluster.metadata.get_host_by_host_id(HOST_ID_4)
        assert replacement is not None
        assert observed_replacement == [(old_host, replacement)]
        assert replacement.endpoint == old_host.endpoint
        session.add_or_renew_pool.assert_called_once_with(
            replacement, is_host_addition=True,
            on_add_reconnection=ANY)

        removal_future.set_result(None)
        session.add_or_renew_pool.assert_called_once_with(
            replacement, is_host_addition=True,
            on_add_reconnection=ANY)

        replacement_pool = Mock(
            host=replacement, is_shutdown=False,
            host_distance=HostDistance.LOCAL)
        session._pools[replacement] = replacement_pool
        addition_future.set_result(True)

        assert session._pools[replacement] is replacement_pool

    def test_failed_same_endpoint_replacement_reconciles_surviving_pools(self):
        class ReplacementFirstDCAwareRoundRobinPolicy(
                DCAwareRoundRobinPolicy):
            def on_add(self, host):
                super().on_add(host)
                dc = self._dc(host)
                with self._hosts_lock:
                    current_hosts = self._dc_live_hosts[dc]
                    self._dc_live_hosts[dc] = (host,) + tuple(
                        current_host for current_host in current_hosts
                        if current_host != host)

        cluster = Cluster(
            load_balancing_policy=ReplacementFirstDCAwareRoundRobinPolicy(
                local_dc="dc1", used_hosts_per_remote_dc=1))
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()

        hosts = []
        for host_id, address, datacenter in (
                (HOST_ID_1, "192.168.1.0", "dc1"),
                (HOST_ID_2, "192.168.1.1", "dc2"),
                (HOST_ID_3, "192.168.1.2", "dc2")):
            host, _ = cluster.add_host(
                DefaultEndPoint(address), datacenter=datacenter, rack="rack1",
                signal=False, host_id=host_id)
            host.set_up()
            hosts.append(host)

        local_host, old_host, promoted_host = hosts
        # The custom policy models a policy whose newest host preempts an
        # existing eligible host. Seed the old host last so it starts as the
        # only eligible remote host.
        for host in (local_host, promoted_host, old_host):
            cluster.profile_manager.on_add(host)
        assert cluster.profile_manager.distance(old_host) == HostDistance.REMOTE
        assert cluster.profile_manager.distance(promoted_host) == HostDistance.IGNORED

        old_pool = Mock(
            host=old_host, is_shutdown=False,
            host_distance=HostDistance.REMOTE)
        local_pool = Mock(
            host=local_host, is_shutdown=False,
            host_distance=HostDistance.LOCAL)
        removal_future = Future()
        replacement_future = Future()
        promoted_future = Future()
        session = new_session_with_pool_state(
            {local_host: local_pool, old_host: old_pool})
        session.cluster = cluster
        session.is_shutdown = False

        def submit(fn, *args, **kwargs):
            fn(*args, **kwargs)
            return removal_future

        session.submit = submit
        session._profile_manager = cluster.profile_manager
        def add_or_renew_pool(host, is_host_addition,
                              on_add_reconnection=None,
                              _expected_state=None,
                              _expected_intent=None, _distance=None):
            if is_host_addition:
                assert on_add_reconnection is not None
                assert _expected_state is None
                return replacement_future
            assert host is promoted_host
            assert cluster.profile_manager.distance(host) == HostDistance.REMOTE
            assert _expected_state is not None
            assert _expected_intent is not None
            assert _distance == HostDistance.REMOTE
            return promoted_future

        session.add_or_renew_pool = Mock(side_effect=add_or_renew_pool)
        session.shutdown = Mock()
        cluster.sessions.add(session)

        listener = Mock()
        cluster.register_listener(listener)

        connection = MockConnection()
        connection.peer_results[1][0][3] = "dc2"
        connection.peer_results[1][0][-1] = HOST_ID_4
        connection.peer_results[1][1][3] = "dc2"
        connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                connection.local_results, connection.peer_results))
        control_connection = ControlConnection(cluster, 1, 2, 0, 0)
        control_connection._connection = connection
        cluster.control_connection = control_connection

        control_connection.refresh_node_list_and_token_map()

        replacement = cluster.metadata.get_host_by_host_id(HOST_ID_4)
        assert replacement is not None
        assert cluster.profile_manager.distance(replacement) == HostDistance.REMOTE
        assert cluster.profile_manager.distance(promoted_host) == HostDistance.IGNORED
        session.add_or_renew_pool.assert_called_once_with(
            replacement, is_host_addition=True,
            on_add_reconnection=ANY)

        # Completing removal must not race the replacement with another pool
        # creation attempt.
        removal_future.set_result(None)
        session.add_or_renew_pool.assert_called_once_with(
            replacement, is_host_addition=True,
            on_add_reconnection=ANY)

        replacement_future.set_result(False)

        assert cluster.profile_manager.distance(replacement) == HostDistance.IGNORED
        assert cluster.profile_manager.distance(promoted_host) == HostDistance.REMOTE
        assert replacement.is_currently_reconnecting()
        assert session.add_or_renew_pool.call_args_list == [
            call(replacement, is_host_addition=True,
                 on_add_reconnection=ANY),
            call(promoted_host, False, _expected_state=ANY,
                 _expected_intent=ANY, _distance=HostDistance.REMOTE),
        ]
        listener.on_add.assert_not_called()

    def test_same_control_endpoint_with_new_host_id_does_not_reconnect(self):
        cluster = Cluster()
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()

        old_host, _ = cluster.add_host(
            DefaultEndPoint("192.168.1.0"), datacenter="dc1", rack="rack1",
            signal=False, host_id=HOST_ID_1)

        published_connection = MockConnection()
        candidate_connection = MockConnection()
        host_id_index = candidate_connection.local_results[0].index('host_id')
        candidate_connection.local_results[1][0][host_id_index] = HOST_ID_4
        candidate_connection.wait_for_responses = Mock(
            return_value=_node_meta_results(
                candidate_connection.local_results,
                candidate_connection.peer_results))

        control_connection = ControlConnection(cluster, 1, 2, 0, 0)
        control_connection._connection = published_connection
        control_connection.reconnect = Mock()
        cluster.control_connection = control_connection
        control_connection._refresh_node_list_and_token_map(
            candidate_connection)

        control_connection.reconnect.assert_not_called()
        assert candidate_connection.wait_for_responses.call_count == 1
        assert control_connection._connection is published_connection
        assert cluster.metadata.get_host_by_host_id(HOST_ID_1) is None
        replacement = cluster.metadata.get_host_by_host_id(HOST_ID_4)
        assert replacement is not None
        assert replacement.endpoint == old_host.endpoint

    def test_refresh_nodes_and_tokens_uses_preloaded_results_if_given(self):
        """
        refresh_nodes_and_tokens uses preloaded results if given for shared table queries
        """
        preloaded_results = self._matching_schema_preloaded_results
        self.control_connection._refresh_node_list_and_token_map(self.connection, preloaded_results=preloaded_results)
        meta = self.cluster.metadata
        assert meta.partitioner == 'Murmur3Partitioner'
        assert meta.cluster_name == 'foocluster'

        # check token map
        assert sorted(meta.all_hosts()) == sorted(meta.token_map.keys())
        for token_list in meta.token_map.values():
            assert 3 == len(token_list)

        # check datacenter/rack
        for host in meta.all_hosts():
            assert host.datacenter == "dc1"
            assert host.rack == "rack1"

        # the connection should not have made any queries if given preloaded results
        assert self.connection.wait_for_responses.call_count == 0

    def test_refresh_nodes_and_tokens_no_partitioner(self):
        """
        Test handling of an unknown partitioner.
        """
        # set the partitioner column to None
        self.connection.local_results[1][0][5] = None
        self.control_connection.refresh_node_list_and_token_map()
        meta = self.cluster.metadata
        assert meta.partitioner == None
        assert meta.token_map == {}

    def test_refresh_nodes_and_tokens_add_host(self):
        self.connection.peer_results[1].append(
            ["192.168.1.3", "10.0.0.3", "a", "dc1", "rack1", ["3", "103", "203"], HOST_ID_4]
        )
        self.cluster.scheduler.schedule = lambda delay, f, *args, **kwargs: f(*args, **kwargs)
        self.control_connection.refresh_node_list_and_token_map()
        assert 1 == len(self.cluster.added_hosts)
        assert self.cluster.added_hosts[0].address == "192.168.1.3"
        assert self.cluster.added_hosts[0].datacenter == "dc1"
        assert self.cluster.added_hosts[0].rack == "rack1"
        assert self.cluster.added_hosts[0].host_id == HOST_ID_4

    def test_topology_removal_runs_full_lifecycle_for_endpoint_factories(self):
        for factory in (DefaultEndPointFactory(),
                        SniEndPointFactory('proxy', 9042),
                        ClientRoutesEndPointFactory(Mock(), 9042)):
            with self.subTest(factory=type(factory).__name__):
                policy = DCAwareRoundRobinPolicy(
                    local_dc="dc1", used_hosts_per_remote_dc=1)
                cluster = Cluster(load_balancing_policy=policy)
                self.addCleanup(cluster.shutdown)
                cluster.control_connection.shutdown()
                cluster.endpoint_factory = factory.configure(cluster)
                cluster._prepare_all_queries = Mock()
                connection = MockConnection()
                rows = [dict(zip(connection.local_results[0],
                                 connection.local_results[1][0]))]
                rows += [dict(zip(connection.peer_results[0], row))
                         for row in connection.peer_results[1]]
                rows[1]["data_center"] = "dc2"
                connection.peer_results[1][0][3] = "dc2"
                hosts = []
                for row in rows:
                    host, _ = cluster.add_host(
                        factory.create(row), signal=False,
                        datacenter=row["data_center"], rack=row["rack"],
                        host_id=row['host_id'])
                    host.set_up()
                    cluster.profile_manager.on_add(host)
                    hosts.append(host)
                old = hosts[1]
                pool = Mock(host=old, is_shutdown=False)
                session = new_session_with_pool_state({old: pool})
                session.cluster = cluster
                session.is_shutdown = False

                def submit(fn, *args, **kwargs):
                    fn(*args, **kwargs)
                    future = Future()
                    future.set_result(True)
                    return future

                session.submit = submit
                session.add_or_renew_pool = Mock(
                    return_value=submit(lambda: None))
                session.update_created_pools = Mock()
                session.shutdown = Mock()
                cluster.sessions.add(session)
                listener = Mock()
                cluster.register_listener(listener)
                policy_events = []
                on_remove, on_add = policy.on_remove, policy.on_add
                policy.on_remove = Mock(side_effect=lambda h: (
                    policy_events.append("remove"), on_remove(h)))
                policy.on_add = Mock(side_effect=lambda h: (
                    policy_events.append("add"), on_add(h)))
                order = []
                listener.on_remove.side_effect = lambda h: order.append("remove")
                listener.on_add.side_effect = lambda h: order.append("add")
                connection.endpoint = hosts[0].endpoint
                connection.original_endpoint = hosts[0].endpoint
                connection.peer_results[1][0][-1] = HOST_ID_4
                connection.wait_for_responses = Mock(
                    return_value=_node_meta_results(
                        connection.local_results, connection.peer_results))
                control = ControlConnection(cluster, 1, 2, 0, 0)
                cluster.control_connection = control
                control._connection = connection

                assert control.refresh_node_list_and_token_map()
                assert control.refresh_node_list_and_token_map()

                replacement = cluster.metadata.get_host_by_host_id(HOST_ID_4)
                assert old._is_removed and not old.is_up
                assert old not in session._pools
                pool.shutdown.assert_called_once_with()
                listener.on_remove.assert_called_once_with(old)
                listener.on_add.assert_called_once_with(replacement)
                assert order == ["remove", "add"]
                assert policy_events == ["remove", "add"]
                assert cluster.profile_manager.distance(replacement) == HostDistance.REMOTE
                session.add_or_renew_pool.assert_called_once()
                assert session.add_or_renew_pool.call_args.args[0] is replacement
                assert cluster.metadata.get_host_by_host_id(old.host_id) is None
                if old.endpoint != replacement.endpoint:
                    assert cluster.metadata.get_host(old.endpoint) is None
                assert cluster.metadata.get_host(replacement.endpoint) is replacement
                assert old not in list(
                    cluster.profile_manager.default.load_balancing_policy.make_query_plan())
                assert session.update_created_pools.called
                assert connection.wait_for_responses.call_count == 2

    def test_topology_removal_finishes_after_listener_failure(self):
        cluster = Cluster(load_balancing_policy=RoundRobinPolicy())
        self.addCleanup(cluster.shutdown)
        cluster.control_connection.shutdown()
        for host_id, address in ((HOST_ID_1, '192.168.1.0'),
                                 (HOST_ID_2, '192.168.1.1'),
                                 (HOST_ID_3, '192.168.1.2')):
            host, _ = cluster.add_host(
                DefaultEndPoint(address), signal=False, host_id=host_id)
            host.set_up()
            cluster.profile_manager.on_add(host)
        old = cluster.metadata.get_host_by_host_id(HOST_ID_3)
        reconnector = Mock()
        old.get_and_set_reconnection_handler(reconnector)
        listener = Mock()
        listener.on_remove.side_effect = RuntimeError('listener failed')
        cluster.register_listener(listener)
        control = ControlConnection(cluster, 1, 2, 0, 0)
        cluster.control_connection = control
        control._connection = self.connection
        control.on_remove = Mock()
        del self.connection.peer_results[1][1]
        cluster.metadata.rebuild_token_map = Mock()

        assert control.refresh_node_list_and_token_map()

        assert old._is_removed
        assert cluster.metadata.get_host_by_host_id(HOST_ID_3) is None
        listener.on_remove.assert_called_once_with(old)
        control.on_remove.assert_called_once_with(
            old, trigger_reconciliation=True, refresh_nodes=False)
        reconnector.cancel.assert_called_once_with()
        assert not old.is_currently_reconnecting()
        cluster.metadata.rebuild_token_map.assert_called_once()
        assert old not in cluster.metadata.rebuild_token_map.call_args.args[1]

    def test_refresh_nodes_and_tokens_remove_host(self):
        del self.connection.peer_results[1][1]
        self.control_connection.refresh_node_list_and_token_map()
        assert 1 == len(self.cluster.metadata.removed_hosts)
        assert self.cluster.metadata.removed_hosts[0].address == "192.168.1.2"

    def test_refresh_nodes_and_tokens_timeout(self):

        def bad_wait_for_responses(*args, **kwargs):
            assert kwargs['timeout'] == self.control_connection._timeout
            raise OperationTimedOut()

        self.connection.wait_for_responses = bad_wait_for_responses
        self.control_connection.refresh_node_list_and_token_map()
        self.cluster.executor.submit.assert_called_with(self.control_connection._reconnect)

    @patch('cassandra.cluster.warn')
    def test_refresh_schema_timeout(self, mocked_warn):

        def bad_wait_for_responses(*args, **kwargs):
            self.time.sleep(kwargs['timeout'])
            raise OperationTimedOut()

        self.connection.wait_for_responses = Mock(side_effect=bad_wait_for_responses)
        self.control_connection.refresh_schema()
        assert self.connection.wait_for_responses.call_count == self.cluster.max_schema_agreement_wait / self.control_connection._timeout
        assert self.connection.wait_for_responses.call_args[1]['timeout'] == self.control_connection._timeout
        mocked_warn.assert_not_called()

    def test_handle_topology_change(self):
        event = {
            'change_type': 'NEW_NODE',
            'address': ('1.2.3.4', 9000)
        }
        self.cluster.scheduler.reset_mock()
        self.control_connection._handle_topology_change(event)

        self.cluster.scheduler.schedule_unique.assert_called_once_with(ANY, self.control_connection._refresh_nodes_if_not_up, None)

        event = {
            'change_type': 'REMOVED_NODE',
            'address': ('1.2.3.4', 9000)
        }
        self.cluster.scheduler.reset_mock()
        self.control_connection._handle_topology_change(event)
        self.cluster.scheduler.schedule_unique.assert_called_once_with(ANY, self.cluster.remove_host, None)

        event = {
            'change_type': 'MOVED_NODE',
            'address': ('1.2.3.4', 9000)
        }
        self.cluster.scheduler.reset_mock()
        self.control_connection._handle_topology_change(event)
        self.cluster.scheduler.schedule_unique.assert_called_once_with(ANY, self.control_connection._refresh_nodes_if_not_up, None)

    def test_handle_status_change(self):
        event = {
            'change_type': 'UP',
            'address': ('1.2.3.4', 9000)
        }
        self.cluster.scheduler.reset_mock()
        self.control_connection._handle_status_change(event)
        self.cluster.scheduler.schedule_unique.assert_called_once_with(ANY, self.control_connection.refresh_node_list_and_token_map)

        # do the same with a known Host
        event = {
            'change_type': 'UP',
            'address': ('192.168.1.0', 9042)
        }
        self.cluster.scheduler.reset_mock()
        self.control_connection._handle_status_change(event)
        host = self.cluster.metadata.get_host(DefaultEndPoint('192.168.1.0'))
        self.cluster.scheduler.schedule_unique.assert_called_once_with(ANY, self.cluster.on_up, host)

        self.cluster.scheduler.schedule.reset_mock()
        event = {
            'change_type': 'DOWN',
            'address': ('1.2.3.4', 9000)
        }
        self.control_connection._handle_status_change(event)
        assert not self.cluster.scheduler.schedule.called

        # do the same with a known Host
        event = {
            'change_type': 'DOWN',
            'address': ('192.168.1.0', 9000)
        }
        self.control_connection._handle_status_change(event)
        host = self.cluster.metadata.get_host(DefaultEndPoint('192.168.1.0'))
        assert host is self.cluster.down_host

    def test_handle_schema_change(self):

        change_types = [getattr(SchemaChangeType, attr) for attr in vars(SchemaChangeType) if attr[0] != '_']
        for change_type in change_types:
            event = {
                'target_type': SchemaTargetType.TABLE,
                'change_type': change_type,
                'keyspace': 'ks1',
                'table': 'table1'
            }
            self.cluster.scheduler.reset_mock()
            self.control_connection._handle_schema_change(event)
            self.cluster.scheduler.schedule_unique.assert_called_once_with(ANY, self.control_connection.refresh_schema, **event)

            self.cluster.scheduler.reset_mock()
            event['target_type'] = SchemaTargetType.KEYSPACE
            del event['table']
            self.control_connection._handle_schema_change(event)
            self.cluster.scheduler.schedule_unique.assert_called_once_with(ANY, self.control_connection.refresh_schema, **event)

    def test_refresh_disabled(self):
        cluster = MockCluster()

        schema_event = {
            'target_type': SchemaTargetType.TABLE,
            'change_type': SchemaChangeType.CREATED,
            'keyspace': 'ks1',
            'table': 'table1'
        }

        status_event = {
            'change_type': 'UP',
            'address': ('1.2.3.4', 9000)
        }

        topo_event = {
            'change_type': 'MOVED_NODE',
            'address': ('1.2.3.4', 9000)
        }

        cc_no_schema_refresh = ControlConnection(cluster, 1, -1, 0, 0)
        cluster.scheduler.reset_mock()

        # no call on schema refresh
        cc_no_schema_refresh._handle_schema_change(schema_event)
        assert not cluster.scheduler.schedule.called
        assert not cluster.scheduler.schedule_unique.called

        # topo and status changes as normal
        cc_no_schema_refresh._handle_status_change(status_event)
        cc_no_schema_refresh._handle_topology_change(topo_event)
        cluster.scheduler.schedule_unique.assert_has_calls([call(ANY, cc_no_schema_refresh.refresh_node_list_and_token_map),
                                                            call(ANY, cc_no_schema_refresh._refresh_nodes_if_not_up, None)])

        cc_no_topo_refresh = ControlConnection(cluster, 1, 0, -1, 0)
        cluster.scheduler.reset_mock()

        # no call on topo refresh
        cc_no_topo_refresh._handle_topology_change(topo_event)
        assert not cluster.scheduler.schedule.called
        assert not cluster.scheduler.schedule_unique.called

        # schema and status change refresh as normal
        cc_no_topo_refresh._handle_status_change(status_event)
        cc_no_topo_refresh._handle_schema_change(schema_event)
        cluster.scheduler.schedule_unique.assert_has_calls([call(ANY, cc_no_topo_refresh.refresh_node_list_and_token_map),
                                                            call(0.0, cc_no_topo_refresh.refresh_schema,
                                                                 **schema_event)])

    def test_refresh_nodes_and_tokens_add_host_detects_port(self):
        del self.connection.peer_results[:]
        self.connection.peer_results.extend(self.connection.peer_results_v2)
        self.connection.peer_results[1].append(
            ["192.168.1.3", 555, "10.0.0.3", 666, "a", "dc1", "rack1", ["3", "103", "203"], HOST_ID_4]
        )
        self.connection.wait_for_responses = Mock(return_value=_node_meta_results(
            self.connection.local_results, self.connection.peer_results))
        self.cluster.scheduler.schedule = lambda delay, f, *args, **kwargs: f(*args, **kwargs)
        self.control_connection.refresh_node_list_and_token_map()
        assert 1 == len(self.cluster.added_hosts)
        assert self.cluster.added_hosts[0].endpoint.address == "192.168.1.3"
        assert self.cluster.added_hosts[0].endpoint.port == 555
        assert self.cluster.added_hosts[0].broadcast_rpc_address == "192.168.1.3"
        assert self.cluster.added_hosts[0].broadcast_rpc_port == 555
        assert self.cluster.added_hosts[0].broadcast_address == "10.0.0.3"
        assert self.cluster.added_hosts[0].broadcast_port == 666
        assert self.cluster.added_hosts[0].datacenter == "dc1"
        assert self.cluster.added_hosts[0].rack == "rack1"

    def test_refresh_nodes_and_tokens_add_host_detects_invalid_port(self):
        del self.connection.peer_results[:]
        self.connection.peer_results.extend(self.connection.peer_results_v2)
        self.connection.peer_results[1].append(
            ["192.168.1.3", -1, "10.0.0.3", 0, "a", "dc1", "rack1", ["3", "103", "203"], HOST_ID_4]
        )
        self.connection.wait_for_responses = Mock(return_value=_node_meta_results(
            self.connection.local_results, self.connection.peer_results))
        self.cluster.scheduler.schedule = lambda delay, f, *args, **kwargs: f(*args, **kwargs)
        self.control_connection.refresh_node_list_and_token_map()
        assert 1 == len(self.cluster.added_hosts)
        assert self.cluster.added_hosts[0].endpoint.address == "192.168.1.3"
        assert self.cluster.added_hosts[0].endpoint.port == 9042  # fallback default
        assert self.cluster.added_hosts[0].broadcast_rpc_address == "192.168.1.3"
        assert self.cluster.added_hosts[0].broadcast_rpc_port == None
        assert self.cluster.added_hosts[0].broadcast_address == "10.0.0.3"
        assert self.cluster.added_hosts[0].broadcast_port == None
        assert self.cluster.added_hosts[0].datacenter == "dc1"
        assert self.cluster.added_hosts[0].rack == "rack1"


class EventTimingTest(unittest.TestCase):
    """
    A simple test to validate that event scheduling happens in order
    Added for PYTHON-358
    """
    def setUp(self):
        self.cluster = MockCluster()
        self.connection = MockConnection()
        self.time = FakeTime()

        # Use 2 for the schema_event_refresh_window which is what we would normally default to.
        self.control_connection = ControlConnection(self.cluster, 1, 2, 0, 0)
        self.control_connection._connection = self.connection
        self.control_connection._time = self.time

    def test_event_delay_timing(self):
        """
        Submits a wide array of events make sure that each is scheduled to occur in the order they were received
        """
        prior_delay = 0
        for _ in range(100):
            for change_type in ('CREATED', 'DROPPED', 'UPDATED'):
                event = {
                    'change_type': change_type,
                    'keyspace': '1',
                    'table': 'table1'
                }
                # This is to increment the fake time, we don't actually sleep here.
                self.time.sleep(.001)
                self.cluster.scheduler.reset_mock()
                self.control_connection._handle_schema_change(event)
                self.cluster.scheduler.mock_calls
                # Grabs the delay parameter from the scheduler invocation
                current_delay = self.cluster.scheduler.mock_calls[0][1][0]
                assert prior_delay < current_delay
                prior_delay = current_delay


@pytest.mark.parametrize('legacy', [False, True])
@pytest.mark.parametrize(
    'unknown, fail_contact', [(False, False), (True, False), (True, True)])
def test_control_connection_policy_uses_current_endpoints(legacy, unknown,
                                                          fail_contact):
    current = Host('127.0.0.1', SimpleConvictionPolicy, host_id=uuid.uuid4())
    cached = Host('127.0.0.2', SimpleConvictionPolicy,
                  host_id=uuid.uuid4() if unknown else current.host_id)
    policy = Mock(spec=RoundRobinPolicy)
    policy.make_query_plan.return_value = iter([cached])
    kwargs = {'load_balancing_policy': policy} if legacy else {
        'execution_profiles': {EXEC_PROFILE_DEFAULT: ExecutionProfile(
            load_balancing_policy=policy)}}
    with Cluster(protocol_version=4, **kwargs) as cluster:
        cluster.metadata.add_or_return_host(current)
        cluster.endpoints_resolved = [cached.endpoint if fail_contact else
                                      DefaultEndPoint('127.0.0.3')]
        control = cluster.control_connection
        with patch.object(control, '_try_connect') as connect:
            endpoint_failure = ConnectionException('Contact point unavailable')
            if fail_contact:
                connect.side_effect = endpoint_failure
            connection, errors = control._try_connect_to_hosts()

        if fail_contact:
            assert connection is None
            assert len(errors) == 2
            assert errors[str(cached.endpoint)] is endpoint_failure
            assert any('Host ID' in str(error) for error in errors.values())

        connect.assert_called_once_with(
            cluster.endpoints_resolved[0] if unknown else current.endpoint)
