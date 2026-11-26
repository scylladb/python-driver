# Copyright 2026 ScyllaDB, Inc.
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

import socket
import ssl
import unittest
import uuid
from unittest.mock import Mock, patch

from cassandra.client_routes import (
    ClientRouteProxy,
    ClientRoutesChangeType,
    ClientRoutesConfig,
    _RouteStore,
    _Route,
    _ClientRoutesHandler
)
from cassandra.connection import ClientRoutesEndPoint, ClientRoutesEndPointFactory
from cassandra.cluster import Cluster, ShardAwareOptions


def _routes_for_query(query, params, routes):
    connection_filter, _, host_filter = query.partition(' AND host_id')
    count = connection_filter.count('?')
    connection_ids = {p.decode('utf-8') for p in params[:count]}
    host_ids = {uuid.UUID(bytes=p) for p in params[count:]}
    return [route for route in routes
            if route.connection_id in connection_ids
            and (not host_filter or route.host_id in host_ids)]


def _routes_query_response(message, routes):
    selected = _routes_for_query(message.query, message.query_params, routes)
    return Mock(
        column_names=[
            'connection_id', 'host_id', 'address', 'port', 'tls_port'],
        parsed_rows=[(r.connection_id, r.host_id, r.address, r.port, r.port)
                     for r in selected])


class TestClientRouteProxy(unittest.TestCase):

    def test_endpoint_none_connection_id(self):
        with self.assertRaises(ValueError):
            ClientRouteProxy(None)


class TestClientRoutesConfig(unittest.TestCase):

    def test_config_with_proxies(self):
        ep1 = ClientRouteProxy(str(uuid.uuid4()), "10.0.0.1")
        ep2 = ClientRouteProxy(str(uuid.uuid4()), "10.0.0.2")
        config = ClientRoutesConfig([ep1, ep2])
        self.assertEqual(len(config.proxies), 2)

    def test_config_empty_proxies(self):
        with self.assertRaises(ValueError):
            ClientRoutesConfig([])

    def test_config_invalid_proxy_type(self):
        with self.assertRaises(TypeError):
            ClientRoutesConfig(["not-a-proxy"])

    def test_advanced_shard_awareness_defaults_to_false(self):
        config = ClientRoutesConfig([ClientRouteProxy(str(uuid.uuid4()))])
        self.assertIs(config.advanced_shard_awareness, False)

    def test_advanced_shard_awareness_can_be_enabled(self):
        config = ClientRoutesConfig([ClientRouteProxy(str(uuid.uuid4()))],
                                    advanced_shard_awareness=True)
        self.assertIs(config.advanced_shard_awareness, True)
        self.assertIn("advanced_shard_awareness=True", repr(config))

    def test_advanced_shard_awareness_must_be_bool(self):
        for value in (None, 1, "true"):
            with self.subTest(value=value):
                with self.assertRaises(TypeError):
                    ClientRoutesConfig([ClientRouteProxy(str(uuid.uuid4()))],
                                       advanced_shard_awareness=value)


class TestClientRoutesShardAwareOptions(unittest.TestCase):
    """How ClientRoutesConfig.advanced_shard_awareness maps onto Cluster.shard_aware_options."""

    def _cluster(self, advanced_shard_awareness, **kwargs):
        config = ClientRoutesConfig([ClientRouteProxy(str(uuid.uuid4()), "10.0.0.1")],
                                    advanced_shard_awareness=advanced_shard_awareness)
        cluster = Cluster(contact_points=["10.0.0.1"], client_routes_config=config, **kwargs)
        self.addCleanup(cluster.shutdown)
        return cluster

    def test_disabled_by_default(self):
        config = ClientRoutesConfig([ClientRouteProxy(str(uuid.uuid4()), "10.0.0.1")])
        cluster = Cluster(contact_points=["10.0.0.1"], client_routes_config=config)
        self.addCleanup(cluster.shutdown)
        self.assertTrue(cluster.shard_aware_options.disable_shardaware_port)
        self.assertFalse(cluster.shard_aware_options.disable)

    def test_disabled_when_false(self):
        cluster = self._cluster(advanced_shard_awareness=False)
        self.assertTrue(cluster.shard_aware_options.disable_shardaware_port)
        self.assertFalse(cluster.shard_aware_options.disable)

    def test_enabled_keeps_shard_aware_port(self):
        cluster = self._cluster(advanced_shard_awareness=True)
        self.assertFalse(cluster.shard_aware_options.disable_shardaware_port)
        self.assertFalse(cluster.shard_aware_options.disable)

    def test_explicit_shard_aware_options_take_precedence(self):
        cluster = self._cluster(advanced_shard_awareness=True,
                                shard_aware_options=dict(disable_shardaware_port=True))
        self.assertTrue(cluster.shard_aware_options.disable_shardaware_port)

        cluster = self._cluster(advanced_shard_awareness=True,
                                shard_aware_options=dict(disable=True))
        self.assertTrue(cluster.shard_aware_options.disable)

    def test_disabling_does_not_mutate_user_options(self):
        user_options = ShardAwareOptions()
        cluster = self._cluster(advanced_shard_awareness=False, shard_aware_options=user_options)
        self.assertTrue(cluster.shard_aware_options.disable_shardaware_port)
        self.assertFalse(user_options.disable_shardaware_port)



class TestRouteStore(unittest.TestCase):

    def test_get_by_host_id(self):
        routes = _RouteStore()
        host_id = uuid.uuid4()
        route = _Route(
            connection_id=str(uuid.uuid4()),
            host_id=host_id,
            address="example.com",
            port=9042,
        )

        routes.update([route])

        retrieved = routes.get_by_host_id(host_id)
        self.assertEqual(retrieved.host_id, host_id)
        self.assertEqual(retrieved.address, "example.com")

    def test_merge_routes(self):
        routes = _RouteStore()
        host_id1 = uuid.uuid4()
        host_id2 = uuid.uuid4()

        route1 = _Route(
            connection_id=str(uuid.uuid4()), host_id=host_id1,
            address="host1.com", port=9042,
        )

        route2 = _Route(
            connection_id=str(uuid.uuid4()), host_id=host_id2,
            address="host2.com", port=9042,
        )

        routes.update([route1])
        routes.merge([route2], affected_host_ids={host_id2})

        self.assertIsNotNone(routes.get_by_host_id(host_id1))
        self.assertIsNotNone(routes.get_by_host_id(host_id2))

    def test_merge_deletes_affected_host_with_no_new_route(self):
        """When an affected host_id has no corresponding new route, it should be removed."""
        store = _RouteStore()
        host_id1 = uuid.uuid4()
        host_id2 = uuid.uuid4()
        conn_id = str(uuid.uuid4())

        store.update([
            _Route(connection_id=conn_id, host_id=host_id1, address="a.com", port=9042),
            _Route(connection_id=conn_id, host_id=host_id2, address="b.com", port=9042),
        ])
        self.assertIsNotNone(store.get_by_host_id(host_id1))
        self.assertIsNotNone(store.get_by_host_id(host_id2))

        # Merge with host_id2 affected but no new route for it → deletion
        store.merge([], affected_host_ids={host_id2})

        self.assertIsNotNone(store.get_by_host_id(host_id1))
        self.assertIsNone(store.get_by_host_id(host_id2))

    def test_select_preferred_routes_keeps_existing_connection_id(self):
        """When multiple connection_ids provide routes for the same host_id,
        the one already in use should be preferred."""
        store = _RouteStore()
        host_id = uuid.uuid4()
        conn_a = "conn-a"
        conn_b = "conn-b"

        # Populate store with conn_a for host_id
        store.update([_Route(connection_id=conn_a, host_id=host_id, address="a.com", port=9042)])
        self.assertEqual(store.get_by_host_id(host_id).connection_id, conn_a)

        # Update with both conn_a and conn_b for the same host_id
        store.update([
            _Route(connection_id=conn_b, host_id=host_id, address="b.com", port=9042),
            _Route(connection_id=conn_a, host_id=host_id, address="a-new.com", port=9042),
        ])
        # conn_a should be preferred since it was already in use
        result = store.get_by_host_id(host_id)
        self.assertEqual(result.connection_id, conn_a)
        self.assertEqual(result.address, "a-new.com")

    def test_select_preferred_routes_falls_back_when_existing_gone(self):
        """When the existing connection_id is no longer among candidates,
        the first candidate should be selected."""
        store = _RouteStore()
        host_id = uuid.uuid4()

        store.update([_Route(connection_id="old-conn", host_id=host_id, address="old.com", port=9042)])

        # Update only has new connection_ids
        store.update([
            _Route(connection_id="new-a", host_id=host_id, address="a.com", port=9042),
            _Route(connection_id="new-b", host_id=host_id, address="b.com", port=9042),
        ])
        result = store.get_by_host_id(host_id)
        self.assertEqual(result.connection_id, "new-a")


class TestPartialRouteChanges(unittest.TestCase):

    def setUp(self):
        self.host_id = uuid.uuid4()
        self.other_host_id = uuid.uuid4()
        self.handler = _ClientRoutesHandler(ClientRoutesConfig([
            ClientRouteProxy('conn-a'), ClientRouteProxy('conn-b'),
        ]))
        self.route_a = _Route('conn-a', self.host_id, 'a.example.com', 9042)
        self.route_b = _Route('conn-b', self.host_id, 'b.example.com', 9142)
        self.other_route = _Route(
            'conn-a', self.other_host_id, 'other.example.com', 9042)
        self.handler._routes.update([self.route_a, self.other_route])
        self.table_routes = [self.route_a, self.route_b, self.other_route]
        self.connection = Mock()
        self.connection.wait_for_response.side_effect = self.query_routes

    def query_routes(self, message, timeout):
        return _routes_query_response(message, self.table_routes)

    def change(self, connection_ids, host_ids):
        self.handler.handle_client_routes_change(
            self.connection, 5.0, ClientRoutesChangeType.UPDATE_NODES,
            connection_ids, [str(h) for h in host_ids])

    def test_selected_route_deletion_uses_remaining_configured_route(self):
        self.table_routes.remove(self.route_a)
        self.change(['conn-a'], [self.host_id])
        self.assertEqual(
            self.handler._routes.get_by_host_id(self.host_id), self.route_b)
        self.assertEqual(
            self.handler._routes.get_by_host_id(self.other_host_id),
            self.other_route)

    def test_selected_route_address_and_port_are_refreshed(self):
        updated = _Route('conn-a', self.host_id, 'a-new.example.com', 9242)
        self.table_routes = [self.route_b, updated, self.other_route]
        self.change(['conn-b'], [self.host_id])
        self.assertEqual(
            self.handler._routes.get_by_host_id(self.host_id), updated)

    def test_removing_all_configured_routes_deletes_only_affected_host(self):
        self.table_routes = [
            _Route('unconfigured', self.host_id, 'ignored.example.com', 9042),
            self.other_route,
        ]
        self.change(['conn-a'], [self.host_id])
        self.assertIsNone(self.handler._routes.get_by_host_id(self.host_id))
        self.assertEqual(
            self.handler._routes.get_by_host_id(self.other_host_id),
            self.other_route)

    def test_duplicate_pairs_do_not_duplicate_query_hosts(self):
        self.change(['conn-b', 'conn-b'], [self.host_id, self.host_id])
        self.connection.wait_for_response.assert_called_once()
        message = self.connection.wait_for_response.call_args.args[0]
        self.assertEqual(message.query_params.count(self.host_id.bytes), 1)
        self.assertEqual(
            self.handler._routes.get_by_host_id(self.host_id), self.route_a)

    def test_full_refresh_preserves_selection_and_removes_absent_hosts(self):
        self.table_routes = [self.route_b, self.route_a]
        self.change([], [])
        self.assertEqual(
            self.handler._routes.get_by_host_id(self.host_id), self.route_a)
        self.assertIsNone(
            self.handler._routes.get_by_host_id(self.other_host_id))


class TestClientRoutesHandler(unittest.TestCase):

    def setUp(self):
        self.conn_id = uuid.uuid4()
        self.proxy = ClientRouteProxy(str(self.conn_id), "10.0.0.1")
        self.config = ClientRoutesConfig([self.proxy])

    def test_partial_change_preserves_unaffected_selected_route(self):
        host_id = uuid.uuid4()
        conn_a, conn_b = 'conn-a', 'conn-b'
        handler = _ClientRoutesHandler(ClientRoutesConfig([
            ClientRouteProxy(conn_a, 'a.example.com'),
            ClientRouteProxy(conn_b, 'b.example.com'),
        ]))
        route_a = _Route(conn_a, host_id, 'a.example.com', 9042)
        route_b = _Route(conn_b, host_id, 'b.example.com', 9042)
        connection = Mock()

        def query_routes(connection, timeout, query, params):
            # Honor the query boundary, so either fetching all candidates or
            # retaining unaffected route state can satisfy the regression.
            return _routes_for_query(query, params, (route_a, route_b))

        with patch.object(handler, '_execute_routes_query',
                          side_effect=query_routes):
            handler.initialize(connection, timeout=5.0)
            # Defensively ensure setup selects A before applying the event.
            handler._routes.update([route_a, route_b])
            if handler._routes.get_by_host_id(host_id).connection_id != conn_a:
                raise RuntimeError('setup must select route A')
            route_b = _Route(conn_b, host_id, 'b-new.example.com', 9042)
            handler.handle_client_routes_change(
                connection, 5.0, ClientRoutesChangeType.UPDATE_NODES,
                connection_ids=[conn_b], host_ids=[str(host_id)])

        assert handler._routes.get_by_host_id(host_id).connection_id == conn_a

    def test_handler_initialization(self):
        handler = _ClientRoutesHandler(self.config, ssl_enabled=False)
        self.assertIsNotNone(handler)
        self.assertEqual(handler.ssl_enabled, False)

    @patch.object(_ClientRoutesHandler, '_query_all_routes_for_connections')
    def test_initialize(self, mock_query):
        host_id = uuid.uuid4()
        mock_query.return_value = [
            _Route(
                connection_id=self.conn_id,
                host_id=host_id,
                address="node1.example.com",
                port=9042,
            )
        ]

        handler = _ClientRoutesHandler(self.config)
        mock_conn = Mock()

        handler.initialize(mock_conn, timeout=5.0)

        mock_query.assert_called_once()
        route = handler._routes.get_by_host_id(host_id)
        self.assertIsNotNone(route)
        self.assertEqual(route.address, "node1.example.com")

    @patch.object(_ClientRoutesHandler, '_query_routes_for_change_event')
    def test_handle_change_filters_by_configured_connection_ids(self, mock_query):
        """Events with unrelated connection_ids should be ignored."""
        handler = _ClientRoutesHandler(self.config)
        mock_conn = Mock()
        host_id = str(uuid.uuid4())

        # Event with a connection_id NOT in our config → should return early
        handler.handle_client_routes_change(
            mock_conn, 5.0,
            ClientRoutesChangeType.UPDATE_NODES,
            connection_ids=["unrelated-conn-id"],
            host_ids=[host_id],
        )
        mock_query.assert_not_called()

    @patch.object(_ClientRoutesHandler, '_query_routes_for_change_event')
    def test_handle_change_merges_when_host_ids_present(self, mock_query):
        """When host_ids are provided, routes should be merged (not full replace)."""
        handler = _ClientRoutesHandler(self.config)
        mock_conn = Mock()

        existing_host = uuid.uuid4()
        new_host = uuid.uuid4()
        conn_id = str(self.conn_id)

        # Pre-populate a route
        handler._routes.update([
            _Route(connection_id=conn_id, host_id=existing_host, address="old.com", port=9042),
        ])

        mock_query.return_value = [
            _Route(connection_id=conn_id, host_id=new_host, address="new.com", port=9042),
        ]

        handler.handle_client_routes_change(
            mock_conn, 5.0,
            ClientRoutesChangeType.UPDATE_NODES,
            connection_ids=[conn_id],
            host_ids=[str(new_host)],
        )

        # Existing route should still be there (merge, not replace)
        self.assertIsNotNone(handler._routes.get_by_host_id(existing_host))
        self.assertIsNotNone(handler._routes.get_by_host_id(new_host))

    @patch.object(_ClientRoutesHandler, '_query_routes_for_change_event')
    def test_handle_change_preserves_routes_for_unrelated_connection_ids(
            self, mock_query):
        """Mixed events preserve routes for unrelated connections."""
        handler = _ClientRoutesHandler(self.config)
        mock_conn = Mock()

        conn_id = str(self.conn_id)
        changed_host = uuid.uuid4()
        unrelated_host = uuid.uuid4()

        handler._routes.update([
            _Route(connection_id=conn_id, host_id=changed_host,
                   address="old.com", port=9042),
            _Route(connection_id=conn_id, host_id=unrelated_host,
                   address="keep.com", port=9042),
        ])

        mock_query.return_value = [
            _Route(connection_id=conn_id, host_id=changed_host,
                   address="new.com", port=9042),
        ]

        handler.handle_client_routes_change(
            mock_conn, 5.0,
            ClientRoutesChangeType.UPDATE_NODES,
            connection_ids=[conn_id, "unrelated-conn-id"],
            host_ids=[str(changed_host), str(unrelated_host)],
        )

        self.assertEqual(
            handler._routes.get_by_host_id(changed_host).address, "new.com")
        self.assertEqual(
            handler._routes.get_by_host_id(unrelated_host).address, "keep.com")

    def test_handle_change_preserves_preferred_route_for_same_host(self):
        """Retain the chosen route when another connection changes."""
        conn_a = str(uuid.uuid4())
        conn_b = str(uuid.uuid4())
        host_id = uuid.uuid4()
        config = ClientRoutesConfig([
            ClientRouteProxy(conn_a),
            ClientRouteProxy(conn_b),
        ])
        handler = _ClientRoutesHandler(config)
        handler._routes.update([
            _Route(connection_id=conn_b, host_id=host_id,
                   address="current.example.com", port=9042),
        ])

        table_routes = [
            _Route(connection_id=conn_a, host_id=host_id,
                   address="changed.example.com", port=9042),
            _Route(connection_id=conn_b, host_id=host_id,
                   address="current.example.com", port=9042),
        ]

        def wait_for_response(query_msg, timeout):
            return _routes_query_response(query_msg, table_routes)

        mock_conn = Mock()
        mock_conn.wait_for_response.side_effect = wait_for_response

        handler.handle_client_routes_change(
            mock_conn, 5.0,
            ClientRoutesChangeType.UPDATE_NODES,
            connection_ids=[conn_a],
            host_ids=[str(host_id)],
        )

        route = handler._routes.get_by_host_id(host_id)
        self.assertEqual(route.connection_id, conn_b)
        self.assertEqual(route.address, "current.example.com")

    @patch.object(_ClientRoutesHandler, '_query_all_routes_for_connections')
    def test_handle_change_updates_when_no_host_ids(self, mock_query):
        """When no host_ids are provided, routes should be fully replaced."""
        handler = _ClientRoutesHandler(self.config)
        mock_conn = Mock()
        conn_id = str(self.conn_id)

        old_host = uuid.uuid4()
        handler._routes.update([
            _Route(connection_id=conn_id, host_id=old_host, address="old.com", port=9042),
        ])

        new_host = uuid.uuid4()
        mock_query.return_value = [
            _Route(connection_id=conn_id, host_id=new_host, address="new.com", port=9042),
        ]

        handler.handle_client_routes_change(
            mock_conn, 5.0,
            ClientRoutesChangeType.UPDATE_NODES,
            connection_ids=None,
            host_ids=None,
        )

        # Full replace: old_host gone, new_host present
        self.assertIsNone(handler._routes.get_by_host_id(old_host))
        self.assertIsNotNone(handler._routes.get_by_host_id(new_host))

    @patch.object(_ClientRoutesHandler, '_query_routes_for_change_event')
    def test_handle_change_propagates_query_failure(self, mock_query):
        """If _query_routes raises, handle_client_routes_change should propagate."""
        handler = _ClientRoutesHandler(self.config)
        mock_conn = Mock()
        mock_query.side_effect = Exception("network error")

        conn_id = self.proxy.connection_id
        host_id = str(uuid.uuid4())
        route = _Route(conn_id, uuid.UUID(host_id), 'keep.example.com', 9042)
        handler._routes.update([route])
        with self.assertRaises(Exception) as cm:
            handler.handle_client_routes_change(
                mock_conn, 5.0,
                ClientRoutesChangeType.UPDATE_NODES,
                connection_ids=[conn_id],
                host_ids=[host_id],
            )
        self.assertIn("network error", str(cm.exception))
        self.assertEqual(handler._routes.get_all(), [route])

    @patch.object(_ClientRoutesHandler, '_query_all_routes_for_connections')
    def test_initialize_propagates_exception_on_failure(self, mock_query):
        """initialize should propagate exceptions to caller."""
        handler = _ClientRoutesHandler(self.config)
        mock_conn = Mock()
        mock_query.side_effect = Exception("query failed")

        with self.assertRaises(Exception) as ctx:
            handler.initialize(mock_conn, 5.0)
        self.assertIn("query failed", str(ctx.exception))
        self.assertEqual(mock_query.call_count, 1)

    @patch.object(_ClientRoutesHandler, '_query_all_routes_for_connections')
    def test_initialize_keeps_old_routes_on_failure(self, mock_query):
        """On failure, existing routes must be preserved (critical for PL clusters)."""
        handler = _ClientRoutesHandler(self.config)
        mock_conn = Mock()
        host_id = uuid.uuid4()

        # Pre-populate a route
        handler._routes.update([
            _Route(connection_id=str(self.conn_id), host_id=host_id, address="old.com", port=9042),
        ])

        mock_query.side_effect = Exception("query failed")
        with self.assertRaises(Exception):
            handler.initialize(mock_conn, 5.0)

        # Old route must still be there
        self.assertIsNotNone(handler._routes.get_by_host_id(host_id))

    @patch.object(_ClientRoutesHandler, '_query_all_routes_for_connections')
    def test_initialize_updates_routes_on_success(self, mock_query):
        """initialize should update routes on success."""
        handler = _ClientRoutesHandler(self.config)
        mock_conn = Mock()
        host_id = uuid.uuid4()

        mock_query.return_value = [
            _Route(connection_id=str(self.conn_id), host_id=host_id, address="new.com", port=9042),
        ]

        handler.initialize(mock_conn, 5.0)

        self.assertEqual(mock_query.call_count, 1)
        route = handler._routes.get_by_host_id(host_id)
        self.assertIsNotNone(route)
        self.assertEqual(route.address, "new.com")

class TestClientRoutesEndPoint(unittest.TestCase):

    def setUp(self):
        self.conn_id = uuid.uuid4()
        self.proxy = ClientRouteProxy(str(self.conn_id), "10.0.0.1")
        self.config = ClientRoutesConfig([self.proxy])
        self.handler = _ClientRoutesHandler(self.config, ssl_enabled=False)

    def test_resolve_records_whether_a_route_was_used(self):
        """resolve() records which path it took, for the pool to read back."""
        host_id = uuid.uuid4()
        ep = ClientRoutesEndPoint(host_id=host_id, handler=self.handler,
                                  original_address="10.0.0.1", original_port=9042)
        self.assertIsNone(ep._resolved_through_route)
        self.assertEqual(ep.resolve(), ("10.0.0.1", 9042))
        self.assertIs(ep._resolved_through_route, False)
        self.handler._routes.update([
            _Route(connection_id=str(self.conn_id), host_id=host_id,
                   address="10.9.9.9", port=41000),
        ])
        self.assertEqual(ep.resolve(), ("10.9.9.9", 41000))
        self.assertIs(ep._resolved_through_route, True)

    def test_resolve_falls_back_when_no_mapping(self):
        """resolve() should return original address/port when no route mapping exists."""
        host_id = uuid.uuid4()
        ep = ClientRoutesEndPoint(
            host_id=host_id,
            handler=self.handler,
            original_address="10.0.0.1",
            original_port=9042,
        )
        self.assertEqual(ep.resolve(), ("10.0.0.1", 9042))

    def test_original_port_is_part_of_identity(self):
        """Different original ports distinguish endpoints."""
        host_id = uuid.uuid4()
        ep_without_port = ClientRoutesEndPoint(
            host_id=host_id,
            handler=self.handler,
            original_address="10.0.0.1",
        )
        ep_with_port = ClientRoutesEndPoint(
            host_id=host_id,
            handler=self.handler,
            original_address="10.0.0.1",
            original_port=9042,
        )

        self.assertNotEqual(ep_without_port, ep_with_port)
        self.assertEqual(len({ep_without_port, ep_with_port}), 2)
        same = ClientRoutesEndPoint(host_id, self.handler, '10.0.0.1', 9042)
        other_port = ClientRoutesEndPoint(
            host_id, self.handler, '10.0.0.1', 9142)
        self.assertEqual(ep_with_port, same)
        self.assertEqual(hash(ep_with_port), hash(same))
        self.assertEqual(len({ep_with_port, same, other_port}), 2)

    def test_sorting_handles_missing_original_port(self):
        """Ordering should remain deterministic when original_port is None."""
        host_id = uuid.uuid4()
        ep_without_port = ClientRoutesEndPoint(
            host_id=host_id,
            handler=self.handler,
            original_address="10.0.0.1",
        )
        ep_with_port = ClientRoutesEndPoint(
            host_id=host_id,
            handler=self.handler,
            original_address="10.0.0.1",
            original_port=9042,
        )

        self.assertEqual(
            sorted([ep_without_port, ep_with_port]),
            [ep_with_port, ep_without_port],
        )

    @patch('cassandra.client_routes.socket.getaddrinfo',
           return_value=[(socket.AF_INET, socket.SOCK_STREAM, 0, '', ("192.168.1.100", 9042))])
    def test_resolve_returns_address_when_route_exists(self, _mock_getaddrinfo):
        """resolve() should return the DNS-resolved address and port when a route exists."""
        host_id = uuid.uuid4()
        self.handler._routes.update([
            _Route(connection_id=str(self.conn_id), host_id=host_id,
                   address="nlb.example.com", port=9042),
        ])
        ep = ClientRoutesEndPoint(
            host_id=host_id,
            handler=self.handler,
            original_address="10.0.0.1",
            original_port=9042,
        )
        self.assertEqual(ep.resolve(), ("192.168.1.100", 9042))
        _mock_getaddrinfo.assert_called_once_with(
            "nlb.example.com", 9042, socket.AF_UNSPEC, socket.SOCK_STREAM)

    @patch('cassandra.client_routes.socket.getaddrinfo',
           side_effect=socket.gaierror("DNS resolution failed"))
    def test_resolve_host_dns_failure_raises(self, _mock_getaddrinfo):
        """resolve_host should propagate socket.gaierror on DNS failure."""
        host_id = uuid.uuid4()
        self.handler._routes.update([
            _Route(connection_id=str(self.conn_id), host_id=host_id,
                   address="nonexistent.example.com", port=9042),
        ])
        with self.assertRaises(socket.gaierror):
            self.handler.resolve_host(host_id)

    def test_resolve_host_missing_port_raises(self):
        """resolve_host should raise ValueError when route has no port."""
        host_id = uuid.uuid4()
        self.handler._routes.update([
            _Route(connection_id=str(self.conn_id), host_id=host_id,
                   address="host.com", port=0),
        ])
        with self.assertRaises(ValueError):
            self.handler.resolve_host(host_id)


class TestClientRoutesEndPointFactory(unittest.TestCase):

    def setUp(self):
        self.conn_id = uuid.uuid4()
        proxy = ClientRouteProxy(str(self.conn_id), "10.0.0.1")
        self.config = ClientRoutesConfig([proxy])
        self.handler = _ClientRoutesHandler(self.config, ssl_enabled=False)
        self.factory = ClientRoutesEndPointFactory(self.handler, default_port=9042)

    def test_create_from_row(self):
        """Factory should create a ClientRoutesEndPoint from a peers row."""
        host_id = uuid.uuid4()
        row = {
            "host_id": host_id,
            "rpc_address": "10.0.0.5",
            "native_transport_port": 9042,
            "peer": "10.0.0.5",
        }
        ep = self.factory.create(row)
        self.assertIsInstance(ep, ClientRoutesEndPoint)
        self.assertEqual(ep.host_id, host_id)
        self.assertEqual(ep.address, "10.0.0.5")

    def test_create_missing_host_id_raises(self):
        """Factory should raise ValueError when row has no host_id."""
        row = {"rpc_address": "10.0.0.5", "native_transport_port": 9042}
        with self.assertRaises(ValueError):
            self.factory.create(row)

class TestClientRoutesSSLValidation(unittest.TestCase):

    def test_check_hostname_with_ssl_context_raises(self):
        """Cluster should reject check_hostname=True with client_routes_config."""
        ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self.assertTrue(ssl_ctx.check_hostname)

        config = ClientRoutesConfig(
            proxies=[ClientRouteProxy(str(uuid.uuid4()), "10.0.0.1")]
        )
        with self.assertRaises(ValueError) as cm:
            Cluster(
                contact_points=["10.0.0.1"],
                ssl_context=ssl_ctx,
                client_routes_config=config,
            )
        self.assertIn("check_hostname", str(cm.exception))
        self.assertIn("connectivity/client-routes.html#tls", str(cm.exception))

    def test_check_hostname_with_ssl_options_raises(self):
        """Cluster should reject check_hostname=True in ssl_options with client_routes_config."""
        config = ClientRoutesConfig(
            proxies=[ClientRouteProxy(str(uuid.uuid4()), "10.0.0.1")]
        )
        with self.assertRaises(ValueError) as cm:
            Cluster(
                contact_points=["10.0.0.1"],
                ssl_options={'check_hostname': True},
                client_routes_config=config,
            )
        self.assertIn("check_hostname", str(cm.exception))
        self.assertIn("connectivity/client-routes.html#tls", str(cm.exception))

    def test_disabled_check_hostname_with_client_routes_ok(self):
        """Cluster should allow check_hostname=False with client_routes_config."""
        ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ssl_ctx.check_hostname = False

        config = ClientRoutesConfig(
            proxies=[ClientRouteProxy(str(uuid.uuid4()), "10.0.0.1")]
        )
        # Should not raise
        cluster = Cluster(
            contact_points=["10.0.0.1"],
            ssl_context=ssl_ctx,
            client_routes_config=config,
        )
        cluster.shutdown()

    def test_no_ssl_with_client_routes_ok(self):
        """Cluster should allow client_routes_config without SSL."""
        config = ClientRoutesConfig(
            proxies=[ClientRouteProxy(str(uuid.uuid4()), "10.0.0.1")]
        )
        # Should not raise
        cluster = Cluster(
            contact_points=["10.0.0.1"],
            client_routes_config=config,
        )
        cluster.shutdown()


if __name__ == '__main__':
    unittest.main()
