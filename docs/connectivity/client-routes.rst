.. _client-routes:

Client Routes (Private Networking)
==================================

Private-network services such as AWS PrivateLink and GCP Private Service
Connect can expose ScyllaDB nodes through proxy endpoints. The addresses that
the nodes advertise to each other are not necessarily reachable from the
application network. Client Routes lets the driver map each discovered node to
its reachable proxy address and port.

How Client Routes works
-----------------------

Each private connection is selected by a connection ID. A managed platform
may supply this value; for a self-managed connection, choose a stable ID. The
same value must be present in both the driver's
:class:`~cassandra.client_routes.ClientRouteProxy` and the corresponding
``system.client_routes`` rows. For every cluster node, the table associates
that connection ID and the node's host ID with a proxy address and ports.

When Client Routes is configured, the driver:

#. Loads matching rows from ``system.client_routes`` after establishing the
   control connection and whenever that connection is re-established.
#. Resolves discovered nodes through those rows before opening connections.
#. Subscribes to ``CLIENT_ROUTES_CHANGE`` events and updates affected routes
   when the table changes.

Client Routes requires scylla-driver 3.29.9 or later and ScyllaDB 2026.1 or
later. All cluster nodes must support the ScyllaDB Client Routes feature.

Basic usage
-----------

Obtain or choose the connection ID, and obtain the discovery endpoint from the
provider. The following GCP Private Service Connect example uses the endpoint
only to make the initial connection; the driver then uses the per-node ports
from ``system.client_routes``.

.. code-block:: python

    from cassandra.client_routes import ClientRouteProxy, ClientRoutesConfig
    from cassandra.cluster import Cluster

    client_routes = ClientRoutesConfig(
        proxies=[ClientRouteProxy("connection-id-from-provider")]
    )

    cluster = Cluster(
        contact_points=["endpoint.cluster-1.scylladb.com"],
        port=9000,
        client_routes_config=client_routes,
    )
    session = cluster.connect()

The contact-point port is the discovery port supplied for the private
connection. It does not replace the node-specific ``port`` or ``tls_port``
values stored in the route table.

Configure authentication as described in :doc:`../security`. A
:class:`~cassandra.auth.PlainTextAuthProvider` sends credentials without
encryption unless TLS is enabled; see the TLS configuration below before using
it across an untrusted network.

Multiple connection IDs
-----------------------

Pass every connection ID that the application can use, for example one for
each availability zone:

.. code-block:: python

    from cassandra.client_routes import ClientRouteProxy, ClientRoutesConfig

    client_routes = ClientRoutesConfig(
        proxies=[
            ClientRouteProxy("connection-id-zone-a"),
            ClientRouteProxy("connection-id-zone-b"),
        ]
    )

The driver filters route-table rows to the configured IDs and stores one route
per node. If multiple configured IDs have a row for the same node, it keeps the
currently selected connection ID while that ID remains available; otherwise,
it uses the first matching row returned by ScyllaDB, not the order in
``proxies``. It does not select routes by availability zone or fail over to
another connection ID after a connection failure.

Override proxy addresses
------------------------

Set ``connection_addr_override`` when every route for a connection ID must use
a different DNS name or IP address. If explicit contact points are omitted,
the override is also used for the initial connection:

.. code-block:: python

    from cassandra.client_routes import ClientRouteProxy, ClientRoutesConfig
    from cassandra.cluster import Cluster

    proxy = ClientRouteProxy(
        connection_id="connection-id-from-provider",
        connection_addr_override="private-endpoint.example.com",
    )
    client_routes = ClientRoutesConfig(proxies=[proxy])

    cluster = Cluster(
        port=9000,
        client_routes_config=client_routes,
    )
    session = cluster.connect()

The override changes the address, not the node-specific route-table port. If
``contact_points`` is set explicitly, those addresses remain the initial
contact points while the override still applies to matching discovered-node
routes.

Provision routes on self-managed clusters
-----------------------------------------

ScyllaDB Cloud or the network provider normally provisions these mappings. Do
not replace provider-managed routes unless its instructions require it.

Operators of self-managed clusters can upsert mappings through the ScyllaDB
admin REST API. Each entry maps one ``connection_id`` and node ``host_id`` to
the proxy address and that node's ports. Run ``nodetool status`` to list each
node's host ID, then match each ID to the proxy listener that forwards to that
same node. For example:

.. code-block:: bash

    curl --fail-with-body --request POST \
      --header 'Content-Type: application/json' \
      --header 'Accept: application/json' \
      --data '[
        {
          "connection_id": "psc-connection-1",
          "host_id": "00000000-0000-0000-0000-000000000001",
          "address": "endpoint.cluster-1.scylladb.com",
          "port": 9001,
          "tls_port": 9101
        },
        {
          "connection_id": "psc-connection-1",
          "host_id": "00000000-0000-0000-0000-000000000002",
          "address": "endpoint.cluster-1.scylladb.com",
          "port": 9002,
          "tls_port": 9102
        },
        {
          "connection_id": "psc-connection-1",
          "host_id": "00000000-0000-0000-0000-000000000003",
          "address": "endpoint.cluster-1.scylladb.com",
          "port": 9003,
          "tls_port": 9103
        }
      ]' \
      http://127.0.0.1:10000/v2/client-routes

Port 10000 is ScyllaDB's default admin API port, not a driver or proxy port.
Run this command on a ScyllaDB node and replace the address, host IDs, and ports
with values for the deployment. A non-TLS driver uses ``port``; a TLS-enabled
driver uses ``tls_port``.

Verify the stored mappings before starting a private-only client:

.. code-block:: bash

    curl --fail --header 'Accept: application/json' \
      http://127.0.0.1:10000/v2/client-routes

``system.client_routes`` has a node-local view, and applying a cluster-wide
update can lag briefly. Run the GET request on every ScyllaDB node until every
response contains the configured connection ID and the correct host ID and
proxy port for every node. Starting with an incomplete map can make the driver
fall back to node addresses that the private application network cannot reach.

TLS
---

Client Routes supports TLS and selects ``tls_port`` from each matching route.
Every usable route row must therefore define ``tls_port``. Rows without it are
skipped. If at least one valid route remains, a node left without a valid route
falls back to its advertised address and ``Cluster.port``. If every returned
route row is invalid, the control-connection attempt fails with an
``All N route rows failed validation`` error.
Certificate-chain validation can remain enabled, but hostname verification is
not currently compatible with proxy addresses. Set
``SSLContext.check_hostname`` to ``False``; :class:`~cassandra.cluster.Cluster`
rejects a Client Routes configuration when it is ``True``.

In ScyllaDB Cloud, a node certificate may contain only that node's broadcast
RPC IP, while the application connects through a proxy address absent from
the certificate. The initial contact point is not translated and has no known
host ID yet, so the driver cannot safely choose a node IP to verify for that
first TLS connection. It therefore does not disable hostname checking
automatically. Configure this mode explicitly if the provider's certificate
does not cover the proxy endpoint.

.. code-block:: python

    import ssl

    from cassandra.client_routes import ClientRouteProxy, ClientRoutesConfig
    from cassandra.cluster import Cluster

    ssl_context = ssl.create_default_context(cafile="/path/to/ca.pem")
    ssl_context.check_hostname = False

    client_routes = ClientRoutesConfig(
        proxies=[ClientRouteProxy("connection-id-from-provider")]
    )
    cluster = Cluster(
        contact_points=["private-endpoint.example.com"],
        port=9100,
        ssl_context=ssl_context,
        client_routes_config=client_routes,
    )

Disabling hostname verification prevents checking that the proxy hostname
matches the node certificate or that the connection reached the intended node.
``ssl.create_default_context`` still requires a certificate signed by the CA
in ``cafile`` in this example. Do not set ``verify_mode`` to ``CERT_NONE``.

Shard awareness
---------------

Client Routes disables advanced shard awareness by default because proxy
infrastructure commonly does not preserve the client source port used to
select a shard. Basic token-aware and shard-aware request routing remains
enabled.

Enable the advanced mode only when the proxy path preserves the required
source-port behavior and the proxy listener at each route's selected ``port``
or ``tls_port`` forwards to that node's configured shard-aware listener
(``19042`` by default without TLS, or the port set by
``native_shard_aware_transport_port_ssl`` with TLS). For example, the proxy can
send a PROXY protocol v2 header carrying the client's source port to the node's
PROXY protocol shard-aware listener, which ScyllaDB 2026.1 and later open on
the port set by ``native_shard_aware_transport_port_proxy_protocol``
(``native_shard_aware_transport_port_ssl_proxy_protocol`` with TLS):

.. code-block:: python

    client_routes = ClientRoutesConfig(
        proxies=[ClientRouteProxy("connection-id-from-provider")],
        advanced_shard_awareness=True,
    )

Client Routes does not substitute the node's advertised shard-aware port for
the route-table port, but the driver opens shard-aware connections only to
nodes that advertise one. ScyllaDB advertises a shard-aware port when
``native_shard_aware_transport_port`` is set, or
``native_shard_aware_transport_port_ssl`` with TLS; its PROXY protocol
listeners alone are not advertised. With TLS and no
``native_shard_aware_transport_port_ssl``, the option has no effect. A node
without a matching route is reached at its own address, and its shard-aware
connections use the advertised shard-aware port, as without Client Routes.

If the driver detects that a connection reached a different shard than
requested, the connection pool it belongs to, one per session and node, stops
choosing source ports for ten minutes. For a connection through a route, the
driver also logs a warning that the route's proxy probably does not carry the
source port. It does so once per connection pool, for as long as the pool
lives; later mismatches through a route in that pool are logged at DEBUG level.
For a connection to a node without a matching route, it logs the driver's
generic shard mismatch warning instead, for each mismatch.

Connections whose source port the driver does not choose rely on the node to
spread them over its shards, which it does only on its regular ports. A proxy
that does not preserve the source port should therefore forward to a regular
port: ``native_transport_port``, or ``native_transport_port_proxy_protocol``
with PROXY protocol v2. With TLS, use ``native_transport_port_ssl`` if it is
set; otherwise ``native_transport_port`` itself serves TLS. PROXY protocol v2
with TLS needs ``native_transport_port_ssl_proxy_protocol``, because
``native_transport_port_proxy_protocol`` accepts only plaintext. Through a
regular port, a pool makes one connection attempt per missing shard when it is
created. The node may assign an attempt a shard that the pool already has, so
some shards can remain missing; the pool makes a further attempt for such a
shard when a request is routed to it. A proxy that forwards to a shard-aware
listener should be used with advanced shard awareness enabled. Otherwise each
connection lands on the shard that its OS-chosen source port maps to, and some
shards may be reached rarely or not at all; Linux, for example, prefers even
source ports for outgoing connections and uses odd ones only once the even ones
run short, so on a node with an even number of shards the odd ones are seldom
reached.

Fallback and compatibility
--------------------------

If a discovered node has no matching route, the driver falls back to that
node's advertised RPC address and ``Cluster.port``. With ``port=9000`` in the
basic example, the fallback target is the advertised address on port ``9000``.
Mixed direct and proxied nodes therefore require ``Cluster.port`` to match the
nodes' CQL port and the application network to reach every fallback address.
With ``advanced_shard_awareness`` enabled, shard-aware connections to such a
node go to its advertised shard-aware port, so the application network must
reach that port too. In a private-only deployment, provide a route for every
node to prevent connection failures.

Client Routes owns endpoint resolution for discovered nodes. A
``client_routes_config`` cannot be combined with a custom ``endpoint_factory``,
and an ``address_translator`` is not applied to Client Routes endpoints. Use
``connection_addr_override`` when a configured connection ID needs a different
address.

See :doc:`/api/cassandra/client-routes` for the configuration API.
