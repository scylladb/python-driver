import pytest

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, EXEC_PROFILE_DEFAULT, ExecutionProfile
from cassandra.policies import ConstantReconnectionPolicy, RoundRobinPolicy, TokenAwarePolicy

from tests.integration import PROTOCOL_VERSION, use_cluster, get_cluster
from tests.util import wait_until
from tests.unit.test_host_connection_pool import LOGGER

# Tablet routing information is sent in the custom payload of RESULT messages,
# which only exists since protocol v4. Scylla no longer offers the tablets
# routing extensions on older protocol versions (SCYLLADB-5742).
pytestmark = pytest.mark.skipif(PROTOCOL_VERSION < 4,
                                reason="Tablet routing requires protocol v4 or later")


def setup_module():
    # Keep server read balancing from obscuring the driver's routing in traces.
    use_cluster('tablets', [3], start=True, set_keyspace=False,
                configuration_options={'cache_hit_rate_read_balancing': False})


class TestTabletsIntegration:
    @classmethod
    def setup_class(cls):
        cls.cluster = Cluster(contact_points=["127.0.0.1", "127.0.0.2", "127.0.0.3"], protocol_version=PROTOCOL_VERSION,
                              load_balancing_policy=TokenAwarePolicy(RoundRobinPolicy()),
                              reconnection_policy=ConstantReconnectionPolicy(1))
        cls.session = cls.cluster.connect()
        cls.create_ks_and_cf(cls.session)
        cls.create_data(cls.session)

    @classmethod
    def teardown_class(cls):
        cls.cluster.shutdown()

    def verify_hosts_in_tracing(self, results, expected):
        traces = results.get_query_trace(max_wait_sec=10)
        events = traces.events
        host_set = set()
        for event in events:
            LOGGER.info("TRACE EVENT: %s %s %s", event.source, event.thread_name, event.description)
            host_set.add(event.source)

        assert len(host_set) == expected
        assert 'locally' in "\n".join([event.description for event in events])

        trace_id = results.response_future.get_query_trace_ids()[0]
        traces = self.session.execute("SELECT * FROM system_traces.events WHERE session_id = %s", (trace_id,))
        events = [event for event in traces]
        host_set = set()
        for event in events:
            LOGGER.info("TRACE EVENT: %s %s", event.source, event.activity)
            host_set.add(event.source)

        assert len(host_set) == expected
        assert 'locally' in "\n".join([event.activity for event in events])

    def get_tablet_record(self, query, session=None):
        metadata = (session or self.session).cluster.metadata
        return metadata._tablets.get_tablet_for_key(query.keyspace, query.table, metadata.token_map.token_class.from_key(query.routing_key))

    def warm_up_tablet(self, session, bound):
        # A nonreplica coordinator supplies routing information for this key.
        for host in session.cluster.metadata.all_hosts():
            session.execute(bound, host=host)
            record = self.get_tablet_record(bound, session)
            if record is not None:
                return record
        raise AssertionError("failed to find tablet record")

    def verify_same_shard_in_tracing(self, results):
        traces = results.get_query_trace(max_wait_sec=10)
        events = traces.events
        shard_set = set()
        for event in events:
            LOGGER.info("TRACE EVENT: %s %s %s", event.source, event.thread_name, event.description)
            shard_set.add(event.thread_name)

        assert len(shard_set) == 1
        assert 'locally' in "\n".join([event.description for event in events])

        trace_id = results.response_future.get_query_trace_ids()[0]
        traces = self.session.execute("SELECT * FROM system_traces.events WHERE session_id = %s", (trace_id,))
        events = [event for event in traces]
        shard_set = set()
        for event in events:
            LOGGER.info("TRACE EVENT: %s %s", event.thread, event.activity)
            shard_set.add(event.thread)

        assert len(shard_set) == 1
        assert 'locally' in "\n".join([event.activity for event in events])

    @classmethod
    def create_ks_and_cf(cls, session):
        session.execute(
            """
            DROP KEYSPACE IF EXISTS test1
            """
        )
        session.execute(
            """
            CREATE KEYSPACE test1
            WITH replication = {
                'class': 'NetworkTopologyStrategy',
                'replication_factor': 2
            } AND tablets = {
                'initial': 8
            }
            """)

        session.execute(
            """
            CREATE TABLE test1.table1 (pk int, ck int, v int, PRIMARY KEY (pk, ck))
            WITH speculative_retry = 'NONE';
            """)

    @staticmethod
    def create_data(session):
        prepared = session.prepare(
            """
            INSERT INTO test1.table1 (pk, ck, v) VALUES (?, ?, ?)
            """)

        for i in range(50):
            bound = prepared.bind((i, i%5, i%2))
            session.execute(bound)

    def query_data_shard_select(self, session, verify_in_tracing=True):
        prepared = session.prepare(
            """
            SELECT pk, ck, v FROM test1.table1 WHERE pk = ?
            """)
        # Trace a single replica to check the selected shard.
        prepared.consistency_level = ConsistencyLevel.LOCAL_ONE

        bound = prepared.bind([(2)])
        self.warm_up_tablet(session, bound)
        results = session.execute(bound, trace=True)
        assert results == [(2, 2, 0)]
        if verify_in_tracing:
            self.verify_same_shard_in_tracing(results)

    def query_data_host_select(self, session, verify_in_tracing=True):
        prepared = session.prepare(
            """
            SELECT pk, ck, v FROM test1.table1 WHERE pk = ?
            """)
        # The trace below must contain only the selected replica's host.
        prepared.consistency_level = ConsistencyLevel.LOCAL_ONE

        bound = prepared.bind([(2)])
        self.warm_up_tablet(session, bound)
        results = session.execute(bound, trace=True)
        assert results == [(2, 2, 0)]
        if verify_in_tracing:
            self.verify_hosts_in_tracing(results, 1)

    def query_data_shard_insert(self, session, verify_in_tracing=True):
        prepared = session.prepare(
            """
            INSERT INTO test1.table1 (pk, ck, v) VALUES (?, ?, ?)
            """)

        bound = prepared.bind([(51), (1), (2)])
        self.warm_up_tablet(session, bound)
        results = session.execute(bound, trace=True)
        if verify_in_tracing:
            self.verify_same_shard_in_tracing(results)

    def query_data_host_insert(self, session, verify_in_tracing=True):
        prepared = session.prepare(
            """
            INSERT INTO test1.table1 (pk, ck, v) VALUES (?, ?, ?)
            """)

        bound = prepared.bind([(52), (1), (2)])
        self.warm_up_tablet(session, bound)
        results = session.execute(bound, trace=True)
        if verify_in_tracing:
            self.verify_hosts_in_tracing(results, 2)

    def test_tablets(self):
        self.query_data_host_select(self.session)
        self.query_data_host_insert(self.session)

    def test_tablets_shard_awareness(self):
        self.query_data_shard_select(self.session)
        self.query_data_shard_insert(self.session)

    def test_tablets_lbp_in_profile(self):
        cluster = Cluster(contact_points=["127.0.0.1", "127.0.0.2", "127.0.0.3"], protocol_version=PROTOCOL_VERSION,
                          execution_profiles={
                              EXEC_PROFILE_DEFAULT: ExecutionProfile(
                                  load_balancing_policy=TokenAwarePolicy(RoundRobinPolicy()),
                              )},
                          reconnection_policy=ConstantReconnectionPolicy(1))
        session = cluster.connect()
        try:
            self.query_data_host_select(session)
            self.query_data_host_insert(session)
        finally:
            session.shutdown()
            cluster.shutdown()

    def test_tablets_shard_awareness_lbp_in_profile(self):
        cluster = Cluster(contact_points=["127.0.0.1", "127.0.0.2", "127.0.0.3"], protocol_version=PROTOCOL_VERSION,
                          execution_profiles={
                              EXEC_PROFILE_DEFAULT: ExecutionProfile(
                                  load_balancing_policy=TokenAwarePolicy(RoundRobinPolicy()),
                              )},
                          reconnection_policy=ConstantReconnectionPolicy(1))
        session = cluster.connect()
        try:
            self.query_data_shard_select(self.session)
            self.query_data_shard_insert(self.session)
        finally:
            session.shutdown()
            cluster.shutdown()

    def test_tablets_invalidation_drop_ks_while_reconnecting(self):
        def recreate_while_reconnecting(_):
            # Kill control connection
            conn = self.session.cluster.control_connection._connection
            self.session.cluster.control_connection._connection = None
            conn.close()

            # Drop and recreate ks and table to trigger tablets invalidation
            self.create_ks_and_cf(self.cluster.connect())

            # Start control connection
            self.session.cluster.control_connection._reconnect()

        self.run_tablets_invalidation_test(recreate_while_reconnecting)

    def test_tablets_invalidation_drop_ks(self):
        def drop_ks(_):
            # Drop and recreate ks and table to trigger tablets invalidation
            self.create_ks_and_cf(self.cluster.connect())
            # Wait for tablet metadata to be refreshed
            wait_until(
                lambda: 'test1' in self.cluster.metadata.keyspaces,
                delay=0.5, max_attempts=20)

        self.run_tablets_invalidation_test(drop_ks)

    def test_tablets_invalidation_drop_table(self):
        """Dropping a table invalidates its tablet metadata via the schema change event."""
        keyspace, table = "test_drop_table", "table1"

        # Own keyspace/table so this test doesn't disturb state shared with other tests
        self.session.execute(f"DROP KEYSPACE IF EXISTS {keyspace}")
        self.session.execute(
            f"""
            CREATE KEYSPACE {keyspace}
            WITH replication = {{
                'class': 'NetworkTopologyStrategy',
                'replication_factor': 2
            }} AND tablets = {{
                'initial': 8
            }}
            """)
        self.session.execute(f"CREATE TABLE {keyspace}.{table} (pk int, ck int, v int, PRIMARY KEY (pk, ck))")

        prepared = self.session.prepare(f"INSERT INTO {keyspace}.{table} (pk, ck, v) VALUES (?, ?, ?)")
        for i in range(50):
            self.session.execute(prepared.bind((i, i % 5, i % 2)))

        def drop_table(_):
            # Drop table to trigger tablets invalidation
            self.session.execute(f"DROP TABLE {keyspace}.{table}")

        try:
            self.run_tablets_invalidation_test(drop_table, keyspace=keyspace, table=table)
        finally:
            self.session.execute(f"DROP KEYSPACE IF EXISTS {keyspace}")

    @pytest.mark.last
    def test_tablets_invalidation_decommission_non_cc_node(self):
        def decommission_non_cc_node(rec):
            # Drop and recreate ks and table to trigger tablets invalidation
            for node in get_cluster().nodes.values():
                if self.cluster.control_connection._connection.endpoint.address == node.network_interfaces["storage"][0]:
                    # Ignore node that control connection is connected to
                    continue
                for replica in rec.replicas:
                    if str(replica[0]) == str(node.node_hostid):
                        node.decommission()
                        break
                else:
                    continue
                break
            else:
                assert False, "failed to find node to decommission"
            # Wait for decommission to complete and metadata to update
            wait_until(
                lambda: len([h for h in self.cluster.metadata.all_hosts() if h.is_up]) < 3,
                delay=1, max_attempts=60)
            # Tablet metadata invalidation may take additional time to propagate;
            # run_tablets_invalidation_test will poll for the expected result.

        self.run_tablets_invalidation_test(decommission_non_cc_node)


    def run_tablets_invalidation_test(self, invalidate, keyspace="test1", table="table1"):
        bound = self.session.prepare(
            f"""
            SELECT pk, ck, v FROM {keyspace}.{table} WHERE pk = ?
            """).bind([(2)])

        rec = self.warm_up_tablet(self.session, bound)
        invalidate(rec)

        # Wait for tablets information to be purged (invalidation is async)
        wait_until(
            lambda: self.get_tablet_record(bound) is None,
            delay=0.5, max_attempts=20)
