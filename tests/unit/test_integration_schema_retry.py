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

from unittest.mock import ANY

import pytest

from cassandra import ConsistencyLevel, OperationTimedOut
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.connection import ConnectionShutdown
from cassandra.policies import FallthroughRetryPolicy, RetryPolicy
from cassandra.protocol import (
    QueryMessage, RESULT_KIND_VOID, ResultMessage, ServerError)
from cassandra.query import SimpleStatement
from tests.integration import TestCluster
from tests.integration._schema import SchemaChangeRetryPolicy
from tests.unit import test_response_future as future_helpers


def conflict(group='group 0'):
    return ServerError(
        0, 'Failed to apply %s change due to concurrent modification' % group,
        {})


@pytest.mark.parametrize('group', ['group 0', 'group0'])
@pytest.mark.parametrize('cql', [
    'CREATE KEYSPACE ks WITH replication = {}',
    'CREATE TABLE ks.t (k int PRIMARY KEY)',
    '  alter table ks.t ADD v int',
    '\nDROP TABLE ks.t',
    'DROP KEYSPACE ks',
])
def test_unmarked_schema_conflict_retries_with_backoff(group, cql):
    query = SimpleStatement(cql)
    policy = SchemaChangeRetryPolicy()
    error = conflict(group)

    assert not query.is_idempotent
    for retry_num in range(policy.MAX_RETRIES):
        decision = policy.on_request_error(
            query, ConsistencyLevel.QUORUM, error, retry_num)
        assert decision[:2] == (RetryPolicy.RETRY, None)
        assert decision[2] == pytest.approx(.1 * (retry_num + 1))
    assert policy.on_request_error(
        query, ConsistencyLevel.QUORUM, error, policy.MAX_RETRIES
    ) == (RetryPolicy.RETHROW, None)


@pytest.mark.parametrize('cql', [
    'SELECT * FROM ks.t',
    'INSERT INTO ks.t (k) VALUES (1)',
    'UPDATE ks.t SET v = v + 1 WHERE k = 1',
    'DELETE FROM ks.t WHERE k = 1',
    'TRUNCATE ks.t',
])
def test_unmarked_data_queries_keep_default_policy(cql):
    query = SimpleStatement(cql)
    assert SchemaChangeRetryPolicy().on_request_error(
        query, ConsistencyLevel.ONE, conflict(), 0
    ) == (RetryPolicy.RETHROW, None)


@pytest.mark.parametrize('marked', [False, True])
@pytest.mark.parametrize('error', [
    ServerError(0, 'unrelated server failure', {}),
    ServerError(0, 'Failed to apply group 0 change: outcome unknown', {}),
    ConnectionShutdown('connection lost'),
    OperationTimedOut(),
])
def test_other_request_errors_keep_default_policy(marked, error):
    query = SimpleStatement('ALTER TABLE ks.t ADD v int', is_idempotent=marked)
    args = (query, ConsistencyLevel.ONE, error, 0)
    assert SchemaChangeRetryPolicy().on_request_error(*args) == (
        RetryPolicy().on_request_error(*args))


def test_internal_prepare_keeps_default_policy():
    args = (None, ConsistencyLevel.ONE, conflict(), 0)
    assert SchemaChangeRetryPolicy().on_request_error(*args) == (
        RetryPolicy().on_request_error(*args))


@pytest.mark.parametrize('kwargs', [
    {}, {'execution_profiles': {'other': ExecutionProfile()}},
])
def test_shared_cluster_uses_schema_policy_by_default(kwargs):
    with TestCluster(**kwargs) as cluster:
        policy = cluster.profile_manager.default.retry_policy
        assert isinstance(policy, SchemaChangeRetryPolicy)
        assert cluster.default_retry_policy is policy
        if kwargs:
            other_profile = cluster.profile_manager.profiles['other']
            other_policy = other_profile.retry_policy
            assert type(other_policy) is RetryPolicy


@pytest.mark.parametrize('legacy', [False, True])
def test_shared_cluster_preserves_explicit_retry_policy(legacy):
    policy = FallthroughRetryPolicy()
    kwargs = ({'default_retry_policy': policy} if legacy else {
        'execution_profiles': {
            EXEC_PROFILE_DEFAULT: ExecutionProfile(retry_policy=policy)}})
    with TestCluster(**kwargs) as cluster:
        assert cluster.profile_manager.default.retry_policy is policy


def test_supplied_default_profile_keeps_its_default_retry_policy():
    profile = ExecutionProfile(request_timeout=4)
    policy = profile.retry_policy
    with TestCluster(
            execution_profiles={EXEC_PROFILE_DEFAULT: profile}) as cluster:
        assert cluster.profile_manager.default is profile
        assert profile.retry_policy is policy
        assert type(policy) is RetryPolicy
        assert profile.request_timeout == 4
        assert policy.on_request_error(
            SimpleStatement('ALTER TABLE ks.t ADD v int'),
            ConsistencyLevel.ONE, conflict(), 0
        ) == (RetryPolicy.RETHROW, None)


def test_production_default_remains_unchanged():
    with Cluster() as cluster:
        policy = cluster.profile_manager.default.retry_policy
        assert type(policy) is RetryPolicy
        assert policy.on_request_error(
            SimpleStatement('ALTER TABLE ks.t ADD v int'),
            ConsistencyLevel.ONE, conflict(), 0
        ) == (RetryPolicy.RETHROW, None)


@pytest.mark.parametrize('persistent', [False, True])
def test_schema_conflict_response_preserves_final_result(persistent):
    helper = future_helpers.ResponseFutureTests()
    helper.setUp()
    policy = SchemaChangeRetryPolicy()
    future, (connection, _), _ = helper.make_failed_push_future(policy)
    future.query = SimpleStatement('ALTER TABLE ks.t ADD v int')
    future.message = QueryMessage(
        future.query.query_string, ConsistencyLevel.QUORUM)
    connection.push.side_effect = None
    assert future.send_request()

    scheduler = future.session.cluster.scheduler.schedule_with_shutdown
    for attempt in range(policy.MAX_RETRIES):
        callback = connection._requests.pop(future._req_id)[0]
        callback(conflict())
        assert future._final_exception is None
        scheduler.assert_called_with(
            pytest.approx(.1 * (attempt + 1)), ANY, future._retry_task,
            True, helper.host1, future._page_generation)
        args = scheduler.call_args.args
        args[2](*args[3:])
        assert future._current_host is helper.host1
        assert future.message.consistency_level == ConsistencyLevel.QUORUM
        if not persistent:
            break

    callback = connection._requests.pop(future._req_id)[0]
    if persistent:
        error = conflict()
        callback(error)
        assert future._final_exception is error
        assert scheduler.call_count == policy.MAX_RETRIES
    else:
        callback(ResultMessage(RESULT_KIND_VOID))
        assert future._event.is_set()
        assert future.result().one() is None
