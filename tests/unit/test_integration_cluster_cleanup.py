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
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
# implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def integration_cleanup(monkeypatch, tmp_path):
    monkeypatch.delenv('SCYLLA_VERSION', raising=False)
    monkeypatch.setenv('CASSANDRA_VERSION', '3.11.4')
    monkeypatch.delenv('MAPPED_CASSANDRA_VERSION', raising=False)
    import tests.integration as integration

    cluster = Mock(name='owned_cluster')
    cluster.name = 'cleanup_test'
    startup_error = RuntimeError('cluster startup failed')
    cluster.start.side_effect = startup_error
    monkeypatch.setattr(integration, 'CCM_CLUSTER', None)
    monkeypatch.setattr(integration, 'KEEP_TEST_CLUSTER', False)
    monkeypatch.setattr(integration, 'SCYLLA_VERSION', None)
    monkeypatch.setattr(integration, 'path', str(tmp_path))
    monkeypatch.setattr(integration, 'CCM_KWARGS', {'version': '3.11.4'})
    monkeypatch.setattr(integration, 'CCMClusterFactory', SimpleNamespace(
        load=Mock(return_value=cluster)))
    monkeypatch.setattr(integration, 'check_log_error', Mock())
    # Trap the old global process-kill paths, even in the regression's
    # failing version. Never run them on the unit-test host.
    monkeypatch.setattr(integration, 'call', Mock(), raising=False)
    monkeypatch.setattr(integration, 'os', Mock(wraps=integration.os))
    integration.os.system = Mock()
    return integration, cluster, startup_error


@pytest.mark.parametrize('os_name', ['posix', 'nt'])
@pytest.mark.parametrize('keep_cluster', [False, True])
def test_startup_failure_removes_only_owned_cluster(
        integration_cleanup, os_name, keep_cluster):
    integration, cluster, startup_error = integration_cleanup
    integration.os.name = os_name
    integration.KEEP_TEST_CLUSTER = keep_cluster

    with pytest.raises(RuntimeError) as failure:
        integration.use_cluster('cleanup_test', [1])

    assert failure.value is startup_error
    integration.call.assert_not_called()
    integration.os.system.assert_not_called()
    if keep_cluster:
        cluster.remove.assert_not_called()
        assert integration.CCM_CLUSTER is cluster
    else:
        cluster.remove.assert_called_once_with()
        assert integration.CCM_CLUSTER is None


def test_cleanup_error_preserves_startup_failure(integration_cleanup, caplog):
    integration, cluster, startup_error = integration_cleanup
    cluster.remove.side_effect = ValueError('cleanup failed')

    with pytest.raises(RuntimeError) as failure:
        integration.use_cluster('cleanup_test', [1])

    assert failure.value is startup_error
    cluster.remove.assert_called_once_with()
    assert 'Failed to remove CCM cluster after startup failure' in caplog.text
    assert 'cleanup failed' in caplog.text
    integration.call.assert_not_called()
    integration.os.system.assert_not_called()
