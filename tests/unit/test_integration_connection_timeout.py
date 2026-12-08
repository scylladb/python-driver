"""Check connection-test retries without starting a database cluster."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from cassandra import OperationTimedOut
from cassandra.cluster import NoHostAvailable, ConnectionShutdown


@pytest.fixture
def connection_tests(monkeypatch):
    monkeypatch.delenv('SCYLLA_VERSION', raising=False)
    monkeypatch.setenv('CASSANDRA_VERSION', '3.11.4')
    monkeypatch.delenv('MAPPED_CASSANDRA_VERSION', raising=False)
    from tests.integration.standard import test_connection
    return test_connection


@pytest.mark.parametrize('error', [
    OperationTimedOut('timeout'), NoHostAvailable('no hosts', {}),
    ConnectionShutdown('closed'),
])
def test_retry_helper_preserves_last_error(connection_tests, error):
    factory = Mock(side_effect=error)
    owner = SimpleNamespace(klass=SimpleNamespace(factory=factory))

    with pytest.raises(type(error)) as failure:
        connection_tests.ConnectionTests.get_connection(owner)

    assert failure.value is error
    assert factory.call_count == 5


def test_retry_helper_returns_connection_after_transient_timeout(connection_tests):
    connection = Mock()
    factory = Mock(side_effect=[OperationTimedOut('timeout'), connection])
    owner = SimpleNamespace(klass=SimpleNamespace(factory=factory))

    assert connection_tests.ConnectionTests.get_connection(owner) is connection
    assert factory.call_count == 2
