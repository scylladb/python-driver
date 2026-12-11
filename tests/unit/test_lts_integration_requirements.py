"""Validate integration setup on older servers and constrained CI runners."""

import importlib.util
from pathlib import Path
from types import SimpleNamespace
from unittest import SkipTest
from unittest.mock import Mock

import pytest


def load_module(name):
    path = (Path(__file__).resolve().parents[1] / 'integration' /
            'standard' / (name + '.py'))
    spec = importlib.util.spec_from_file_location('requirements_' + name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(autouse=True)
def integration_environment(monkeypatch):
    monkeypatch.delenv('SCYLLA_VERSION', raising=False)
    monkeypatch.setenv('CASSANDRA_VERSION', '3.11.4')
    monkeypatch.delenv('MAPPED_CASSANDRA_VERSION', raising=False)


@pytest.mark.parametrize('cpu_count, expected', [(1, 1), (2, 2), (16, 8)])
def test_exit_regression_fits_available_cpus(monkeypatch, cpu_count, expected):
    monkeypatch.delenv('EXIT_HANG_SMP', raising=False)
    monkeypatch.setattr('os.sched_getaffinity', lambda _: set(range(cpu_count)), raising=False)

    module = load_module('test_exit_without_shutdown')

    assert module.SHARDS == expected


def test_exit_regression_keeps_explicit_shard_override(monkeypatch):
    monkeypatch.setenv('EXIT_HANG_SMP', '6')
    monkeypatch.setattr('os.sched_getaffinity', lambda _: {0, 1}, raising=False)

    assert load_module('test_exit_without_shutdown').SHARDS == 6


@pytest.mark.parametrize('version, supported', [
    ('2025.1.17', False), ('2026.1.0', True), ('2026.2.0', True),
])
def test_tls_ticket_requirement_precedes_cluster_changes(monkeypatch, version, supported):
    module = load_module('test_tls_resumption')
    monkeypatch.setattr(module, 'SCYLLA_VERSION', version)
    monkeypatch.setattr(module, 'get_scylla_version', lambda _: version)
    monkeypatch.setattr(module.Cluster, 'connection_class', SimpleNamespace(
        supports_tls_session_resumption=True))
    monkeypatch.setattr(module, 'HAVE_CRYPTOGRAPHY', True)
    sentinel = RuntimeError('supported setup reached')
    allocate = Mock(side_effect=sentinel)
    monkeypatch.setattr(module.tempfile, 'mkdtemp', allocate)
    cluster = Mock()
    monkeypatch.setattr(module, 'use_singledc', cluster)

    if supported:
        with pytest.raises(RuntimeError, match='supported setup reached'):
            module.setup_module()
        allocate.assert_called_once()
    else:
        with pytest.raises(SkipTest, match='2026.1'):
            module.setup_module()
        allocate.assert_not_called()
    cluster.assert_not_called()
