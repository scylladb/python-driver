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

import importlib.util
from pathlib import Path

import pytest


@pytest.mark.parametrize('version, skipped', [
    ('2025.1.17', True),
    ('2026.1.0', False),
    ('2026.2.0', False),
])
def test_application_info_skips_unsupported_server(monkeypatch, version, skipped):
    monkeypatch.delenv('SCYLLA_VERSION', raising=False)
    monkeypatch.setenv('CASSANDRA_VERSION', '3.11.4')
    monkeypatch.delenv('MAPPED_CASSANDRA_VERSION', raising=False)
    import tests.integration as integration

    monkeypatch.setattr(integration, 'SCYLLA_VERSION', version)
    monkeypatch.setattr(integration, 'get_scylla_version', lambda value: value)
    path = (Path(__file__).resolve().parents[1] / 'integration' /
            'standard' / 'test_application_info.py')
    spec = importlib.util.spec_from_file_location('application_info_markers', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    marks = [mark for mark in module.ApplicationInfoTest.pytestmark
             if 'system.client_options is not yet supported' in
             mark.kwargs.get('reason', '')]

    # A class xfail plus unittest subtests can yield XPASS(strict) on the
    # parent despite expected subtest failures. Skip the unsupported feature.
    assert len(marks) == 1
    assert marks[0].name == 'skipif'
    assert marks[0].args == (skipped,)
