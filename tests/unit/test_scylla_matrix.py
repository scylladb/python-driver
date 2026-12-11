"""Check released Scylla coverage without multiplying interpreter/reactor jobs."""

from collections import Counter
import contextlib
import io
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    'scylla_matrix',
    Path(__file__).resolve().parents[2] / 'scripts/ci/scylla_matrix.py',
)
scylla_matrix = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scylla_matrix)


class ScyllaMatrixTests(unittest.TestCase):
    def setUp(self):
        self.versions = {
            'LTS': '["2026.1.13"]',
            'LTS-PRIOR': '["2025.1.20"]',
            'PRIOR': '["2026.2.5"]',
            'LATEST': '["2026.3.2"]',
        }

    def test_each_pair_runs_once_and_every_target_gets_both_reactors(self):
        jobs = scylla_matrix.integration_matrix(self.versions)['include']
        expected = {(python, reactor)
                    for python in scylla_matrix.PYTHONS
                    for reactor in ('libev', 'asyncio')}
        expected.add(('3.11', 'asyncore'))
        self.assertEqual(len(jobs), 11)
        self.assertEqual({(job['python-version'], job['event_loop_manager'])
                          for job in jobs}, expected)
        self.assertEqual(Counter(job['scylla-target'] for job in jobs),
                         {'LTS': 3, 'LTS-PRIOR': 3, 'PRIOR': 3, 'LATEST': 2})
        for target in self.versions:
            reactors = {job['event_loop_manager'] for job in jobs
                        if job['scylla-target'] == target}
            self.assertTrue({'libev', 'asyncio'} <= reactors)
        for index, job in enumerate(jobs):
            target = scylla_matrix.TARGETS[index % 4]
            self.assertEqual(job['scylla-target'], target)
            self.assertEqual(job['scylla-version'],
                             'release:' + json.loads(self.versions[target])[0])

    def test_unresolved_or_non_release_versions_fail_instead_of_falling_back(self):
        for raw in ('', '[]', '["master"]', '["LATEST"]', 'null',
                    '{}', '["2026.3.2-rc1"]', '["2026.3.2\\nmaster"]'):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                scylla_matrix.integration_matrix({**self.versions, 'PRIOR': raw})
        with self.assertRaises(KeyError):
            scylla_matrix.integration_matrix({'LATEST': '["2026.3.2"]'})
        self.assertEqual(scylla_matrix.release_version('"2026.3.2"'), '2026.3.2')

    def test_cli_uses_legacy_lts_fallback_and_pins_latest_for_upstream_tests(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'output'
            summary = Path(directory) / 'summary'
            env = {target.replace('-', '_'): value
                   for target, value in self.versions.items()}
            env.update(LTS_PRIOR='[]', LTS_PRIOR_FALLBACK='["2025.1.19"]',
                       GITHUB_OUTPUT=str(output), GITHUB_STEP_SUMMARY=str(summary))
            with (patch.dict(os.environ, env),
                  contextlib.redirect_stdout(io.StringIO())):
                scylla_matrix.main()
            values = dict(line.split('=', 1)
                          for line in output.read_text().splitlines())
            self.assertEqual(values['latest-version'], '2026.3.2')
            jobs = json.loads(values['matrix'])['include']
            self.assertTrue(all(
                job['scylla-version'] == 'release:2025.1.19'
                for job in jobs if job['scylla-target'] == 'LTS-PRIOR'
            ))
            self.assertIn('release:2026.3.2', summary.read_text())


if __name__ == '__main__':
    unittest.main()
