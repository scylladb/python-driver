"""Contracts for pinning Scylla releases and partitioning its upstream suites."""

import importlib.util
from pathlib import Path
import tempfile
import unittest


spec = importlib.util.spec_from_file_location(
    'scylla_source',
    Path(__file__).resolve().parents[2] / 'scripts/scylla_source.py',
)
source_ci = importlib.util.module_from_spec(spec)
spec.loader.exec_module(source_ci)


class ReleaseSelectionTest(unittest.TestCase):
    def test_pins_the_exact_release_and_ignores_master_and_candidates(self):
        revision = 'a' * 40
        refs = (f'{"b" * 40} refs/heads/master\n'
                f'{"c" * 40} refs/tags/scylla-2026.3.2-candidate-1\n'
                f'{revision} refs/tags/scylla-2026.3.2\n')
        self.assertEqual(source_ci.release_source(refs, '2026.3.2'), {
            'ref': 'scylla-2026.3.2', 'revision': revision,
        })

    def test_annotated_release_tags_are_peeled_to_the_commit(self):
        refs = (f'{"a" * 40} refs/tags/scylla-2026.3.2\n'
                f'{"b" * 40} refs/tags/scylla-2026.3.2^{{}}\n')
        self.assertEqual(source_ci.release_source(refs, '2026.3.2')['revision'],
                         'b' * 40)

    def test_missing_or_duplicate_release_never_falls_back_to_master(self):
        entry = f'{"a" * 40} refs/tags/scylla-2026.3.2\n'
        for refs in ('', f'{"b" * 40} refs/heads/master\n', entry * 2):
            with self.subTest(refs=refs), self.assertRaises(ValueError):
                source_ci.release_source(refs, '2026.3.2')

    def test_non_release_versions_and_invalid_commits_fail(self):
        for version in ('master', 'LATEST', '2026.3.2-rc1', '../master'):
            with self.subTest(version=version), self.assertRaises(ValueError):
                source_ci.release_source('', version)
        for revision in ('master', 'a' * 39, 'z' * 40):
            with (self.subTest(revision=revision),
                  self.assertRaisesRegex(ValueError, 'Invalid')):
                source_ci.release_source(
                    f'{revision} refs/tags/scylla-2026.3.2', '2026.3.2',
                )


class TestPlanTest(unittest.TestCase):
    def test_all_files_including_nested_suites_appear_once(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            expected = [f'test/cluster/test_case_{i}.py' for i in range(19)]
            expected += [
                'test/cqlpy/cassandra_tests/nested_test.py',
                'test/cql/approval_test.cql', 'test/new_suite/new_tests.py',
            ]
            ignored = [
                'test/cluster/conftest.py', 'test/cluster/helper.py',
                'test/cluster/manual/test_manual.py',
                'test/pylib/test_helper.py', 'test/boost/test_compiled.py',
                'test/vector_search/a_test.cc',
            ]
            for name in expected + ignored:
                path = source / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.touch()
            jobs = source_ci.test_plan(source)
            assigned = [name for job in jobs for name in job['files']]
            self.assertCountEqual(assigned, expected)
            self.assertEqual(len(assigned), len(set(assigned)))
            self.assertEqual(
                len([job for job in jobs if job['suite'] == 'cluster']), 8,
            )
            self.assertTrue(all(job['files'] for job in jobs))

    def test_empty_plan_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            (source / 'test').mkdir()
            with self.assertRaisesRegex(ValueError, 'No Python/CQL'):
                source_ci.test_plan(source)
