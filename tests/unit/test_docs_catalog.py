"""Check documentation version discovery across release branches."""

import ast
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest


spec = importlib.util.spec_from_file_location(
    "docs_catalog",
    Path(__file__).resolve().parents[2] / "docs/_utils/catalog.py",
)
catalog = importlib.util.module_from_spec(spec)
spec.loader.exec_module(catalog)


class DocsCatalogTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.git("init", "--quiet")
        self.conf = self.root / "docs/conf.py"
        self.conf.parent.mkdir()
        self.conf.write_text(
            "TAGS = [\n    '3.29.13-scylla',\n]\n"
            "LATEST_VERSION = '3.29.13-scylla'\n"
            "BRANCHES = ['master']\n"
        )
        self.git("add", ".")
        self.commit()

    def git(self, *args):
        return subprocess.check_output(
            ["git", *args], cwd=self.root, text=True,
        ).strip()

    def commit(self):
        self.git(
            "-c", "user.name=Docs Test", "-c", "user.email=docs@example.com",
            "commit", "--quiet", "--allow-empty", "-m", "Test release",
        )

    def values(self):
        return {
            node.targets[0].id: ast.literal_eval(node.value)
            for node in ast.parse(self.conf.read_text()).body
        }

    def test_maintenance_and_master_builds_discover_all_release_lines(self):
        self.git("branch", "maintenance")
        self.git("tag", "3.29.13-scylla")
        self.commit()
        self.git("branch", "newer")
        self.git(
            "-c", "user.name=Docs Test", "-c", "user.email=docs@example.com",
            "tag", "-a", "3.30.0-scylla", "-m", "Newer release",
        )
        self.git("checkout", "--quiet", "maintenance")
        self.commit()
        self.git("tag", "3.29.14-scylla")

        for branch in ("maintenance", "newer"):
            with self.subTest(branch=branch):
                self.git("checkout", "--quiet", branch)
                # Model each build starting from its own stale configuration.
                self.git("checkout", "--", "docs/conf.py")
                catalog.prepare(self.root)
                self.assertEqual(self.values(), {
                    "TAGS": [
                        "3.29.13-scylla", "3.29.14-scylla", "3.30.0-scylla",
                    ],
                    "LATEST_VERSION": "3.30.0-scylla",
                    "BRANCHES": ["master"],
                })
        self.assertFalse((self.root / "docs/_build").exists())

    def test_stable_tags_are_filtered_and_sorted_numerically(self):
        for tag in (
            "3.9.9-scylla", "3.10.1-scylla", "3.24.7-scylla",
            "3.24.7.1-scylla", "3.24.8-scylla", "3.25.0-scylla",
            "4.0.0rc1-scylla", "4.0.0-rc1-scylla", "4.0.0-dev-scylla",
            "4.0.0", "v4.0.0-scylla", "4.0-scylla", "unrelated",
        ):
            self.git("tag", tag)
        self.assertEqual(catalog.release_catalog(self.root), {
            "TAGS": [
                "3.9.9-scylla", "3.10.1-scylla", "3.24.7-scylla",
                "3.24.7.1-scylla", "3.24.8-scylla", "3.25.0-scylla",
            ],
            "LATEST_VERSION": "3.25.0-scylla",
        })

    def test_new_release_advances_stable(self):
        self.git("tag", "3.29.14-scylla")
        self.git("tag", "3.30.0-scylla")
        catalog.prepare(self.root)
        self.git("tag", "3.31.0-scylla")
        catalog.prepare(self.root)
        self.assertEqual(self.values()["LATEST_VERSION"], "3.31.0-scylla")
        self.assertIn("3.29.14-scylla", self.values()["TAGS"])

    def test_real_configuration_can_be_prepared_repeatedly(self):
        original = (Path(__file__).resolve().parents[2] / "docs/conf.py").read_text()
        self.conf.write_text(original)
        self.git("tag", "3.29.14-scylla")
        catalog.prepare(self.root)
        first = self.conf.read_text()
        catalog.prepare(self.root)
        self.assertEqual(self.conf.read_text(), first)
        self.git("tag", "3.30.0-scylla")
        catalog.prepare(self.root)
        # Everything following the catalog, including multiline extensions,
        # must remain byte-for-byte intact on both initial and repeated runs.
        def without_catalog(text):
            lines = text.splitlines(keepends=True)
            nodes = [node for node in ast.parse(text).body
                     if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
                     and node.targets[0].id in ("TAGS", "LATEST_VERSION")]
            for node in reversed(nodes):
                del lines[node.lineno - 1:node.end_lineno]
            return "".join(lines)
        self.assertEqual(without_catalog(self.conf.read_text()), without_catalog(original))
        values = {node.targets[0].id: ast.literal_eval(node.value)
                  for node in ast.parse(self.conf.read_text()).body
                  if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
                  and node.targets[0].id in ("TAGS", "LATEST_VERSION")}
        self.assertEqual(values["TAGS"], ["3.29.14-scylla", "3.30.0-scylla"])
        self.assertEqual(values["LATEST_VERSION"], "3.30.0-scylla")

    def test_missing_stable_tags_leave_configuration_unchanged(self):
        self.git("tag", "3.30.0rc1-scylla")
        before = self.conf.read_bytes()
        with self.assertRaisesRegex(ValueError, "fetch all tags"):
            catalog.prepare(self.root)
        self.assertEqual(self.conf.read_bytes(), before)

    def test_unexpected_configuration_layout_is_rejected_without_changes(self):
        self.git("tag", "3.29.14-scylla")
        self.conf.write_text("TAGS = []\n")
        before = self.conf.read_bytes()
        with self.assertRaisesRegex(ValueError, "LATEST_VERSION"):
            catalog.prepare(self.root)
        self.assertEqual(self.conf.read_bytes(), before)
