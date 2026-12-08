"""Check documentation version discovery across release branches."""

import ast
import importlib.util
import json
import os
import re
import runpy
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "docs_catalog",
    Path(__file__).resolve().parents[2] / "docs/_utils/catalog.py",
)
catalog = importlib.util.module_from_spec(spec)
spec.loader.exec_module(catalog)


class DocsCatalogTests(unittest.TestCase):
    def test_production_catalog_waits_for_published_github_release(self):
        self.git("tag", "3.29.14-scylla")
        pages = [[{"tag_name": "3.29.13-scylla", "draft": False,
                   "prerelease": False}], [
            {"tag_name": "3.29.14-scylla", "draft": True,
             "prerelease": False}]]
        with patch.object(catalog.catalog.subprocess, "check_output",
                          return_value=json.dumps(pages)) as api:
            catalog.prepare_site(self.root, published_only=True)
            self.assertEqual(self.values()["TAGS"], ["3.29.13-scylla"])
            self.assertIn("--paginate", api.call_args.args[0])
            with self.assertRaisesRegex(ValueError, "published release"):
                catalog.prepare_site(self.root, "3.29.14-scylla", True)
        pages[1][0]["draft"] = False
        with patch.object(catalog.catalog.subprocess, "check_output",
                          return_value=json.dumps(pages)):
            catalog.prepare_site(self.root, published_only=True)
            self.assertIn("3.29.14-scylla", self.values()["TAGS"])

    def setUp(self):
        environment = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("GIT_")
        }
        environment.update(
            GIT_CONFIG_GLOBAL=os.devnull,
            GIT_CONFIG_NOSYSTEM="1",
        )
        self.environment = patch.dict(os.environ, environment, clear=True)
        self.environment.start()
        self.addCleanup(self.environment.stop)
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.git("init", "--quiet")
        self.conf = self.root / "docs/conf.py"
        self.conf.parent.mkdir()
        self.conf.write_text(
            "TAGS = [\n    '3.29.13-scylla',\n]\n"
            "smv_latest_version = TAGS[-1] if TAGS else ''\n"
            "BRANCHES = ['master']\n"
        )
        self.git("add", ".")
        self.commit()
        self.git("tag", "3.29.13-scylla")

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
            name: value
            for name, value in runpy.run_path(str(self.conf)).items()
            if name in ("TAGS", "BRANCHES", "smv_latest_version")
        }

    def test_dispatched_old_release_builds_without_entering_menu(self):
        for minor in range(1, 11):
            self.git("tag", f"4.{minor}.0-scylla")
        self.conf.write_text(
            self.conf.read_text()
            + "smv_tag_whitelist = ''\nhtml_theme_options = {}\n"
        )
        selected = catalog.prepare_site(self.root, "3.29.13-scylla")
        values = runpy.run_path(str(self.conf))
        self.assertNotIn("3.29.13-scylla", selected["TAGS"])
        self.assertEqual(values["TAGS"], selected["TAGS"])
        self.assertIn("3.29.13-scylla", values["html_theme_options"][
            "hide_version_dropdown"
        ])
        self.assertIsNotNone(re.fullmatch(
            values["smv_tag_whitelist"], "3.29.13-scylla"
        ))
        original = self.conf.read_bytes()
        for tag in ("4.0.99-scylla", "../bad"):
            with self.subTest(tag=tag), self.assertRaises(
                (ValueError, subprocess.CalledProcessError)
            ):
                catalog.prepare_site(self.root, tag)
            self.assertEqual(self.conf.read_bytes(), original)

    def test_dispatched_override_is_replaced_and_removed_on_later_builds(self):
        for minor in range(1, 11):
            self.git("tag", f"4.{minor}.0-scylla")
        self.git("tag", "3.24.7.1-scylla")
        self.conf.write_text(self.conf.read_text()
                             + "smv_tag_whitelist = ''\nhtml_theme_options = {}\n")
        for tag in ("3.29.13-scylla", "3.29.13-scylla", "3.24.7.1-scylla"):
            catalog.prepare_site(self.root, tag)
            values = runpy.run_path(str(self.conf))
            self.assertEqual(values["html_theme_options"]
                             ["hide_version_dropdown"], [tag])
            self.assertEqual(self.conf.read_text().count(
                "# BEGIN dispatched release override"), 1)
        catalog.prepare_site(self.root)
        values = runpy.run_path(str(self.conf))
        self.assertEqual(values["smv_tag_whitelist"], '')
        self.assertEqual(values["html_theme_options"], {})
        self.assertNotIn("# BEGIN dispatched release override",
                         self.conf.read_text())

    def test_old_four_part_release_can_be_built_outside_menu(self):
        tag = "3.24.7.1-scylla"
        self.git("tag", tag)
        for minor in range(1, 11):
            self.git("tag", f"4.{minor}.0-scylla")
        self.conf.write_text(self.conf.read_text()
                             + "smv_tag_whitelist = ''\nhtml_theme_options = {}\n")
        selected = catalog.prepare_site(self.root, tag)
        values = runpy.run_path(str(self.conf))
        self.assertNotIn(tag, selected["TAGS"])
        self.assertIsNotNone(re.fullmatch(values["smv_tag_whitelist"], tag))
        self.assertIn(tag, values["html_theme_options"]
                      ["hide_version_dropdown"])

    def test_preview_generates_catalog_before_build_and_server(self):
        makefile = Path(__file__).resolve().parents[2] / "docs/Makefile"
        (self.conf.parent / "Makefile").write_bytes(makefile.read_bytes())
        output = subprocess.check_output(
            ["make", "--dry-run", "multiversionpreview"],
            cwd=self.conf.parent, text=True,
        )
        self.assertLess(output.index("_utils/catalog.py"),
                        output.index("sphinx-multiversion"))
        self.assertLess(output.index("sphinx-multiversion"),
                        output.index("http.server"))
        direct = subprocess.check_output(
            ["make", "--dry-run", "multiversion"], cwd=self.conf.parent, text=True,
        )
        self.assertLess(direct.index("_utils/catalog.py"),
                        direct.index("sphinx-multiversion"))
        raw = subprocess.check_output(
            ["make", "--dry-run", "multiversion-raw"],
            cwd=self.conf.parent, text=True,
        )
        self.assertNotIn("_utils/catalog.py", raw)

    def test_maintenance_and_master_builds_discover_all_release_lines(self):
        self.git("branch", "maintenance")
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
                    "smv_latest_version": "3.30.0-scylla",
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
        self.assertEqual(catalog.release_catalog(self.root, tags=[
            "3.25.0-scylla", "3.9.9-scylla", "3.24.7.1-scylla",
            "3.10.1-scylla", "3.24.8-scylla", "3.24.7-scylla",
            "4.0.0rc1-scylla",
        ]), {
            "TAGS": [
                "3.9.9-scylla", "3.10.1-scylla", "3.24.7-scylla",
                "3.24.7.1-scylla", "3.24.8-scylla", "3.25.0-scylla",
            ],
        })

    def test_new_release_advances_stable(self):
        self.git("tag", "3.29.14-scylla")
        self.git("tag", "3.30.0-scylla")
        catalog.prepare(self.root)
        self.git("tag", "3.31.0-scylla")
        catalog.prepare(self.root)
        self.assertEqual(self.values()["smv_latest_version"], "3.31.0-scylla")
        self.assertIn("3.29.14-scylla", self.values()["TAGS"])

    def test_real_configuration_can_be_prepared_repeatedly(self):
        original = (
            Path(__file__).resolve().parents[2] / "docs/conf.py"
        ).read_text()
        self.conf.write_text(original)
        # The fixture's Git tags determine the catalog, even if a local docs
        # dry run has already populated TAGS in the real configuration.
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
            nodes = [
                node
                for node in ast.parse(text).body
                if isinstance(node, ast.Assign)
                and isinstance(node.targets[0], ast.Name)
                and node.targets[0].id == "TAGS"
            ]
            for node in reversed(nodes):
                del lines[node.lineno - 1:node.end_lineno]
            return "".join(lines)

        self.assertEqual(
            without_catalog(self.conf.read_text()), without_catalog(original)
        )
        values = {
            node.targets[0].id: ast.literal_eval(node.value)
            for node in ast.parse(self.conf.read_text()).body
            if isinstance(node, ast.Assign)
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id == "TAGS"
        }
        self.assertEqual(values["TAGS"], [
            "3.29.13-scylla", "3.29.14-scylla", "3.30.0-scylla",
        ])

    def test_missing_stable_tags_leave_configuration_unchanged(self):
        self.git("tag", "--delete", "3.29.13-scylla")
        self.git("tag", "3.30.0rc1-scylla")
        before = self.conf.read_bytes()
        with self.assertRaisesRegex(ValueError, "fetch all tags"):
            catalog.prepare(self.root)
        self.assertEqual(self.conf.read_bytes(), before)

    def test_eight_minor_lines_keep_all_patches_only_for_the_newest_two(self):
        lines = [(2, 8), (2, 9)] + [(3, x) for x in range(8)]
        tags = [f"{major}.{minor}.{patch}-scylla"
                for major, minor in lines
                for patch in (0, 1, 2)]
        tags += ["3.5.2.1-scylla", "3.7.2.1-scylla"]
        result = catalog.release_catalog(self.root, tags=list(reversed(tags)))
        expected = [f"3.{minor}.2-scylla" for minor in range(5)]
        expected += ["3.5.2.1-scylla"]
        expected += [f"3.{minor}.{patch}-scylla"
                     for minor in (6, 7) for patch in (0, 1, 2)]
        expected += ["3.7.2.1-scylla"]
        self.assertEqual(result, {
            "TAGS": expected,
        })

    def test_new_minor_release_collapses_the_previously_previous_line(self):
        tags = ["3.28.1-scylla", "3.28.2-scylla", "3.29.0-scylla",
                "3.29.1-scylla"]
        self.assertEqual(
            catalog.release_catalog(self.root, tags)["TAGS"], tags
        )
        result = catalog.release_catalog(
            self.root, tags, candidate="3.30.0-scylla"
        )
        self.assertEqual(result["TAGS"], [
            "3.28.2-scylla", "3.29.0-scylla", "3.29.1-scylla", "3.30.0-scylla",
        ])

    def test_candidate_can_extend_an_older_maintenance_line(self):
        catalog.prepare(self.root, candidate="3.28.10-scylla")
        self.assertEqual(self.values()["TAGS"],
                         ["3.28.10-scylla", "3.29.13-scylla"])
        self.assertEqual(self.values()["smv_latest_version"], "3.29.13-scylla")

    def test_unexpected_configuration_layout_is_rejected_without_changes(self):
        self.git("tag", "3.29.14-scylla")
        self.conf.write_text("BRANCHES = ['master']\n")
        before = self.conf.read_bytes()
        with self.assertRaisesRegex(ValueError, "TAGS"):
            catalog.prepare(self.root)
        self.assertEqual(self.conf.read_bytes(), before)
