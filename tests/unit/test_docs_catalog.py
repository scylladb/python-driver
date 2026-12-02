"""Check catalog retention when older release branches deploy documentation."""

import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "docs_catalog", Path(__file__).resolve().parents[2] / "docs/_utils/catalog.py"
)
catalog = importlib.util.module_from_spec(spec)
spec.loader.exec_module(catalog)


def config(tags, latest):
    return "TAGS = " + repr(tags) + "\nLATEST_VERSION = " + repr(latest) + "\n"


class DocsCatalogTests(unittest.TestCase):
    def deploy(self, root, current, master, previous=None):
        conf = root / "docs/conf.py"
        conf.parent.mkdir(parents=True, exist_ok=True)
        conf.write_text(current + "BRANCHES = ['master']\n")

        def git(*args):
            if args == ("show", "origin/master:docs/conf.py"):
                return master
            if args[0] == "for-each-ref":
                return "refs/remotes/origin/gh-pages"
            if args[0] == "ls-tree":
                return catalog.CATALOG if previous else ""
            if args == ("show", "origin/gh-pages:" + catalog.CATALOG):
                return json.dumps(previous)
            raise AssertionError(args)

        with patch.object(catalog, "git", side_effect=git):
            catalog.prepare(root)
        destination = root / "docs/_build/dirhtml" / catalog.CATALOG
        result = json.loads(destination.read_text())
        self.assertEqual(catalog.config_values(conf.read_text()), result)
        self.assertIn("BRANCHES = ['master']", conf.read_text())
        return result

    def test_maintenance_then_master_deployment_retains_entire_catalog(self):
        master = config(["3.29.13-scylla", "3.30.0-scylla"], "3.30.0-scylla")
        maintenance = config(["3.29.13-scylla", "3.29.14-scylla"], "3.29.14-scylla")
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            deployed = self.deploy(root, maintenance, master)
            self.assertEqual(deployed["LATEST_VERSION"], "3.30.0-scylla")
            self.assertEqual(deployed["TAGS"], [
                "3.29.13-scylla", "3.29.14-scylla", "3.30.0-scylla",
            ])
            self.assertEqual(self.deploy(root, master, master, deployed), deployed)

    def test_new_release_advances_stable_without_dropping_maintenance_docs(self):
        previous = {
            "TAGS": ["3.29.14-scylla", "3.30.0-scylla"],
            "LATEST_VERSION": "3.30.0-scylla",
        }
        current = config(["3.29.13-scylla", "3.31.0-scylla"], "3.31.0-scylla")
        with tempfile.TemporaryDirectory() as temp:
            result = self.deploy(Path(temp), current, current, previous)
        self.assertEqual(result["LATEST_VERSION"], "3.31.0-scylla")
        self.assertIn("3.29.14-scylla", result["TAGS"])
        self.assertIn("3.30.0-scylla", result["TAGS"])

    def test_version_comparison_is_numeric_and_keeps_latest_in_catalog(self):
        result = catalog.merge_catalog({
            "TAGS": ["3.9.9-scylla", "3.10.1-scylla"],
            "LATEST_VERSION": "3.10.2-scylla",
        })
        self.assertEqual(result["LATEST_VERSION"], "3.10.2-scylla")
        self.assertIn("3.10.2-scylla", result["TAGS"])

    def test_corrupt_deployed_catalog_stops_instead_of_dropping_versions(self):
        with self.assertRaises(ValueError):
            catalog.merge_catalog({
                "TAGS": ["not-a-tag"], "LATEST_VERSION": "3.30.0-scylla",
            })
