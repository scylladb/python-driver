"""Check that master documentation tooling imports the selected driver tree."""

import ast
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]


class DocsSourceTests(unittest.TestCase):
    def configuration(self, multiversion, tags=(), conf_source=None):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            tooling = root / "master"
            source = root / "release"
            for tree, value in ((tooling, "master"), (source, "release")):
                (tree / "docs").mkdir(parents=True)
                (tree / "cassandra").mkdir()
                (tree / "cassandra/__init__.py").write_text(
                    f"__version__ = {value!r}\n"
                )
            conf = tooling / "docs/conf.py"
            tree = ast.parse(conf_source if conf_source is not None else
                             (ROOT / "docs/conf.py").read_text())
            for node in tree.body:
                if (isinstance(node, ast.Assign)
                        and any(isinstance(target, ast.Name)
                                and target.id == "TAGS"
                                for target in node.targets)):
                    node.value = ast.parse(repr(list(tags)), mode="eval").body
            conf.write_text(ast.unparse(tree))
            environment = dict(os.environ)
            environment.pop("SPHINX_MULTIVERSION_SOURCEDIR", None)
            if multiversion:
                environment["SPHINX_MULTIVERSION_SOURCEDIR"] = str(
                    source / "docs"
                )
            # Execute the real configuration in a fresh process so previously
            # imported cassandra modules cannot hide which tree was selected.
            code = """
import json
import runpy
import sys
import types

theme = types.ModuleType('sphinx_scylladb_theme.utils')
theme.multiversion_regex_builder = lambda values: '|'.join(values)
sys.modules[theme.__name__] = theme
config = runpy.run_path(sys.argv[1])
import cassandra
print(json.dumps([
    config['version'], cassandra.__file__, config['smv_latest_version']
]))
"""
            result = subprocess.run(
                [sys.executable, "-c", code, str(conf)],
                # Sphinx loads conf.py from the tooling directory, regardless
                # of which release's sources it is currently documenting.
                cwd=conf.parent,
                env=environment,
                check=True,
                capture_output=True,
                text=True,
                timeout=20,
            )
            value, imported, latest = json.loads(result.stdout)
            selected = source if multiversion else tooling
            self.assertEqual(
                Path(imported), selected / "cassandra/__init__.py"
            )
            self.assertEqual(latest, tags[-1] if tags else "")
            return value

    def test_multiversion_uses_release_driver_with_master_configuration(self):
        self.assertEqual(self.configuration(multiversion=True), "release")

    def test_local_build_uses_driver_beside_configuration(self):
        self.assertEqual(self.configuration(multiversion=False), "master")

    def test_maintenance_docs_keep_latest_stable_from_generated_catalog(self):
        self.assertEqual(self.configuration(
            multiversion=True,
            tags=("3.29.15-scylla", "3.30.0-scylla"),
        ), "release")

    def test_fixture_replaces_an_already_generated_catalog(self):
        source = (ROOT / "docs/conf.py").read_text().replace(
            "TAGS = []", "TAGS = [\n    '3.29.13-scylla',\n]", 1
        )
        self.assertEqual(self.configuration(
            multiversion=True, tags=("3.30.0-scylla",), conf_source=source,
        ), "release")
