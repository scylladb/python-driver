"""Retain the global documentation catalog across maintenance deployments."""

import ast
import json
from pathlib import Path
import re
import subprocess


CATALOG = "release-catalog.json"


def config_values(text):
    values = {}
    for node in ast.parse(text).body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name) and target.id in ("TAGS", "LATEST_VERSION"):
                values[target.id] = ast.literal_eval(node.value)
    return values


def merge_catalog(*catalogs):
    tags = set()
    for catalog in catalogs:
        tags.update(catalog["TAGS"])
        tags.add(catalog["LATEST_VERSION"])

    def version(tag):
        if not re.fullmatch(r"\d+\.\d+\.\d+-scylla", tag):
            raise ValueError("Unexpected stable documentation tag: " + tag)
        return tuple(map(int, tag[:-7].split(".")))

    tags = sorted(tags, key=version)
    return {"TAGS": tags, "LATEST_VERSION": tags[-1]}


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def prepare(root):
    conf = root / "docs/conf.py"
    text = conf.read_text()
    catalogs = [
        config_values(text),
        config_values(git("show", "origin/master:docs/conf.py")),
    ]
    if git("for-each-ref", "--format=%(refname)", "refs/remotes/origin/gh-pages"):
        if git("ls-tree", "--name-only", "origin/gh-pages", "--", CATALOG):
            catalogs.append(json.loads(git("show", "origin/gh-pages:" + CATALOG)))
    catalog = merge_catalog(*catalogs)
    for name, value in catalog.items():
        text, count = re.subn(
            r"^" + name + r" = (?:\[[\s\S]*?^\]|[^\n]+)$",
            lambda match: name + " = " + repr(value), text, flags=re.M,
        )
        if count != 1:
            raise ValueError("Unexpected documentation catalog layout: " + name)
    conf.write_text(text)
    destination = root / "docs/_build/dirhtml" / CATALOG
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(catalog, indent=2) + "\n")


if __name__ == "__main__":
    prepare(Path(__file__).resolve().parents[2])
