"""Select documentation releases without a maintained tag list."""

import json
import re
import subprocess

MAX_MINOR_LINES = 8
FULL_PATCH_LINES = 2


def published_tags(root):
    """Exclude tags whose release has not completed publication."""
    pages = json.loads(subprocess.check_output(
        ["gh", "api", "--paginate", "--slurp",
         "repos/scylladb/python-driver/releases?per_page=100"],
        cwd=root, text=True,
    ))
    return [item["tag_name"] for page in pages for item in page
            if not item["draft"] and not item["prerelease"]]


def release_catalog(root, tags=None, candidate=None):
    def version(tag):
        if not isinstance(tag, str) or not re.fullmatch(
            r"[0-9]+\.[0-9]+\.[0-9]+(?:\.[0-9]+)?-scylla", tag
        ):
            raise ValueError("Invalid stable documentation tag: " + repr(tag))
        return tuple(map(int, tag[:-7].split(".")))

    if tags is None:
        tags = subprocess.check_output(
            ["git", "tag", "--list", "*-scylla"],
            cwd=root,
            text=True,
        ).splitlines()
    if candidate is not None:
        version(candidate)
        tags = [*tags, candidate]
    # Include historical four-part releases such as 3.24.7.1-scylla.
    tags = [
        tag
        for tag in tags
        if re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:\.[0-9]+)?-scylla", tag)
    ]
    tags = sorted(set(tags), key=version)
    if not tags:
        raise ValueError(
            "No stable ScyllaDB release tags found; fetch all tags first."
        )
    lines = {}
    for tag in tags:
        lines.setdefault(version(tag)[:2], []).append(tag)
    selected = []
    retained = sorted(lines, reverse=True)[:MAX_MINOR_LINES]
    for index, line in enumerate(retained):
        selected.extend(
            lines[line] if index < FULL_PATCH_LINES else lines[line][-1:]
        )
    return {"TAGS": sorted(selected, key=version)}


def prepare(root, tags=None, overrides=None, candidate=None):
    """Update catalog assignments without changing other Sphinx settings."""
    conf = root / "docs/conf.py"
    text = conf.read_text()
    catalog = release_catalog(root, tags, candidate)
    for name, value in {**catalog, **(overrides or {})}.items():
        text, count = re.subn(
            r"^" + re.escape(name) + r" = (?:\[\n[\s\S]*?^\]|[^\n]+)$",
            lambda match: name + " = " + repr(value),
            text,
            flags=re.M,
        )
        if count != 1:
            raise ValueError(
                "Unexpected documentation catalog layout: " + name
            )
    conf.write_text(text)
    return catalog
