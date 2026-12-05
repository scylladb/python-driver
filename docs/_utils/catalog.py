"""Generate documentation versions from stable ScyllaDB release tags."""

from pathlib import Path
import re
import subprocess


def release_catalog(root):
    output = subprocess.check_output(
        ["git", "tag", "--list", "*-scylla"], cwd=root, text=True,
    )
    # Include historical four-part releases such as 3.24.7.1-scylla.
    tags = [
        tag for tag in output.splitlines()
        if re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:\.[0-9]+)?-scylla", tag)
    ]
    tags.sort(key=lambda tag: tuple(map(int, tag[:-7].split("."))))
    if not tags:
        raise ValueError(
            "No stable ScyllaDB release tags found; fetch all tags first."
        )
    return {"TAGS": tags, "LATEST_VERSION": tags[-1]}


def prepare(root):
    conf = root / "docs/conf.py"
    text = conf.read_text()
    catalog = release_catalog(root)
    for name, value in catalog.items():
        text, count = re.subn(
            r"^" + name + r" = (?:\[\n[\s\S]*?^\]|[^\n]+)$",
            lambda match: name + " = " + repr(value), text, flags=re.M,
        )
        if count != 1:
            raise ValueError(
                "Unexpected documentation catalog layout: " + name
            )
    conf.write_text(text)


if __name__ == "__main__":
    prepare(Path(__file__).resolve().parents[2])
