"""Generate documentation versions from stable ScyllaDB release tags."""

import importlib.util
import os
from pathlib import Path
import re
import subprocess


ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "release_docs_catalog",
    ROOT / "scripts/release/docs_catalog.py",
)
catalog = importlib.util.module_from_spec(spec)
spec.loader.exec_module(catalog)
release_catalog = catalog.release_catalog
prepare = catalog.prepare


def prepare_site(root, release_tag=None, published_only=False):
    """Build a dispatched legacy release even outside the menu window."""
    if release_tag:
        if not re.fullmatch(
            r"[0-9]+\.[0-9]+\.[0-9]+(?:\.[0-9]+)?-scylla", release_tag
        ):
            raise ValueError("Invalid release documentation tag.")
        subprocess.run(
            ["git", "rev-parse", "--verify", "refs/tags/" + release_tag],
            cwd=root, check=True, capture_output=True,
        )
    tags = catalog.published_tags(root) if published_only else None
    if published_only and release_tag and release_tag not in tags:
        raise ValueError("Release documentation requires a published release.")
    selected = prepare(root, tags=tags)
    conf_path = root / "docs/conf.py"
    text = re.sub(
        r"\n# BEGIN dispatched release override\n[\s\S]*?"
        r"# END dispatched release override\n",
        "", conf_path.read_text(),
    )
    conf_path.write_text(text)
    if release_tag and release_tag not in selected["TAGS"]:
        with (root / "docs/conf.py").open("a") as conf:
            conf.write(
                "\n# BEGIN dispatched release override\nsmv_tag_whitelist += "
                + repr("|^" + re.escape(release_tag) + "$")
                + "\nhtml_theme_options['hide_version_dropdown'] = ["
                "*html_theme_options.get('hide_version_dropdown', []), "
                + repr(release_tag) + "]\n"
                "# END dispatched release override\n"
            )
    return selected


if __name__ == "__main__":
    prepare_site(ROOT, os.environ.get("RELEASE_DOCS_TAG"),
                 os.environ.get("PUBLISHED_DOCS_ONLY") == "true")
