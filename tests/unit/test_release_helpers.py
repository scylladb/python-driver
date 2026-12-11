# Copyright ScyllaDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"Exercise release metadata and publication guards in the primary unit suite."

import importlib.util
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


def load_helpers():
    directory = Path(__file__).resolve().parents[2] / "scripts/release"

    def load(name, filename):
        spec = importlib.util.spec_from_file_location(
            name, directory / filename
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    signing = load("_driver_release_signing", "signing.py")
    # The CLI imports its adjacent signing module by name. Keep that alias
    # local
    # to loading the helper so collection cannot affect other unit tests.
    missing = object()
    previous = sys.modules.get("signing", missing)
    sys.modules["signing"] = signing
    try:
        return load("_driver_release", "release.py")
    finally:
        if previous is missing:
            del sys.modules["signing"]
        else:
            sys.modules["signing"] = previous


release = load_helpers()


class ReleasePublicationBoundaryTests(unittest.TestCase):
    def test_public_verification_cannot_publish(self):
        state = {"version": "3.29.14"}
        with (
            patch.object(sys, "argv", ["release.py", "verify-pypi"]),
            patch.object(release, "verify_state", return_value=state),
            patch.object(release, "verify_pypi") as verify,
            patch.object(release, "push") as push,
            patch.object(release, "github_release") as github,
        ):
            self.assertEqual(release.main(), 0)
            verify.assert_called_once_with(state)
            push.assert_not_called()
            github.assert_not_called()

    def test_publication_does_not_repeat_public_pypi_polling(self):
        with (
            patch.object(sys, "argv", ["release.py", "publish"]),
            patch.object(release, "publish") as publish,
            patch.object(release, "verify_pypi") as verify,
            patch.object(release, "finish") as finish,
        ):
            self.assertEqual(release.main(), 0)
            publish.assert_called_once()
            verify.assert_not_called()
            finish.assert_not_called()


class ReleaseVersionTests(unittest.TestCase):
    def test_branch_drift_fails_before_build_preparation(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, GITHUB_SHA="baseline"),
            patch.object(
                release, "launch_ref", return_value="refs/heads/master"
            ),
            patch.object(release, "blockers"),
            patch.object(release, "restore", return_value=False),
            patch.object(release, "git", return_value="baseline"),
            patch.object(release, "remote_ref", return_value="moved"),
            patch.object(release, "pypi") as pypi,
        ):
            with self.assertRaisesRegex(release.Invalid, "branch moved"):
                release.prepare(Path(directory) / "candidate", "3.29.14")
            pypi.assert_not_called()

    def test_maintenance_release_matches_its_branch_line(self):
        for ref in ("refs/heads/branch-3.29", "refs/heads/branch-3.29.x"):
            with self.subTest(ref=ref):
                release.check_version_order("3.29.14", ref, [])
                for version in ("3.30.5", "4.0.0"):
                    with self.assertRaisesRegex(
                        release.Invalid, "major.minor"
                    ):
                        release.check_version_order(version, ref, [])

    def test_canonical_stable_version(self):
        self.assertEqual(release.stable("3.29.14"), (3, 29, 14))
        self.assertGreater(release.stable("3.30.0"), release.stable("3.29.99"))

    def test_ambiguous_or_prerelease_versions_are_rejected(self):
        for version in (
            "3.29",
            "3.29.14rc1",
            "03.29.14",
            "3.29.14-scylla",
            "3.29.14\n",
        ):
            with (
                self.subTest(version=version),
                self.assertRaises(release.Invalid),
            ):
                release.stable(version)

    def test_preparation_promotes_changelog_and_updates_all_versions(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            files = {
                "cassandra/__init__.py": "__version_info__ = (3, 29, 13)\n",
                "CHANGELOG.rst": "Unreleased\n==========\n\nBug "
                "Fixes\n---------\n* Fixed "
                "routing.\n\n3.29.13\n=======\n2026-11-02\n",
                "docs/conf.py": "TAGS = [\n    '3.29.13-scylla',\n]\n"
                "smv_latest_version = TAGS[-1] if TAGS else ''\n",
                "docs/installation.rst": "It should print something like "
                '"3.29.13".\n',
            }
            for name, content in files.items():
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(content)
            release.prepare_metadata(root, "3.29.14", "2026-11-05")
            self.assertEqual(
                (root / "cassandra/__init__.py").read_text(),
                "__version_info__ = (3, 29, 14)\n",
            )
            changelog = (root / "CHANGELOG.rst").read_text()
            self.assertTrue(
                changelog.startswith(
                    "Unreleased\n==========\n\n3.29.14\n=======\n2026-11-05\n"
                )
            )
            self.assertEqual(changelog.count("* Fixed routing."), 1)
            self.assertIn("3.29.13\n=======\n2026-11-02\n", changelog)
            conf = (root / "docs/conf.py").read_text()
            self.assertIn("    '3.29.14-scylla',\n]", conf)
            self.assertIn("smv_latest_version = TAGS[-1] if TAGS else ''", conf)
            self.assertIn(
                '"3.29.14"', (root / "docs/installation.rst").read_text()
            )
            before = {
                p: p.read_bytes() for p in root.rglob("*") if p.is_file()
            }
            self.assertEqual(
                release.prepare_metadata(root, "3.29.14", "2026-12-02"),
                "2026-11-05",
            )
            self.assertEqual(before, {p: p.read_bytes() for p in before})

    def test_only_master_and_maintenance_branches_are_release_targets(self):
        for ref in (
            "refs/heads/master",
            "refs/heads/branch-3.29.x",
            "refs/heads/branch-next/stable",
        ):
            with (
                self.subTest(ref=ref),
                patch.dict(
                    os.environ, GITHUB_REPOSITORY=release.REPOSITORY,
                    GITHUB_REF=ref,
                ),
            ):
                self.assertEqual(release.launch_ref(), ref)
        for ref in (
            "",
            "master",
            "refs/heads/feature",
            "refs/heads/branch-",
            "refs/tags/3.29.14-scylla",
        ):
            with (
                self.subTest(ref=ref),
                patch.dict(
                    os.environ, GITHUB_REPOSITORY=release.REPOSITORY,
                    GITHUB_REF=ref,
                ),
                self.assertRaises(release.Invalid),
            ):
                release.launch_ref()

    def test_publication_checks_the_destination_branch(self):
        ref = "refs/heads/branch-3.29.x"
        with (
            patch.dict(
                os.environ, GITHUB_REPOSITORY=release.REPOSITORY,
                GITHUB_REF=ref,
            ),
            patch.object(
                release, "remote_ref", return_value="baseline"
            ) as remote,
        ):
            release.check_push_target({
                "baseline": "baseline", "commit": "signed",
            })
            remote.assert_called_once_with(ref)


class ReleasePublicationGuardTests(unittest.TestCase):
    def github_notes(self, hidden_draft=False):
        state = {
            "tag": "3.29.14-scylla",
            "tag_object": "signed-tag",
            "commit": "signed-commit",
            "version": "3.29.14",
        }
        existing = {
            "id": 1, "tag_name": state["tag"], "draft": True,
            "immutable": True, "body": "Previously generated notes",
        }
        creations = []
        listings = []

        def api(endpoint, **kwargs):
            if endpoint == "releases/tags/" + state["tag"]:
                return None
            if endpoint.startswith("releases?per_page=100&page="):
                listings.append(endpoint)
                if hidden_draft:
                    if endpoint.endswith("page=1"):
                        return [{"tag_name": "other"}] * 100
                    return [existing.copy()]
                return []
            if endpoint == "releases/1/assets?per_page=100&page=1":
                return []
            if endpoint == "releases/1":
                return existing.copy()
            if endpoint == "releases/latest":
                return {"tag_name": "3.30.0-scylla"}
            raise AssertionError(endpoint)

        def gh(*args, payload=None, **kwargs):
            if args[0] == "repos/scylladb/python-driver/releases":
                creations.append(payload)
                return existing.copy()
            self.assertEqual(
                args[0], "repos/scylladb/python-driver/releases/1"
            )
            self.assertEqual(payload, {"draft": False, "make_latest": "false"})
            existing["draft"] = False
            return None

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(release, "remote_ref", return_value="signed-tag"),
            patch.object(release, "api", side_effect=api),
            patch.object(release, "gh", side_effect=gh),
        ):
            release.github_release(Path(directory), state)
        self.assertFalse(existing["draft"])
        self.assertEqual(existing["body"], "Previously generated notes")
        return creations, listings

    def test_new_release_generates_notes_on_the_signed_draft(self):
        creations, listings = self.github_notes()
        self.assertEqual(len(creations), 1)
        payload = creations[0]
        self.assertTrue(payload["generate_release_notes"])
        self.assertTrue(payload["draft"])
        self.assertFalse(payload["prerelease"])
        self.assertEqual(payload["tag_name"], "3.29.14-scylla")
        self.assertEqual(payload["name"], "Release 3.29.14")
        self.assertEqual(payload["target_commitish"], "signed-commit")
        self.assertIn("SHA256SUMS", payload["body"])
        self.assertEqual(listings, ["releases?per_page=100&page=1"])

    def test_hidden_draft_preserves_notes_past_first_page(self):
        creations, listings = self.github_notes(hidden_draft=True)
        self.assertEqual(creations, [])
        self.assertEqual(listings, [
            "releases?per_page=100&page=1", "releases?per_page=100&page=2",
        ])

    def test_failed_draft_listing_cannot_create_a_release(self):
        with (
            patch.object(release, "remote_ref", return_value="signed-tag"),
            patch.object(release, "api", side_effect=[
                None, release.Invalid("listing unavailable"),
            ]),
            patch.object(release, "gh") as gh,
        ):
            with self.assertRaisesRegex(
                release.Invalid, "listing unavailable"
            ):
                release.github_release(Path("/unused"), {
                    "tag": "3.29.14-scylla", "tag_object": "signed-tag",
                })
            gh.assert_not_called()

    def test_failed_publication_rerun_selects_existing_signed_checkpoint(self):
        with (
            patch.object(release, "restore", return_value=True) as restore,
            patch.object(release, "output") as output,
        ):
            release.restore_state(Path("/state"))
            restore.assert_called_once_with("release-state", Path("/state"))
            output.assert_called_once_with(retained="true")

    def test_missing_expected_checkpoint_cannot_enable_signing(self):
        with (
            patch.object(release, "restore", return_value=False),
            patch.object(release, "output") as output,
        ):
            with self.assertRaisesRegex(release.Invalid, "manual recovery"):
                release.restore_state(Path("/state"), require_retained=True)
            output.assert_not_called()

    def test_only_missing_pypi_files_are_selected(self):
        expected = {"linux.whl": "linux-hash", "windows.whl": "windows-hash"}
        uploaded = [
            {"filename": "linux.whl", "digests": {"sha256": "linux-hash"}}
        ]
        self.assertEqual(
            release.missing_packages(expected, uploaded), ["windows.whl"]
        )

    def test_conflicting_or_yanked_pypi_files_are_rejected(self):
        for item in (
            {"filename": "linux.whl", "digests": {"sha256": "changed"}},
            {"filename": "extra.whl", "digests": {"sha256": "original"}},
            {
                "filename": "linux.whl",
                "digests": {"sha256": "original"},
                "yanked": True,
            },
        ):
            with self.subTest(item=item), self.assertRaises(release.Invalid):
                release.missing_packages({"linux.whl": "original"}, [item])

    def test_branch_movement_prevents_updating_the_push_target(self):
        with (
            patch.object(
                release, "launch_ref", return_value="refs/heads/master"
            ),
            patch.object(
                release, "remote_ref", return_value="intervening-commit"
            ),
        ):
            with self.assertRaisesRegex(release.Invalid, "manual recovery"):
                release.check_push_target({
                    "baseline": "baseline", "commit": "signed-commit",
                })

    def test_already_pushed_signed_commit_is_an_allowed_push_target(self):
        with (
            patch.object(
                release, "launch_ref", return_value="refs/heads/master"
            ),
            patch.object(release, "remote_ref", return_value="signed-commit"),
        ):
            release.check_push_target({
                "baseline": "baseline", "commit": "signed-commit",
            })

    def test_release_blockers_are_checked_past_the_first_page(self):
        first = [{"pull_request": {}, "html_url": "pull-request"}] * 100
        second = [
            {
                "html_url": "https://github.com/scylladb/python-driver/is"
                "sues/123"
            }
        ]
        with patch.object(release, "api", side_effect=[first, second]) as api:
            with self.assertRaisesRegex(release.Invalid, "/123"):
                release.blockers()
            self.assertIn("page=2", api.call_args.args[0])

    def test_blocker_api_errors_cannot_allow_publication(self):
        with patch.object(
            release, "api", side_effect=release.Invalid("request failed")
        ):
            with self.assertRaises(release.Invalid):
                release.blockers()
