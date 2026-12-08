"""
Release orchestration tests: real archives/Git/signatures, mocked
publication.
"""

from contextlib import contextmanager
from io import BytesIO
import hashlib
import os
from pathlib import Path
import shutil
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import release
import signing
import test_signing

ROOT = Path(__file__).resolve().parents[2]


def metadata_fixture(root):
    files = {
        "cassandra/__init__.py": "__version_info__ = (3, 29, 13)\n",
        "docs/conf.py": (
            "TAGS = [\n    '3.29.13-scylla',\n]\n"
            "smv_latest_version = TAGS[-1] if TAGS else ''\n"
        ),
        "docs/installation.rst": 'It should print something like "3.29.13".\n',
        "CHANGELOG.rst": (
            "Unreleased\n==========\n\nBug Fixes\n---------\n* "
            "Fixed an issue.\n\n3.29.13\n=======\n2026-11-02\n"
        ),
    }
    for name, content in files.items():
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)


def archives(directory, version="3.29.14"):
    directory.mkdir(parents=True)
    metadata = (
        f"Metadata-Version: 2.4\nName: scylla-driver\n"
        f"Version: {version}\n"
    ).encode()
    wheel = (
        directory
        / f"scylla_driver-{version}-cp313-cp313-manylinux_2_28_x86_64.whl"
    )
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr(
            f"scylla_driver-{version}.dist-info/METADATA", metadata
        )
    source = directory / f"scylla_driver-{version}.tar.gz"
    with tarfile.open(source, "w:gz") as archive:
        member = tarfile.TarInfo(f"scylla_driver-{version}/PKG-INFO")
        member.size = len(metadata)
        archive.addfile(member, BytesIO(metadata))
    return wheel, source


@contextmanager
def isolated_git_environment():
    environment = {
        key: value for key, value in os.environ.items()
        if not key.startswith("GIT_")
    }
    environment.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
    with patch.dict(os.environ, environment, clear=True):
        yield


class MetadataTests(unittest.TestCase):
    def test_generated_catalog_does_not_need_release_tag_edits(self):
        with self.source() as root:
            conf = root / "docs/conf.py"
            original = (
                "TAGS = []\n"
                "smv_latest_version = TAGS[-1] if TAGS else ''\n"
            )
            conf.write_text(original)
            release.prepare_metadata(root, "3.29.14", "2026-11-05")
            self.assertEqual(conf.read_text(), original)
            self.assertEqual(release.prepared_metadata_date(root, "3.29.14"),
                             "2026-11-05")
            before = conf.read_bytes()
            self.assertEqual(
                release.prepare_metadata(root, "3.29.14", "2026-12-07"),
                "2026-11-05",
            )
            self.assertEqual(conf.read_bytes(), before)

    def test_populated_build_catalog_is_removed_from_release_metadata(self):
        with self.source() as root:
            conf = root / "docs/conf.py"
            conf.write_text(
                "TAGS = ['3.29.13-scylla', '3.30.0-scylla']\n"
                "smv_latest_version = TAGS[-1] if TAGS else ''\n"
            )
            release.prepare_metadata(root, "3.29.14", "2026-11-05")
            self.assertEqual(conf.read_text(),
                             "TAGS = []\n"
                             "smv_latest_version = TAGS[-1] if TAGS else ''\n")
            self.assertEqual(release.prepared_metadata_date(root, "3.29.14"),
                             "2026-11-05")

    @contextmanager
    def source(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            metadata_fixture(root)
            yield root

    def test_invalid_layout_leaves_all_metadata_unchanged(self):
        for name, invalid in (
            ("docs/conf.py", "OTHER_TAGS = []\n"),
            ("docs/installation.rst", "Missing version example.\n"),
        ):
            with self.subTest(name=name), self.source() as root:
                path = root / name
                original = path.read_bytes()
                path.write_text(invalid)
                before = {p: p.read_bytes() for p in root.rglob("*")
                          if p.is_file()}
                with self.assertRaises(release.Invalid):
                    release.prepare_metadata(root, "3.29.14", "2026-11-05")
                self.assertEqual(before, {p: p.read_bytes() for p in before})
                path.write_bytes(original)
                release.prepare_metadata(root, "3.29.14", "2026-11-05")
                self.assertEqual(release.prepared_metadata_date(root, "3.29.14"),
                                 "2026-11-05")

    def test_sha256_streams_large_files_on_supported_pythons(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "artifact"
            data = b"release artifact" * 100000
            path.write_bytes(data)
            self.assertEqual(release.sha256(
                path), hashlib.sha256(data).hexdigest())

    def test_release_metadata(self):
        with self.source() as root:
            original = (root / "CHANGELOG.rst").read_text()
            release.prepare_metadata(root, "3.29.14", "2026-11-05")
            self.assertIn(
                "__version_info__ = (3, 29, 14)",
                (root / "cassandra/__init__.py").read_text(),
            )
            changelog = (root / "CHANGELOG.rst").read_text()
            self.assertTrue(
                changelog.startswith(
                    "Unreleased\n==========\n\n3.29.14\n=======\n2026-11-05\n"
                )
            )
            self.assertIn(
                original.split("3.29.13\n")[0].split("Bug Fixes")[1], changelog
            )
            self.assertIn(
                "smv_latest_version = TAGS[-1] if TAGS else ''",
                (root / "docs/conf.py").read_text(),
            )
            self.assertIn(
                "    '3.29.14-scylla',\n]", (root / "docs/conf.py").read_text()
            )
            self.assertIn(
                '"3.29.14"', (root / "docs/installation.rst").read_text()
            )

    def test_invalid_and_nonincreasing_versions(self):
        for version in (
            "3.29.13",
            "3.28.0",
            "3.29.14rc1",
            "3.29",
            "03.29.14",
            "3.29.14\nx",
        ):
            with (
                self.subTest(version=version),
                self.source() as root,
                self.assertRaises(release.Invalid),
            ):
                release.prepare_metadata(root, version, "2026-11-05")

    def test_prepared_version_is_preserved_without_rewriting_files(self):
        with self.source() as root:
            release.prepare_metadata(root, "3.29.14", "2026-11-05")
            before = {
                p: p.read_bytes() for p in root.rglob("*") if p.is_file()
            }
            self.assertEqual(
                release.prepare_metadata(root, "3.29.14", "2026-12-02"),
                "2026-11-05",
            )
            self.assertEqual(before, {p: p.read_bytes() for p in before})

    def test_prepared_notes_accept_all_preserved_bullet_markers(self):
        for marker in ("*", "-", "+"):
            with self.subTest(marker=marker), self.source() as root:
                changelog = root / "CHANGELOG.rst"
                changelog.write_text(
                    changelog.read_text().replace("* Fixed", marker + " Fixed")
                )
                release.prepare_metadata(root, "3.29.14", "2026-11-05")
                before = changelog.read_bytes()
                self.assertEqual(
                    release.prepare_metadata(root, "3.29.14", "2026-12-02"),
                    "2026-11-05",
                )
                self.assertEqual(changelog.read_bytes(), before)

    def test_empty_bullets_are_not_prepared_notes(self):
        for marker in ("*", "-", "+"):
            with self.subTest(marker=marker), self.source() as root:
                release.prepare_metadata(root, "3.29.14", "2026-11-05")
                changelog = root / "CHANGELOG.rst"
                changelog.write_text(
                    changelog.read_text().replace(
                        "* Fixed an issue.", marker + " "
                    )
                )
                with self.assertRaisesRegex(
                    release.Invalid, "notes are empty"
                ):
                    release.prepare_metadata(root, "3.29.14", "2026-12-02")

    def test_plain_text_notes_survive_preparation_and_revalidation(self):
        with self.source() as root:
            changelog = root / "CHANGELOG.rst"
            changelog.write_text(
                changelog.read_text().replace(
                    "Bug Fixes\n---------\n* Fixed an issue.",
                    "Fix the connection issue (#123).",
                )
            )
            release.prepare_metadata(root, "3.29.14", "2026-11-05")
            before = {
                p: p.read_bytes() for p in root.rglob("*") if p.is_file()
            }
            self.assertEqual(
                release.prepare_metadata(root, "3.29.14", "2026-12-02"),
                "2026-11-05",
            )
            self.assertEqual(before, {p: p.read_bytes() for p in before})

    def test_empty_current_section_cannot_borrow_four_part_release_notes(self):
        with self.source() as root:
            release.prepare_metadata(root, "3.29.14", "2026-11-05")
            changelog = root / "CHANGELOG.rst"
            changelog.write_text(
                changelog.read_text()
                .replace("* Fixed an issue.", "")
                .replace(
                    "3.29.13\n=======\n2026-11-02",
                    "3.24.7.1\n========\n2026-11-02\n\nOld notes.",
                )
            )
            with self.assertRaisesRegex(release.Invalid, "notes are empty"):
                release.prepared_metadata_date(root, "3.29.14")

    def test_incomplete_prepared_metadata_is_rejected_without_changes(self):
        for filename, old, new in (
            ("CHANGELOG.rst", "2026-11-05", "not-a-date"),
            ("CHANGELOG.rst", "* Fixed an issue.", ""),
            (
                "CHANGELOG.rst",
                "Unreleased\n==========\n",
                "Unreleased\n==========\n\n* Pending change.\n",
            ),
            (
                "docs/conf.py",
                "TAGS = [",
                "OTHER_TAGS = [",
            ),
            ("docs/conf.py", "    '3.29.14-scylla',\n", ""),
            ("docs/installation.rst", '"3.29.14"', '"3.29.13"'),
        ):
            with (
                self.subTest(filename=filename, old=old),
                self.source() as root,
            ):
                release.prepare_metadata(root, "3.29.14", "2026-11-05")
                target = root / filename
                target.write_text(target.read_text().replace(old, new))
                before = {
                    p: p.read_bytes() for p in root.rglob("*") if p.is_file()
                }
                with self.assertRaises(release.Invalid):
                    release.prepare_metadata(root, "3.29.14", "2026-12-02")
                self.assertEqual(before, {p: p.read_bytes() for p in before})

    def test_changelog_missing_or_empty(self):
        for text in (
            "No unreleased entries",
            "Unreleased\n==========\n\n3.29.13\n=======\nOld\n",
            "Unreleased\n==========\n\nBug Fixes\n---------\n*\n\n"
            "3.29.13\n=======\nOld\n",
        ):
            with self.source() as root:
                (root / "CHANGELOG.rst").write_text(text)
                before = {
                    p: p.read_bytes() for p in root.rglob("*") if p.is_file()
                }
                with self.assertRaises(release.Invalid):
                    release.prepare_metadata(root, "3.29.14", "2026-11-05")
                self.assertEqual(before, {p: p.read_bytes() for p in before})
                metadata_fixture(root)
                release.prepare_metadata(root, "3.29.14", "2026-11-05")
                self.assertEqual(
                    release.prepared_metadata_date(root, "3.29.14"),
                    "2026-11-05",
                )

    def test_package_metadata_and_filename(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp) / "dist"
            archives(directory)
            self.assertEqual(
                len(release.package_hashes(directory, "3.29.14")), 2
            )
            with self.assertRaises(release.Invalid):
                release.package_hashes(directory, "3.29.15")
            (directory / "unexpected.txt").write_text("unexpected")
            with self.assertRaises(release.Invalid):
                release.package_hashes(directory, "3.29.14")

    def test_missing_platform_artifact(self):
        with tempfile.TemporaryDirectory() as temp:
            builds = Path(temp) / "builds"
            builds.mkdir()
            with self.assertRaisesRegex(release.Invalid, "platform"):
                release.collect(builds, Path(temp) / "dist", "3.29.14")


class GuardTests(unittest.TestCase):
    def test_blockers_past_first_page(self):
        first = [{"pull_request": {}, "html_url": "pr"}] * 100
        second = [
            {
                "html_url": (
                    "https://github.com/scylladb/python-driver/issues/123"
                )
            }
        ]
        with patch.object(release, "api", side_effect=[first, second]) as api:
            with self.assertRaisesRegex(release.Invalid, "/123"):
                release.blockers()
            self.assertIn("page=2", api.call_args_list[-1].args[0])

    def test_pagination_failure_is_not_absence(self):
        with patch.object(
            release, "api", side_effect=release.Invalid("Network failed")
        ):
            with self.assertRaises(release.Invalid):
                release.blockers()

    def test_push_target_must_allow_retained_commit(self):
        state = {"baseline": "baseline", "commit": "release"}
        for branch, accepted in [
            ("baseline", True),
            ("release", True),
            ("later", False),
            (None, False),
        ]:
            with (
                self.subTest(branch=branch),
                patch.object(
                    release, "launch_ref", return_value="refs/heads/master"
                ),
                patch.object(release, "remote_ref", return_value=branch),
            ):
                if accepted:
                    release.check_push_target(state)
                else:
                    with self.assertRaisesRegex(
                        release.Invalid, "manual recovery"
                    ):
                        release.check_push_target(state)

    def test_partial_upload_and_conflicts(self):
        expected = {"a.whl": "aaa", "b.whl": "bbb"}
        self.assertEqual(
            release.missing_packages(expected, []), ["a.whl", "b.whl"]
        )
        uploaded = [{"filename": "a.whl", "digests": {"sha256": "aaa"}}]
        self.assertEqual(
            release.missing_packages(expected, uploaded), ["b.whl"]
        )
        for files in (
            [{"filename": "a.whl", "digests": {"sha256": "changed"}}],
            [{"filename": "extra.whl", "digests": {"sha256": "aaa"}}],
            uploaded * 2,
            [dict(uploaded[0], yanked=True)],
        ):
            with self.subTest(files=files), self.assertRaises(release.Invalid):
                release.missing_packages(expected, files)

    def test_restore_expired_or_duplicate_artifacts_rejected(self):
        for artifacts in (
            [{"name": "release-state", "expired": True}],
            [{"name": "release-state", "expired": False}] * 2,
        ):
            with (
                patch.dict(os.environ, GITHUB_RUN_ID="12"),
                patch.object(release, "pages", return_value=iter(artifacts)),
                patch.object(release, "command") as command,
            ):
                with self.assertRaises(release.Invalid):
                    release.restore("release-state", Path("/unused"))
                command.assert_not_called()

    def test_missing_artifact_and_api_error_distinguished(self):
        with (
            patch.dict(os.environ, GITHUB_RUN_ID="12"),
            patch.object(release, "pages", return_value=iter([])),
        ):
            self.assertFalse(release.restore("release-state", Path("/unused")))
        with (
            patch.dict(os.environ, GITHUB_RUN_ID="12"),
            patch.object(
                release, "pages", side_effect=release.Invalid("denied")
            ),
        ):
            with self.assertRaises(release.Invalid):
                release.restore("release-state", Path("/unused"))

    def test_restore_state_rechecks_checkpoint_on_failed_job_rerun(self):
        for required in (False, True):
            with (
                self.subTest(required=required),
                patch.object(release, "restore", return_value=True) as restore,
                patch.object(release, "output") as output,
            ):
                release.restore_state(Path("/state"), required)
                restore.assert_called_once_with(
                    "release-state", Path("/state")
                )
                output.assert_called_once_with(retained="true")

    def test_fresh_signing_requires_an_absent_checkpoint(self):
        with (
            patch.object(release, "restore", return_value=False),
            patch.object(release, "output") as output,
        ):
            release.restore_state(Path("/state"))
            output.assert_called_once_with(retained="false")

    def test_expected_checkpoint_missing_cannot_trigger_new_signatures(self):
        with (
            patch.object(release, "restore", return_value=False),
            patch.object(release, "output") as output,
        ):
            with self.assertRaisesRegex(release.Invalid, "manual recovery"):
                release.restore_state(Path("/state"), require_retained=True)
            output.assert_not_called()

    def test_checkpoint_lookup_failure_cannot_trigger_new_signatures(self):
        with (
            patch.object(
                release, "restore", side_effect=release.Invalid("denied")
            ),
            patch.object(release, "output") as output,
        ):
            with self.assertRaisesRegex(release.Invalid, "denied"):
                release.restore_state(Path("/state"))
            output.assert_not_called()

    def test_restore_cli_preserves_the_required_checkpoint_guard(self):
        with (
            patch.object(
                release.sys,
                "argv",
                [
                    "release.py",
                    "restore",
                    "--state",
                    "/state",
                    "--require-retained",
                ],
            ),
            patch.object(release, "restore_state") as restore,
        ):
            self.assertEqual(release.main(), 0)
            restore.assert_called_once_with(Path("/state"), True)

    def test_preflight_blocker_stops_upload_preparation(self):
        with (
            patch.object(release, "verify_state", return_value={}),
            patch.object(
                release, "blockers", side_effect=release.Invalid("blocked")
            ),
            patch.object(release, "pypi") as pypi,
        ):
            with self.assertRaises(release.Invalid):
                release.prepublish(Path("/unused"), Path("/unused"))
            pypi.assert_not_called()

    def test_finish_orders_pypi_git_release(self):
        state = {"commit": "signed"}
        for failing in (None, "verify_pypi", "push", "github_release"):
            seen = []

            def operation(name):
                def run(*args):
                    seen.append(name)
                    if name == failing:
                        raise release.Invalid("external failure")

                return run

            with (
                patch.object(release, "verify_state", return_value=state),
                patch.object(
                    release,
                    "verify_pypi",
                    side_effect=operation("verify_pypi"),
                ),
                patch.object(
                    release, "blockers", side_effect=operation("blockers")
                ),
                patch.object(release, "push", side_effect=operation("push")),
                patch.object(
                    release,
                    "github_release",
                    side_effect=operation("github_release"),
                ),
            ):
                if failing:
                    with self.assertRaises(release.Invalid):
                        release.finish(Path("/unused"))
                else:
                    release.finish(Path("/unused"))
                order = ["verify_pypi", "blockers", "push", "github_release"]
                self.assertEqual(
                    seen,
                    order[: order.index(failing) + 1] if failing else order,
                )


# Keep expensive disposable key generation in the existing signing fixture.
class SignedStateTests(test_signing.SigningFixture):
    @contextmanager
    def prepared(
        self, ref="refs/heads/master", already_prepared=False, tags=()
    ):
        with self.repository() as directory:
            metadata_fixture(Path.cwd())
            if already_prepared:
                release.prepare_metadata(Path.cwd(), "3.29.14", "2026-11-05")
            release.git("add", ".")
            release.git(
                "-c",
                "user.name=Initial",
                "-c",
                "user.email=initial@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-m",
                "Metadata fixture",
            )
            baseline = release.git("rev-parse", "HEAD")
            for tag in tags:
                release.git("tag", tag)
            os.environ.update(
                GITHUB_SHA=baseline,
                GITHUB_RUN_ID="123",
                GITHUB_REF=ref,
                GITHUB_REPOSITORY=release.REPOSITORY,
                GITHUB_OUTPUT=str(directory / "outputs"),
            )
            candidate = directory / "candidate"
            with (
                patch.object(release, "blockers"),
                patch.object(release, "pypi", return_value=None),
                patch.object(release, "restore", return_value=False),
                patch.object(
                    release, "remote_ref", side_effect=lambda ref:
                    baseline if ref.startswith("refs/heads/") else None
                ) as remote,
            ):
                release.prepare(candidate, "3.29.14")
                self.assertEqual(remote.call_args_list, [
                    unittest.mock.call(ref),
                    unittest.mock.call("refs/tags/3.29.14-scylla"),
                ])
            # Credential jobs check out the original baseline, without metadata
            # changes.
            release.git("reset", "--hard", baseline)
            builds = directory / "builds"
            builds.mkdir()
            sample = directory / "sample"
            wheel, source = archives(sample)
            for index, name in enumerate(sorted(release.BUILD_ARTIFACTS)):
                target = builds / name
                target.mkdir()
                if name == "source-dist":
                    shutil.copyfile(source, target / source.name)
                else:
                    # Unique wheel tags stand in for the builder's independent
                    # platform artifacts.
                    destination = target / wheel.name.replace(
                        "x86_64.whl", f"platform{index}.whl"
                    )
                    shutil.copyfile(wheel, destination)
            yield directory, candidate, builds

    def test_maintenance_release_retains_prepared_tree_without_branch_identity(
        self,
    ):
        ref = "refs/heads/branch-3.29.x"
        with self.prepared(
            ref=ref, already_prepared=True, tags=("3.30.0-scylla",)
        ) as (
            directory,
            candidate,
            builds,
        ):
            info = release.load_candidate(candidate)
            self.assertNotIn("ref", info)
            self.assertEqual(info["date"], "2026-11-05")
            self.assertEqual(info["version"], "3.29.14")
            self.assertEqual(
                info["tree"],
                release.git("rev-parse", info["baseline"] + "^{tree}"),
            )
            state_dir = directory / "signed-state"
            release.create_signed(candidate, builds, state_dir)
            with (
                patch.dict(os.environ, GITHUB_REF="refs/heads/master"),
                patch.object(release, "remote_ref") as remote,
            ):
                state = release.verify_state(state_dir)
                self.assertNotIn("ref", state)
                self.assertEqual(state["tree"], info["tree"])
                remote.assert_not_called()

    def test_signing_and_verification_do_not_require_branch(self):
        with self.prepared() as (directory, candidate, builds):
            del os.environ["GITHUB_REF"]
            packages = directory / "packages"
            release.collect(builds, packages, "3.29.14")
            expected = release.package_hashes(packages, "3.29.14")
            state_dir = directory / "signed-state"
            with patch.object(release, "collect") as collect:
                release.create_signed(candidate, builds, state_dir, packages)
                collect.assert_not_called()
            state = release.verify_state(state_dir)
            self.assertEqual(state["packages"], expected)
            self.assertNotIn("ref", state)

    def test_maintenance_release_cannot_repeat_a_newer_patch(self):
        with self.assertRaisesRegex(
            release.Invalid, "increase existing releases"
        ):
            with self.prepared(
                ref="refs/heads/branch-3.29.x", tags=("3.29.15-scylla",)
            ):
                self.fail("A lower patch must not be prepared")

    def test_tested_tree_signed_and_retained_bytes_reused(self):
        with self.prepared() as (directory, candidate, builds):
            state_dir = directory / "signed-state"
            release.create_signed(candidate, builds, state_dir)
            original = {
                p.relative_to(state_dir): p.read_bytes()
                for p in state_dir.rglob("*")
                if p.is_file()
            }
            state = release.verify_state(state_dir)
            self.assertEqual(
                state["tree"],
                release.git("rev-parse", state["candidate"] + "^{tree}"),
            )
            self.assertNotEqual(state["commit"], state["candidate"])
            # Verification and recovery work after the signing credentials are
            # removed.
            del os.environ["RELEASE_GPG_PRIVATE_KEY_FILE"]
            del os.environ["RELEASE_GPG_PASSPHRASE"]
            release.verify_state(state_dir)
            self.assertEqual(
                original,
                {
                    p.relative_to(state_dir): p.read_bytes()
                    for p in state_dir.rglob("*")
                    if p.is_file()
                },
            )
            with self.assertRaisesRegex(release.Invalid, "overwrite"):
                release.create_signed(candidate, builds, state_dir)
            signature = state_dir / "SHA256SUMS.asc"
            original_signature = signature.read_bytes()
            signature.unlink()
            with self.assertRaisesRegex(release.Invalid, "incomplete"):
                release.verify_state(state_dir)
            signature.write_bytes(original_signature)
            package = next((state_dir / "dist").glob("*.whl"))
            package.write_bytes(b"altered")
            with self.assertRaises(
                (release.Invalid, zipfile.BadZipFile, tarfile.ReadError)
            ):
                release.verify_state(state_dir)

    def test_resume_preparation_uses_original_candidate_even_after_pypi_upload(
        self,
    ):
        with self.prepared() as (directory, candidate, builds):
            original = (candidate / "candidate.json").read_bytes()
            with (
                patch.object(release, "blockers"),
                patch.object(release, "restore", return_value=True),
                patch.object(release, "pypi") as pypi,
                patch.object(release, "remote_ref") as remote,
            ):
                release.prepare(candidate, "3.29.14")
                pypi.assert_not_called()
                remote.assert_not_called()
            self.assertEqual(
                original, (candidate / "candidate.json").read_bytes()
            )

    def test_candidate_tag_and_tree_consistency(self):
        with self.prepared() as (directory, candidate, builds):
            info = release.read_json(candidate / "candidate.json")
            for key, value in [
                ("tag", "3.29.15-scylla"),
                ("tree", "0" * 40),
                ("baseline", "0" * 40),
                ("candidate", "0" * 40),
            ]:
                changed = dict(info, **{key: value})
                release.write_json(candidate / "candidate.json", changed)
                with self.assertRaises(release.Invalid):
                    release.load_candidate(candidate)
            release.write_json(candidate / "candidate.json", info)

    def test_initial_launch_rejects_existing_tag_or_pypi_version(self):
        with self.prepared() as (directory, candidate, builds):
            baseline = os.environ["GITHUB_SHA"]
            for tag, published in [("existing-tag", None), (None, [])]:
                with (
                    patch.object(release, "blockers"),
                    patch.object(release, "restore", return_value=False),
                    patch.object(release, "pypi", return_value=published),
                    patch.object(
                        release,
                        "remote_ref",
                        side_effect=lambda ref: baseline
                        if ref.endswith("/master")
                        else tag,
                    ),
                ):
                    with self.assertRaises(release.Invalid):
                        release.prepare(
                            directory / "other-candidate", "3.29.14"
                        )

    def test_unsupported_launch_rejected_before_network(self):
        for ref in (
            "refs/heads/feature",
            "refs/tags/3.29.14-scylla",
            "refs/heads/branch-",
            "refs/pull/1/merge",
        ):
            with (
                self.subTest(ref=ref),
                patch.dict(os.environ, GITHUB_REF=ref),
                patch.object(release, "blockers") as blockers,
            ):
                with self.assertRaises(release.Invalid):
                    release.prepare(Path("/unused"), "3.29.14")
                blockers.assert_not_called()

    def test_signing_failure_removes_temporary_keyrings(self):
        with (
            self.prepared() as (directory, candidate, builds),
            patch.object(
                signing,
                "sign_files",
                side_effect=signing.SigningError("failed"),
            ),
        ):
            with self.assertRaises(signing.SigningError):
                release.create_signed(candidate, builds, directory / "state")
            self.assertFalse(list(directory.glob("release-signing-*")))


if __name__ == "__main__":
    unittest.main()
