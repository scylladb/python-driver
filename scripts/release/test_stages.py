"""Exercise staged handoff, real signing and resumable fake publishers."""

import ast
from io import BytesIO
from contextlib import contextmanager
from pathlib import Path
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import release
import stages
import test_release

REHEARSAL = "maintainer/python-driver"


class ReleaseBoundaryTests(unittest.TestCase):
    def test_rehearsals_accept_other_forks_but_never_upstream(self):
        for repo in (REHEARSAL, "another-maintainer/python-driver"):
            with patch.dict(os.environ, GITHUB_REPOSITORY=repo):
                self.assertEqual(stages.repository(True), repo)
                with self.assertRaises(release.Invalid):
                    stages.repository(False)
        with patch.dict(os.environ, GITHUB_REPOSITORY=stages.UPSTREAM):
            self.assertEqual(stages.repository(False), stages.UPSTREAM)
            with self.assertRaises(release.Invalid):
                stages.repository(True)


class ReleaseMessageTests(unittest.TestCase):
    def test_plain_text_notes_are_included_in_merge_message(self):
        text = (
            "Unreleased\n==========\n\n99.0.1\n======\n2026-12-03\n\n"
            "Fix connection recovery (#123).\n\n"
            "3.29.13\n=======\n2026-11-02\nOld notes."
        )
        with patch.object(stages, "git", return_value=text):
            message = stages.release_message(
                {
                    "candidate": "candidate",
                    "version": "99.0.1",
                    "tag": "99.0.1-scylla",
                    "target_ref": "refs/heads/master",
                    "repository": REHEARSAL,
                    "pr": 1,
                }
            )
        self.assertIn("Fix connection recovery (#123).", message)
        self.assertNotIn("Old notes", message)
        self.assertTrue(message.endswith("\n\nRelease-Publisher: true\n"))

    def test_notes_stop_before_older_three_or_four_part_releases(self):
        notes = (
            "Bug Fixes\n---------\n* Fix the current release.\n"
            "  Keep its details (#123)."
        )
        for previous in ("3.29.13", "3.24.7.1"):
            with self.subTest(previous=previous):
                text = (
                    "Unreleased\n==========\n\n99.0.1\n======\n2026-12-03\n\n"
                    + notes
                    + "\n\n"
                    + previous
                    + "\n=======\n2026-11-02\n"
                    "\n* Old release change.\n"
                )
                self.assertEqual(
                    release.changelog_notes(text, "99.0.1"),
                    ("2026-12-03", notes),
                )

    def test_older_notes_cannot_fill_an_empty_current_release(self):
        text = ("Unreleased\n==========\n\n99.0.1\n======\n2026-12-03\n\n"
                "3.24.7.1\n========\n2026-11-02\n\n* Old release change.\n")
        with self.assertRaisesRegex(release.Invalid, "notes are empty"):
            release.changelog_notes(text, "99.0.1")

    def test_notes_must_match_the_selected_version(self):
        text = (
            "Unreleased\n==========\n\n99.0.1\n======\n2026-12-03\n\n* Fix.\n"
        )
        with self.assertRaisesRegex(release.Invalid, "dated prepared release"):
            release.changelog_notes(text, "99.0.2")

    def test_invalid_release_date_is_rejected(self):
        text = (
            "Unreleased\n==========\n\n99.0.1\n======\n2026-02-30\n\n* Fix.\n"
        )
        with self.assertRaises(ValueError):
            release.changelog_notes(text, "99.0.1")


class PreflightRequestTests(unittest.TestCase):
    @contextmanager
    def request(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            event = root / "event.json"
            stages.write(event, {"pull_request": {
                "head": {"repo": {"full_name": REHEARSAL}},
                "base": {"ref": "branch-test"},
            }})
            with (
                patch.dict(os.environ, GITHUB_REPOSITORY=REHEARSAL,
                           GITHUB_RUN_ID="123", GITHUB_SHA="source",
                           GITHUB_EVENT_PATH=str(event)),
                patch.object(
                    stages, "git", return_value="base refs/heads/branch-test"),
            ):
                yield root / "request.json"

    def test_dispatch_id_is_saved_and_reused_without_history(self):
        with self.request() as checkpoint, patch.object(
            stages, "api", side_effect=[
                {"total_count": 0, "workflow_runs": []},
                {"workflow_run_id": 456},
            ],
        ) as api:
            stages.request_preflight("99.0.2", True, checkpoint)
            self.assertEqual(stages.read(checkpoint)["run_id"], 456)
            self.assertIn("branch=branch-test&head_sha=base",
                          api.call_args_list[0].args[0])
            self.assertIn("X-GitHub-Api-Version: 2026-03-10",
                          api.call_args.args)
            api.reset_mock(side_effect=True)
            stages.request_preflight("99.0.2", True, checkpoint)
            api.assert_not_called()
            with patch.dict(os.environ, GITHUB_SHA="another-source"):
                with self.assertRaisesRegex(release.Invalid, "another validation run"):
                    stages.request_preflight("99.0.2", True, checkpoint)
            api.assert_not_called()

    def test_capped_history_fails_without_duplicate_dispatch(self):
        with self.request() as checkpoint, patch.object(
            stages, "api", return_value={"total_count": 1000, "workflow_runs": []}
        ) as api:
            with self.assertRaisesRegex(release.Invalid, "history is capped"):
                stages.request_preflight("99.0.2", True, checkpoint)
            self.assertEqual(api.call_count, 1)
            self.assertFalse(checkpoint.exists())

    def test_approval_wait_and_caller_retry_reuse_recorded_run(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            event = root / "event.json"
            stages.write(event, {"pull_request": {
                "head": {"repo": {"full_name": REHEARSAL}},
                "base": {"ref": "branch-test"},
            }})
            workflow = None
            dispatches = []

            def api(path, *args, **kwargs):
                nonlocal workflow
                if path.endswith("/dispatches"):
                    dispatches.append(kwargs["payload"])
                    request = kwargs["payload"]["inputs"]["request-id"]
                    workflow = {
                        "id": 456,
                        "display_title": "Release preflight " + request,
                        "head_sha": "base",
                        "status": "waiting",
                        "conclusion": None,
                        "path": ".github/workflows/release-publish.yml",
                        "event": "workflow_dispatch",
                        "html_url": "https://github.com/run/456",
                    }
                    return None
                elif "/runs?" in path:
                    return {"workflow_runs": [workflow] if workflow else []}
                else:
                    self.assertTrue(path.endswith("/runs/456"))
                    return workflow

            with (
                patch.dict(
                    os.environ,
                    GITHUB_REPOSITORY=REHEARSAL,
                    GITHUB_RUN_ID="123",
                    GITHUB_SHA="source",
                    GITHUB_EVENT_PATH=str(event),
                ),
                patch.object(
                    stages, "git", return_value="base refs/heads/branch-test"
                ),
                patch.object(stages, "api", side_effect=api),
                patch.object(stages.time, "sleep") as sleep,
            ):
                checkpoint = root / "preflight/request.json"
                stages.request_preflight("99.0.2", True, checkpoint)
                original = checkpoint.read_bytes()
                # Preflight can remain pending beyond the old ten-minute limit.
                with self.assertRaisesRegex(
                    release.Invalid, "rerun only this failed wait job"
                ):
                    stages.wait_preflight(checkpoint, True, attempts=22)
                self.assertEqual(sleep.call_count, 22)
                self.assertEqual(checkpoint.read_bytes(), original)
                stages.request_preflight("99.0.2", True, checkpoint)
                self.assertEqual(len(dispatches), 1)
                self.assertEqual(checkpoint.read_bytes(), original)
                workflow.update(status="completed", conclusion="success")
                stages.wait_preflight(checkpoint, True, attempts=1)
                self.assertEqual(len(dispatches), 1)
                workflow["conclusion"] = "failure"
                with self.assertRaisesRegex(
                    release.Invalid, "rerun its failed jobs"
                ):
                    stages.wait_preflight(checkpoint, True, attempts=1)
                workflow["head_sha"] = "another-base"
                with self.assertRaisesRegex(
                    release.Invalid, "identity differs"
                ):
                    stages.wait_preflight(checkpoint, True, attempts=1)
                with patch.dict(os.environ, GITHUB_RUN_ID="other-caller"):
                    with self.assertRaisesRegex(
                        release.Invalid, "another validation run"
                    ):
                        stages.wait_preflight(checkpoint, True, attempts=1)


class MetadataDiffTests(unittest.TestCase):
    def setUp(self):
        environment = test_release.isolated_git_environment()
        environment.__enter__()
        self.addCleanup(environment.__exit__, None, None, None)

    def test_only_literal_values_can_change_in_place(self):
        original = Path.cwd()
        with tempfile.TemporaryDirectory() as temporary:
            os.chdir(temporary)
            try:
                stages.git("init", "--quiet")
                for path, before, after in (
                    ("cassandra/__init__.py",
                     "__version_info__ = (3, 29, 13)\n"
                     "__version__ = str(__version_info__)\n",
                     "__version_info__ = (3, 29, 14)\n"
                     "__version__ = str(__version_info__)\n"),
                    ("docs/conf.py", "TAGS = []\nlatest = TAGS[-1:]\n",
                     "TAGS = ['3.29.14-scylla']\nlatest = TAGS[-1:]\n"),
                ):
                    target = Path(path)
                    target.parent.mkdir(exist_ok=True)
                    target.write_text(before)
                    stages.git("add", path)
                    stages.git(
                        "-c", "user.name=Test",
                        "-c", "user.email=test@example.invalid",
                        "-c", "commit.gpgsign=false", "commit", "--quiet",
                        "-m", "Baseline",
                    )
                    baseline = stages.git("rev-parse", "HEAD")
                    assignment, use = after.splitlines(keepends=True)
                    for changed, accepted in (
                        (after, True), (use + assignment, False),
                        (assignment + after, False), (use, False),
                    ):
                        target.write_text(changed)
                        stages.git("add", path)
                        stages.git(
                            "-c", "user.name=Test",
                            "-c", "user.email=test@example.invalid",
                            "-c", "commit.gpgsign=false", "commit", "--quiet",
                            "--allow-empty", "-m", "Change",
                        )
                        with self.subTest(path=path, changed=changed):
                            if accepted:
                                stages.check_release_diff(baseline, "HEAD")
                            else:
                                with self.assertRaisesRegex(
                                    release.Invalid, "executable code"
                                ):
                                    stages.check_release_diff(baseline, "HEAD")
                    stages.git("reset", "--hard", baseline)
            finally:
                os.chdir(original)


class CredentialBoundaryTests(unittest.TestCase):
    def test_public_preflight_does_not_use_release_credentials(self):
        with (
            patch.dict(os.environ, GITHUB_REPOSITORY=stages.UPSTREAM,
                       GITHUB_SHA="source", GITHUB_REF="refs/heads/master"),
            patch.object(stages, "git", return_value=""),
            patch.object(stages, "api") as api,
            patch.object(release, "blockers"),
            patch.object(release, "pypi", return_value=None),
            patch.object(stages, "signer") as signer,
            patch.object(stages, "urlopen") as oidc,
        ):
            stages.preflight_checks("99.0.1", False)
            self.assertEqual(api.call_args.args[0],
                             "repos/" + stages.UPSTREAM +
                             "/releases/generate-notes")
            self.assertEqual(api.call_count, 1)
            signer.assert_not_called()
            oidc.assert_not_called()

    def test_production_preflight_needs_no_admin_access(self):
        with (
            patch.dict(os.environ, GITHUB_REPOSITORY=stages.UPSTREAM,
                       GITHUB_REF="refs/heads/branch-3.29.x",
                       ACTIONS_ID_TOKEN_REQUEST_URL="https://example.invalid?x=1",
                       ACTIONS_ID_TOKEN_REQUEST_TOKEN="request-token"),
            patch.object(stages, "api", side_effect=PermissionError) as api,
            patch.object(stages, "signer") as signer,
            patch.object(stages.signing, "signing_session") as signing,
            patch.object(release, "git") as push,
            patch.object(stages, "urlopen", side_effect=[
                BytesIO(b'{"value":"oidc-token"}'),
                BytesIO(b'{"token":"short-lived-pypi-token"}'),
            ]) as network,
        ):
            stages.preflight("99.0.1", False)
            api.assert_not_called()
            signer.assert_called_once_with(False)
            signing.assert_called_once_with()
            self.assertIn("--dry-run", push.call_args.args)
            self.assertIn("HEAD:refs/heads/branch-3.29.x", push.call_args.args)
            self.assertEqual(network.call_count, 2)
            self.assertEqual(network.call_args.args[0].full_url,
                             "https://pypi.org/_/oidc/mint-token")

    def test_production_preflight_still_rejects_denied_git_push(self):
        with (
            patch.dict(os.environ, GITHUB_REPOSITORY=stages.UPSTREAM,
                       GITHUB_REF="refs/heads/master"),
            patch.object(stages, "signer"),
            patch.object(stages.signing, "signing_session"),
            patch.object(release, "git",
                         side_effect=release.Invalid("Push denied")),
            patch.object(stages, "urlopen") as network,
        ):
            with self.assertRaisesRegex(release.Invalid, "Push denied"):
                stages.preflight("99.0.1", False)
            network.assert_not_called()

    def test_upload_retry_rechecks_existing_hashes_without_staging(self):
        state = {
            "version": "99.0.1",
            "packages": {"first.whl": "first", "second.whl": "second"},
        }
        for digest, accepted in (("first", True), ("conflict", False)):
            with (
                self.subTest(digest=digest),
                patch.object(stages, "verify_checkpoint", return_value=state),
                patch.object(release, "blockers"),
                patch.object(release, "pypi", return_value=[{
                    "filename": "first.whl",
                    "digests": {"sha256": digest},
                }]),
                patch.object(stages, "check_publication_order") as order,
            ):
                if accepted:
                    checked, missing = stages.check_pypi(Path("/unused"))
                    self.assertEqual(checked, state)
                    self.assertEqual(missing, ["second.whl"])
                    order.assert_called_once_with(state)
                else:
                    with self.assertRaises(release.Invalid):
                        stages.check_pypi(Path("/unused"))
                    order.assert_not_called()


class StageTests(unittest.TestCase):
    def test_pr_validation_accepts_generated_metadata_on_merged_tree(self):
        with self.candidate() as (_, validated):
            queue = stages.read(validated / "queue.json")
            stages.git("checkout", "--detach", queue["candidate"])
            with patch.object(sys, "argv", ["stages.py", "validate-pr"]):
                stages.main()

    def test_pr_validation_rejects_handwritten_release_documents(self):
        with self.candidate() as (_, validated):
            queue = stages.read(validated / "queue.json")
            for name in ("CHANGELOG.rst", "docs/installation.rst"):
                with self.subTest(path=name):
                    stages.git("checkout", "--detach", queue["candidate"])
                    path = Path(name)
                    path.write_text(
                        path.read_text() + "\nHand-written note.\n"
                    )
                    stages.git("add", name)
                    # Preserve the merge parents, including the target tree.
                    stages.git("-c", "user.name=Test", "-c",
                               "user.email=test@example.invalid", "commit",
                               "--amend", "--no-edit")
                    self.assertEqual(stages.validate_metadata(Path.cwd()),
                                     queue["version"])
                    with (
                        patch.object(
                            sys, "argv", ["stages.py", "validate-pr"]
                        ),
                        self.assertRaisesRegex(release.Invalid,
                                               "document content"),
                    ):
                        stages.main()

    def test_metadata_guard_honors_python_source_encoding(self):
        with self.candidate() as (root, validated):
            queue = stages.read(validated / "queue.json")
            for name in ("cassandra/__init__.py", "docs/conf.py"):
                with self.subTest(path=name):
                    stages.git("checkout", "--detach", queue["head"])
                    path = Path(name)
                    source = (
                        b"# coding: raw_unicode_escape\n"
                        + path.read_bytes()
                        + b"\n# \\u000aENCODING_PROBE = True\n"
                    )
                    decoded = ast.parse(source)
                    self.assertTrue(any(
                        isinstance(node, ast.Assign)
                        and any(isinstance(target, ast.Name)
                                and target.id == "ENCODING_PROBE"
                                for target in node.targets)
                        for node in decoded.body
                    ))
                    path.write_bytes(source)
                    stages.git("add", name)
                    stages.git("-c", "user.name=Test", "-c",
                               "user.email=test@example.invalid", "commit",
                               "-m", "Encoded executable change")
                    with self.assertRaisesRegex(
                        release.Invalid, "executable"
                    ):
                        stages.check_release_diff(
                            queue["producer_sha"], "HEAD"
                        )

    def test_merged_tree_cannot_hide_new_baseline_code_in_metadata_string(self):
        with self.candidate() as (_, validated):
            queue = stages.read(validated / "queue.json")

            def commit(message):
                stages.git("add", ".")
                stages.git("-c", "user.name=Test", "-c",
                           "user.email=test@example.invalid", "commit",
                           "-m", message)
                return stages.git("rev-parse", "HEAD")

            stages.git("checkout", "--detach", queue["producer_sha"])
            conf = Path("docs/conf.py")
            # Isolate literal metadata from the computed Sphinx setting, so
            # only the new baseline code is hidden by the merged string.
            conf.write_text(conf.read_text().replace(
                "smv_latest_version = TAGS[-1] if TAGS else ''\n", ""
            ))
            # Keep independent edits far enough apart for a clean Git merge.
            conf.write_text(
                conf.read_text() + "# metadata padding\n" * 4
                + "# comment\n" * 20
            )
            common = commit("Comment block")
            original = conf.read_text()
            conf.write_text(original.replace("# comment\n", "CHECK = True\n", 1))
            baseline = commit("New executable configuration")
            stages.git("checkout", "--detach", common)
            conf.write_text(original.replace(
                "]\n", "    \"\"\"\n", 1
            ) + '\"\"\"]\n')
            head = commit("Hide configuration in literal metadata")
            # The old PR-only comparison accepts the literal metadata change.
            stages.check_release_diff(common, head)
            tree = stages.git("merge-tree", "--write-tree", baseline, head)
            with self.assertRaisesRegex(release.Invalid, "executable"):
                stages.check_release_diff(baseline, tree)

    def test_release_documents_allow_only_generated_metadata_changes(self):
        with self.candidate() as (_, validated):
            queue = stages.read(validated / "queue.json")
            stages.check_release_diff(queue["producer_sha"], queue["head"])
            for name in ("CHANGELOG.rst", "docs/installation.rst"):
                with self.subTest(path=name):
                    stages.git("checkout", "--detach", queue["head"])
                    path = Path(name)
                    path.write_text(path.read_text()
                                    + "\n.. raw:: html\n\n   <script>bad()</script>\n")
                    stages.git("add", name)
                    stages.git("-c", "user.name=Test", "-c",
                               "user.email=test@example.invalid", "commit",
                               "-m", "Unreviewed document change")
                    with self.assertRaisesRegex(release.Invalid,
                                                "document content"):
                        stages.check_release_diff(queue["producer_sha"], "HEAD")

    def test_release_metadata_files_cannot_smuggle_executable_changes(self):
        with self.candidate() as (root, validated):
            queue = stages.read(validated / "queue.json")
            for name, change in (
                ("cassandra/__init__.py", "\nprint('not release metadata')\n"),
                ("docs/conf.py", "\nimport subprocess\n"),
            ):
                with self.subTest(path=name):
                    stages.git("checkout", "--detach", queue["head"])
                    path = Path(name)
                    path.write_text(path.read_text() + change)
                    stages.git("add", name)
                    stages.git("-c", "user.name=Test", "-c",
                               "user.email=test@example.invalid", "commit",
                               "-m", "Executable release change")
                    with self.assertRaisesRegex(
                        release.Invalid, "executable"
                    ):
                        stages.check_release_diff(
                            queue["producer_sha"], "HEAD"
                        )

    def test_queue_rejects_nonmetadata_changes_and_symlinks(self):
        with self.candidate() as (root, validated):
            queue = stages.read(validated / "queue.json")
            stages.check_release_diff(queue["producer_sha"], queue["head"])
            for name in ("cassandra/cluster.py", "docs/conf.py"):
                with self.subTest(path=name):
                    stages.git("checkout", "--detach", queue["head"])
                    path = Path(name)
                    if path.exists():
                        path.unlink()
                    path.symlink_to("/etc/passwd")
                    stages.git("add", name)
                    stages.git("-c", "user.name=Test", "-c",
                               "user.email=test@example.invalid", "commit",
                               "-m", "Nonmetadata release change")
                    with self.assertRaisesRegex(
                        release.Invalid, "metadata"
                    ):
                        stages.check_release_diff(
                            queue["producer_sha"], "HEAD"
                        )

    @contextmanager
    def candidate(self):
        previous = Path.cwd()
        environment = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith(("GIT_", "RELEASE_"))
            and key not in ("MAVEN_GPG_PASSPHRASE", "PGP_PASSPHRASE")
        }
        environment.update(
            GIT_CONFIG_GLOBAL=os.devnull,
            GIT_CONFIG_NOSYSTEM="1",
        )
        with (
            patch.dict(os.environ, environment, clear=True),
            tempfile.TemporaryDirectory() as temporary,
        ):
            root = Path(temporary)
            source = root / "source"
            source.mkdir()
            os.chdir(source)
            try:
                def git(*args):
                    return stages.git("-c", "user.name=Test", "-c",
                                      "user.email=test@example.invalid", *args)
                git("init", "--quiet")
                test_release.metadata_fixture(source)
                git("add", ".")
                git("commit", "--quiet", "-m", "Baseline")
                base = git("rev-parse", "HEAD")
                release.prepare_metadata(source, "99.0.1", "2026-12-03")
                git("add", ".")
                git("commit", "--quiet", "-m", "Prepared release PR")
                head = git("rev-parse", "HEAD")
                tree = git("rev-parse", "HEAD^{tree}")
                candidate = subprocess.check_output(
                    [
                        "git",
                        "-c",
                        "user.name=Test",
                        "-c",
                        "user.email=test@example.invalid",
                        "commit-tree",
                        tree,
                        "-p",
                        base,
                        "-p",
                        head,
                    ],
                    input="Queue candidate\n",
                    text=True,
                ).strip()
                git("update-ref", release.CANDIDATE_REF, candidate)
                directory = root / "candidate"
                directory.mkdir()
                git(
                    "bundle",
                    "create",
                    str(directory / "source.bundle"),
                    release.CANDIDATE_REF,
                )
                stages.write(
                    directory / "candidate.json",
                    {
                        "repository": REHEARSAL,
                        "run_id": "123",
                        "version": "99.0.1",
                        "tag": "99.0.1-scylla",
                        "date": "2026-12-03",
                        "baseline": base,
                        "candidate": candidate,
                        "tree": tree,
                    },
                )
                stages.write(
                    directory / "queue.json",
                    {
                        "schema": stages.SCHEMA,
                        "repository": REHEARSAL,
                        "rehearsal": True,
                        "producer_run": "123",
                        "producer_sha": base,
                        "target_ref": "refs/heads/master",
                        "pr": 1,
                        "head": head,
                        "candidate": candidate,
                        "tree": tree,
                        "version": "99.0.1",
                        "tag": "99.0.1-scylla",
                        "docs_tooling": base,
                    },
                )
                builds = root / "builds"
                test_release.archives(
                    builds / "wheels-rehearsal-linux", "99.0.1"
                )
                (builds / "source-dist").mkdir()
                for path in (builds / "wheels-rehearsal-linux").glob(
                    "*.tar.gz"
                ):
                    path.rename(builds / "source-dist" / path.name)
                docs = root / "docs"
                (docs / "99.0.1-scylla").mkdir(parents=True)
                (docs / "99.0.1-scylla/index.html").write_text(
                    "Validated docs"
                )
                stages.write(
                    docs / "release-docs.json",
                    {
                        "source_tree": tree,
                        "tooling": base,
                        "version": "99.0.1",
                    },
                )
                with patch.dict(
                    os.environ,
                    {
                        "GITHUB_REPOSITORY": REHEARSAL,
                        "GITHUB_RUN_ID": "123",
                        "GITHUB_SHA": base,
                        "GITHUB_REF": "refs/heads/master",
                    },
                ):
                    validated = root / "validated"
                    stages.validate_artifacts(
                        directory, builds, docs, validated, True
                    )
                    yield root, validated
            finally:
                os.chdir(previous)

    @unittest.skipUnless(
        shutil.which("gpg") and shutil.which("git"), "GnuPG and Git required"
    )
    def test_candidate_isolates_inherited_signing_credentials(self):
        inherited = {
            "RELEASE_GPG_PRIVATE_KEY_FILE": "/nonexistent/inherited-key",
            "RELEASE_GPG_PASSPHRASE_FILE": "/nonexistent/inherited-passphrase",
            "RELEASE_GPG_PRIVATE_KEY": "inherited-key",
            "RELEASE_GPG_PASSPHRASE": "inherited-passphrase",
            "MAVEN_GPG_PASSPHRASE": "inherited-maven-passphrase",
            "PGP_PASSPHRASE": "inherited-pgp-passphrase",
        }
        with patch.dict(os.environ, inherited):
            with self.candidate() as (root, validated):
                for key in inherited:
                    self.assertNotIn(key, os.environ)
                signed = root / "signed"
                stages.sign_release(validated, signed, True)
                stages.verify_checkpoint(signed, True)
            for key, value in inherited.items():
                self.assertEqual(os.environ[key], value)

    @unittest.skipUnless(
        shutil.which("gpg") and shutil.which("git"), "GnuPG and Git required"
    )
    def test_complete_validation_signing_and_partial_publication_recovery(
        self,
    ):
        with self.candidate() as (root, validated):
            signed = root / "signed"
            stages.sign_release(validated, signed, True)
            state = stages.verify_checkpoint(signed, True)
            self.assertEqual(
                (signed / "SHA256SUMS").read_text(),
                "".join(
                    f"{digest}  {Path(name).name}\n"
                    for name, digest in sorted(state["payloads"].items())
                    if name != "SHA256SUMS"
                ),
            )
            self.assertEqual(
                state["payloads"]["SHA256SUMS"],
                stages.digest(signed / "SHA256SUMS"),
            )
            self.assertEqual(
                stages.git("rev-parse", state["commit"] + "^{tree}"),
                state["tree"],
            )
            self.assertEqual(
                stages.git(
                    "show", "-s", "--format=%P", state["commit"]
                ).split(),
                [state["producer_sha"], state["head"]],
            )
            self.assertEqual(
                stages.git("show", "-s", "--format=%B", state["commit"]),
                "Release scylla-driver 99.0.1\n\n"
                "Release date: 2026-12-03\n"
                "Tag: 99.0.1-scylla\n"
                "Release PR: https://github.com/"
                "maintainer/python-driver/pull/1\n"
                "Target branch: master\n\n"
                "Release notes\n=============\n\n"
                "Bug Fixes\n---------\n* Fixed an issue.\n\nRelease-Publisher: true",
            )
            before = stages.files(signed)
            store = root / "fake-pypi"
            with self.assertRaisesRegex(release.Invalid, "Injected transient"):
                stages.fake_pypi(signed, store, fail_after=1)
            self.assertEqual(len(stages.read(store / "pypi.json")), 1)
            stages.fake_pypi(signed, store)
            stages.fake_pypi(signed, store)
            self.assertEqual(
                stages.read(store / "pypi.json"), state["packages"]
            )
            stages.fake_docs(signed, root / "fake-docs")
            deployed = stages.read(root / "fake-docs/deployment.json")
            self.assertEqual(deployed["commit"], state["commit"])
            self.assertEqual(
                deployed["sha256"], stages.digest(signed / "docs.zip")
            )
            self.assertEqual(stages.files(signed), before)

    def test_modified_validation_payload_cannot_be_signed(self):
        with self.candidate() as (root, validated):
            (validated / "docs.zip").write_bytes(b"Changed after validation")
            with self.assertRaisesRegex(release.Invalid, "payload changed"):
                stages.sign_release(validated, root / "signed", True)

    def test_validation_rejects_documentation_outside_the_version(self):
        with self.candidate() as (root, validated):
            (root / "docs/index.html").write_text("Unrelated shared redirect")
            with self.assertRaisesRegex(
                release.Invalid, "outside the release"
            ):
                stages.validate_artifacts(
                    root / "candidate",
                    root / "builds",
                    root / "docs",
                    root / "invalid",
                    True,
                )

    def test_docs_builder_preserves_config_after_single_line_tag_list(self):
        for raw_target in (False, True):
            with self.subTest(raw_target=raw_target):
                self.check_docs_builder_catalog(raw_target)

    def check_docs_builder_catalog(self, raw_target):
        with self.candidate() as (root, validated):
            Path("docs/Makefile").write_text(
                "multiversion-raw:\n" if raw_target else "multiversion:\n"
            )
            conf = Path("docs/conf.py")
            conf.write_text(
                "TAGS = ['3.29.13-scylla']\n"
                "smv_latest_version = TAGS[-1] if TAGS else ''\n"
                "BRANCHES = ['master']\n"
                "smv_rename_latest_version = 'stable'\n"
                "extensions = [\n    'sphinx.ext.autodoc',\n]\n"
            )
            stages.git("add", "docs/conf.py", "docs/Makefile")
            stages.git(
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "-m",
                "Documentation tooling",
            )
            queue_file = root / "candidate/queue.json"
            queue = stages.read(queue_file)
            queue["docs_tooling"] = stages.git("rev-parse", "HEAD")
            stages.write(queue_file, queue)
            real_run = subprocess.run

            def run(args, **kwargs):
                if args[0] != "make":
                    return real_run(args, **kwargs)
                docs = Path(args[2])
                text = (docs / "conf.py").read_text()
                self.assertIn("TAGS = ['99.0.1-scylla']", text)
                config = {}
                exec(text, config)
                self.assertEqual(config["smv_latest_version"],
                                 "99.0.1-scylla")
                self.assertIn("BRANCHES = []", text)
                self.assertIn("smv_rename_latest_version = ''", text)
                self.assertIn(
                    "extensions = [\n    'sphinx.ext.autodoc',\n]\n", text
                )
                self.assertEqual(args[-1], "multiversion-raw" if raw_target
                                 else "multiversion")
                index = docs / "_build/dirhtml/99.0.1-scylla/index.html"
                index.parent.mkdir(parents=True, exist_ok=True)
                index.write_text("Built documentation")
                unrelated = docs / "_build/dirhtml/master/index.html"
                unrelated.parent.mkdir()
                unrelated.write_text("Unrelated documentation")
                return None

            with patch.object(stages.subprocess, "run", side_effect=run):
                stages.build_docs(
                    root / "candidate", root / "built-docs", True
                )
            self.assertTrue(
                (root / "built-docs/99.0.1-scylla/index.html").is_file()
            )
            self.assertEqual(
                set(stages.files(root / "built-docs")),
                {
                    "99.0.1-scylla/index.html",
                    "release-docs.json",
                },
            )

    def test_docs_builder_validates_candidate_outside_menu_window(self):
        with self.candidate() as (root, validated):
            Path("docs/conf.py").write_text(
                "TAGS = []\nsmv_latest_version = TAGS[-1] if TAGS else ''\n"
                "BRANCHES = ['master']\n"
                "smv_rename_latest_version = 'stable'\n"
                "smv_tag_whitelist = '^(' + '|'.join(TAGS) + ')$'\n"
                "html_theme_options = "
                "{'hide_version_dropdown': ['master']}\n"
            )
            stages.git("add", "docs/conf.py")
            stages.git("-c", "user.name=Test", "-c",
                       "user.email=test@example.invalid", "commit",
                       "-m", "Documentation tooling")
            for minor in range(1, 11):
                stages.git("tag", f"99.{minor}.0-scylla")
            queue_file = root / "candidate/queue.json"
            queue = stages.read(queue_file)
            queue.update(docs_tooling=stages.git("rev-parse", "HEAD"),
                         rehearsal=False)
            stages.write(queue_file, queue)
            info_file = root / "candidate/candidate.json"
            info = stages.read(info_file)
            info["repository"] = stages.UPSTREAM
            stages.write(info_file, info)
            real_run = subprocess.run

            def run(args, **kwargs):
                if args[0] != "make":
                    return real_run(args, **kwargs)
                docs = Path(args[2])
                config = {}
                exec((docs / "conf.py").read_text(), config)
                self.assertEqual(len(config["TAGS"]), 8)
                self.assertNotIn("99.0.1-scylla", config["TAGS"])
                self.assertEqual(config["smv_latest_version"], "99.10.0-scylla")
                self.assertIsNotNone(re.fullmatch(
                    config["smv_tag_whitelist"], "99.0.1-scylla"
                ))
                self.assertEqual(
                    config["html_theme_options"]["hide_version_dropdown"],
                    ["master", "99.0.1-scylla"],
                )
                index = docs / "_build/dirhtml/99.0.1-scylla/index.html"
                index.parent.mkdir(parents=True)
                index.write_text("Old maintenance documentation")

            with (
                patch.dict(os.environ, GITHUB_REPOSITORY=stages.UPSTREAM),
                patch.object(stages.subprocess, "run", side_effect=run),
            ):
                stages.build_docs(
                    root / "candidate", root / "built-docs", False
                )
            receipt = stages.read(root / "built-docs/release-docs.json")
            self.assertEqual(len(receipt["tags"]), 8)
            self.assertNotIn("99.0.1-scylla", receipt["tags"])
            self.assertTrue(
                (root / "built-docs/99.0.1-scylla/index.html").is_file()
            )

    def test_queue_uses_current_branch_not_stale_pr_base_snapshot(self):
        with self.candidate() as (root, validated):
            queue = stages.read(validated / "queue.json")
            remote = root / "remote.git"
            stages.git("init", "--bare", str(remote))
            stages.git("remote", "add", "origin", str(remote))
            stages.git(
                "push",
                "origin",
                queue["producer_sha"] + ":refs/heads/master",
                queue["head"] + ":refs/pull/1/head",
            )
            stages.git("checkout", "--detach", queue["producer_sha"])
            pr = {
                "state": "open",
                "base": {"ref": "master", "sha": "stale-api-snapshot"},
                "head": {
                    "sha": queue["head"],
                    "repo": {"full_name": REHEARSAL},
                },
            }
            checks = {
                "check_runs": [
                    {
                        "name": "Release PR validation",
                        "conclusion": "success",
                        "app": {"slug": "github-actions"},
                    }
                ]
            }
            with patch.object(stages, "api", side_effect=[pr, checks]):
                stages.prepare_candidate(root / "prepared", 1, True)
            prepared = stages.read(root / "prepared/queue.json")
            self.assertEqual(prepared["producer_sha"], queue["producer_sha"])
            self.assertEqual(prepared["head"], queue["head"])
            self.assertEqual(prepared["tree"], queue["tree"])

    @unittest.skipUnless(
        shutil.which("gpg") and shutil.which("git"), "GnuPG and Git required"
    )
    def test_merge_preserves_exact_signed_commit_and_retry_checkpoint(self):
        with self.candidate() as (root, validated):
            signed = root / "signed"
            stages.sign_release(validated, signed, True)
            state = stages.read(signed / "release.json")
            remote = root / "remote.git"
            stages.git("init", "--bare", str(remote))
            stages.git("remote", "add", "origin", str(remote))
            stages.git(
                "push", "origin", state["producer_sha"] + ":refs/heads/master"
            )
            before = stages.files(signed)

            def push(repo, *refs):
                self.assertEqual(repo, REHEARSAL)
                stages.git("push", "--atomic", "origin", *refs)

            pr = {
                "state": "open",
                "head": {"sha": state["head"],
                         "repo": {"full_name": REHEARSAL}},
                "base": {"ref": "master", "sha": "stale-pr-base"},
            }
            with (
                patch.object(stages, "authenticated_push", side_effect=push),
                patch.object(stages, "api", return_value=pr) as api,
            ):
                stages.merge_validated_release(signed, True)
                stages.merge_validated_release(signed, True)
                api.assert_called_once_with(
                    f"repos/{REHEARSAL}/pulls/{state['pr']}"
                )
                stages.create_publication_ref(signed, True)
                stages.create_publication_ref(signed, True)
                stages.publish_tag(signed, True)
                stages.publish_tag(signed, True)
            self.assertEqual(
                stages.git(
                    "ls-remote",
                    "origin",
                    "refs/tags/release-publish-99.0.1-123",
                ).split()[0],
                state["commit"],
            )
            self.assertEqual(
                stages.git("ls-remote", "origin", "refs/heads/master").split()[
                    0
                ],
                state["commit"],
            )
            self.assertEqual(
                stages.git(
                    "ls-remote", "origin", "refs/tags/" + state["tag"]
                ).split()[0],
                state["tag_object"],
            )
            artifact = {"id": 789, "name": "release-signed", "expired": False}
            restored = root / "restored"
            real_run = stages.run
            def download(*args, **kwargs):
                import shutil
                if args[0] == "gh":
                    shutil.copytree(signed, restored)
                    return ""
                return real_run(*args, **kwargs)

            with (
                patch.object(
                    stages, "api", return_value={"artifacts": [artifact]}
                ),
                patch.object(stages, "run", side_effect=download),
                patch.object(stages, "output") as outputs,
                patch.dict(os.environ, RELEASE_GPG_PRIVATE_KEY="unavailable"),
            ):
                stages.restore_signed(restored, True)
                outputs.assert_called_once_with(restored="true", artifact=789,
                                                commit=state["commit"])
            self.assertEqual(stages.files(restored), before)

    def test_publication_ref_survives_branch_advance_and_rejects_replacement(
        self,
    ):
        with self.candidate() as (root, validated):
            state = stages.read(validated / "queue.json")
            state["commit"] = state["candidate"]
            remote = root / "remote.git"
            stages.git("init", "--bare", str(remote))
            stages.git("remote", "add", "origin", str(remote))
            stages.git(
                "push", "origin", state["commit"] + ":refs/heads/master"
            )

            def push(repo, *refs):
                stages.git("push", "origin", *refs)

            ref = "refs/tags/release-publish-99.0.1-123"
            with (
                patch.object(stages, "verify_checkpoint", return_value=state),
                patch.object(
                    stages, "authenticated_push", side_effect=push
                ) as pushes,
            ):
                stages.create_publication_ref(validated, True)
                stages.git(
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.invalid",
                    "commit",
                    "--allow-empty",
                    "-m",
                    "Next change",
                )
                stages.git("push", "origin", "HEAD:refs/heads/master")
                self.assertNotEqual(
                    stages.git("rev-parse", "HEAD"), state["commit"]
                )
                stages.create_publication_ref(validated, True)
                self.assertEqual(
                    stages.git("ls-remote", "origin", ref).split()[0],
                    state["commit"],
                )
                stages.git("push", "--force", "origin", "HEAD:" + ref)
                pushes.reset_mock()
                with self.assertRaisesRegex(release.Invalid, "never replace"):
                    stages.create_publication_ref(validated, True)
                pushes.assert_not_called()

    @unittest.skipUnless(
        shutil.which("gpg") and shutil.which("git"), "GnuPG and Git required"
    )
    def test_checkpoint_tampering_cannot_reach_publisher(self):
        with self.candidate() as (root, validated):
            signed = root / "signed"
            stages.sign_release(validated, signed, True)
            (signed / "docs.zip").write_bytes(b"Wrong HTML")
            with self.assertRaisesRegex(release.Invalid, "payload changed"):
                stages.fake_docs(signed, root / "fake-docs")
            self.assertFalse((root / "fake-docs").exists())

    def test_rehearsal_cannot_be_used_upstream(self):
        with patch.dict(os.environ, GITHUB_REPOSITORY=stages.UPSTREAM):
            with self.assertRaisesRegex(
                release.Invalid, "mode does not match"
            ):
                stages.repository(True)
        with patch.dict(os.environ, GITHUB_REPOSITORY=REHEARSAL):
            with self.assertRaisesRegex(
                release.Invalid, "mode does not match"
            ):
                stages.repository(False)

    @unittest.skipUnless(
        shutil.which("gpg") and shutil.which("git"), "GnuPG and Git required"
    )
    def test_foreign_artifact_and_failed_producer_are_rejected(self):
        with self.candidate() as (root, validated):
            signed = root / "signed"
            stages.sign_release(validated, signed, True)
            state = stages.read(signed / "release.json")
            workflow = {
                "status": "completed",
                "conclusion": "success",
                "head_sha": state["producer_sha"],
                "event": "workflow_dispatch",
                "path": ".github/workflows/release-queue.yml",
            }
            artifact = {
                "name": "release-signed",
                "expired": False,
                "workflow_run": {"id": 456},
            }
            with (
                patch.dict(os.environ, GITHUB_SHA=state["commit"]),
                patch.object(stages, "api", side_effect=[workflow, artifact]),
            ):
                with self.assertRaisesRegex(release.Invalid, "Artifact ID"):
                    stages.verify_producer(
                        signed, True, "1", "123", state["commit"]
                    )
            workflow["conclusion"] = "failure"
            with (
                patch.dict(os.environ, GITHUB_SHA=state["commit"]),
                patch.object(stages, "api", return_value=workflow),
            ):
                with self.assertRaisesRegex(
                    release.Invalid, "did not complete"
                ):
                    stages.verify_producer(
                        signed, True, "1", "123", state["commit"]
                    )
            workflow["conclusion"] = "success"
            artifact["workflow_run"]["id"] = 123
            with (
                patch.dict(os.environ, GITHUB_SHA=state["commit"]),
                patch.object(stages, "api", side_effect=[workflow, artifact]),
            ):
                self.assertEqual(
                    stages.verify_producer(
                        signed, True, "1", "123", state["commit"]
                    ),
                    state,
                )

    @unittest.skipUnless(
        shutil.which("gpg") and shutil.which("git"), "GnuPG and Git required"
    )
    def test_fork_preflight_never_contacts_pypi_or_pushes(self):
        with self.candidate():
            with (patch.object(stages, "api", return_value={"enabled": True}),
                  patch.object(stages, "git", return_value=""),
                  patch.object(stages.release, "git") as push,
                  patch.object(stages, "urlopen") as network):
                stages.preflight("99.0.1", True)
                network.assert_not_called()
                self.assertIn("--dry-run", push.call_args.args)

    def test_production_requires_all_platform_artifacts(self):
        with self.candidate() as (root, validated):
            directory = root / "candidate"
            queue = stages.read(directory / "queue.json")
            queue["rehearsal"] = False
            stages.write(directory / "queue.json", queue)
            with patch.object(
                stages, "repository", return_value=stages.UPSTREAM
            ):
                with self.assertRaisesRegex(
                    release.Invalid, "platform artifacts"
                ):
                    stages.validate_artifacts(
                        directory,
                        root / "builds",
                        root / "docs",
                        root / "production",
                        False,
                    )


class MergeValidatedReleaseTests(unittest.TestCase):
    def setUp(self):
        environment = test_release.isolated_git_environment()
        environment.__enter__()
        self.addCleanup(environment.__exit__, None, None, None)
        self.diff_check = patch.object(stages, "check_release_diff")
        self.diff_check.start()
        self.addCleanup(self.diff_check.stop)

    def test_landing_and_retry_accept_descendants_but_reject_divergence(self):
        original = Path.cwd()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            os.chdir(root)
            try:
                stages.git("init", "--quiet")
                stages.git("init", "--bare", "--quiet", str(root / "remote"))
                stages.git("remote", "add", "origin", str(root / "remote"))

                def commit(message):
                    stages.git(
                        "-c", "user.name=Test",
                        "-c", "user.email=test@example.invalid",
                        "-c", "commit.gpgsign=false", "commit", "--quiet",
                        "--allow-empty", "-m", message,
                    )
                    return stages.git("rev-parse", "HEAD")
                baseline = commit("Baseline")
                signed = commit("Signed release")
                descendant = commit("Next change")
                state = {"producer_run": "123", "producer_sha": baseline,
                         "commit": signed, "target_ref": "refs/heads/master",
                         "pr": 1, "head": "head"}
                stages.git("push", "origin", baseline + ":refs/heads/master")

                def push(repo, *refs):
                    stages.git("push", "origin", *refs)
                    stages.git("push", "origin", descendant +
                               ":refs/heads/master")
                pr = {"state": "open", "head": {"sha": "head", "repo": {
                    "full_name": REHEARSAL}}, "base": {"ref": "master"}}
                with (
                    patch.dict(os.environ, GITHUB_REPOSITORY=REHEARSAL,
                               GITHUB_RUN_ID="123"),
                    patch.object(stages, "verify_checkpoint",
                                 return_value=state),
                    patch.object(stages, "authenticated_push",
                                 side_effect=push) as publish,
                    patch.object(stages, "api", return_value=pr) as api,
                    patch.object(stages, "output") as output,
                ):
                    stages.merge_validated_release(root, True)
                    stages.merge_validated_release(root, True)
                    self.assertEqual(publish.call_count, 1)
                    self.assertEqual(api.call_count, 1)
                    output.assert_called_with(commit=signed)
                    stages.git("checkout", "--detach", baseline)
                    unrelated = commit("Unrelated update")
                    stages.git("push", "--force", "origin",
                               unrelated + ":refs/heads/master")
                    with self.assertRaisesRegex(
                        release.Invalid, "Target branch differs"
                    ):
                        stages.merge_validated_release(root, True)
                    self.assertEqual(publish.call_count, 1)
            finally:
                os.chdir(original)

    def test_changed_or_closed_pr_cannot_merge(self):
        original = {
            "state": "open",
            "head": {"sha": "head", "repo": {"full_name": stages.UPSTREAM}},
            "base": {"ref": "master"},
        }
        changed = [
            {**original, "state": "closed"},
            {**original, "head": {**original["head"], "sha": "new-head"}},
            {**original, "head": {"sha": "head", "repo": {
                "full_name": "another/repository"}}},
            {**original, "base": {"ref": "branch-other"}},
        ]
        state = {
            "producer_run": "123", "producer_sha": "base",
            "commit": "signed", "target_ref": "refs/heads/master",
            "pr": 1, "head": "head",
        }
        with (
            patch.dict(os.environ, GITHUB_REPOSITORY=stages.UPSTREAM,
                       GITHUB_RUN_ID="123"),
            patch.object(stages, "verify_checkpoint", return_value=state),
            patch.object(stages, "git", return_value="base refs/heads/master"),
            patch.object(stages, "authenticated_push") as push,
            patch.object(stages.release, "blockers") as blockers,
        ):
            for pr in changed:
                with self.subTest(pr=pr), patch.object(
                    stages, "api", return_value=pr
                ):
                    with self.assertRaisesRegex(release.Invalid, "PR changed"):
                        stages.merge_validated_release(Path("signed"), False)
            push.assert_not_called()
            blockers.assert_not_called()
            with (
                patch.object(stages, "api", return_value=original),
                patch.object(stages.release, "blockers", side_effect=
                             release.Invalid("Open release blockers")),
            ):
                with self.assertRaisesRegex(release.Invalid, "blockers"):
                    stages.merge_validated_release(Path("signed"), False)
            push.assert_not_called()


class PublicationBlockerTests(unittest.TestCase):
    def test_delayed_production_publication_rechecks_blockers(self):
        with (
            tempfile.TemporaryDirectory() as temporary,
            patch.dict(os.environ, GITHUB_REPOSITORY=stages.UPSTREAM),
            patch.object(stages, "verify_checkpoint", return_value={}),
            patch.object(stages.release, "REPOSITORY", stages.UPSTREAM),
            patch.object(stages.release, "blockers", side_effect=
                         release.Invalid("Open release blockers")),
            patch.object(stages, "git") as git,
            patch.object(stages, "authenticated_push") as push,
            patch.object(stages.release, "missing_packages") as packages,
            patch.object(stages.release, "github_release") as github,
        ):
            root = Path(temporary)
            for publish in (
                lambda: stages.publish_tag(root, False),
                lambda: stages.stage_pypi_packages(root, root / "pending"),
                lambda: stages.publish_github_release(root, False),
            ):
                with self.subTest(publish=publish):
                    with self.assertRaisesRegex(release.Invalid, "blockers"):
                        publish()
            git.assert_not_called()
            push.assert_not_called()
            packages.assert_not_called()
            github.assert_not_called()
            self.assertFalse((root / "pending").exists())


class PublicationOrderingTests(unittest.TestCase):
    def test_ordering_precedes_first_tag_push_but_preserves_existing_tag(self):
        state = {
            "version": "3.29.14", "tag": "3.29.14-scylla",
            "tag_object": "signed-tag", "target_ref": "refs/heads/branch-3.29",
        }
        with (
            patch.dict(os.environ, GITHUB_REPOSITORY=stages.UPSTREAM),
            patch.object(stages, "verify_checkpoint", return_value=state),
            patch.object(stages.release, "blockers"),
            patch.object(stages, "git", side_effect=[
                "", "newer refs/tags/3.29.15-scylla",
            ]) as git,
            patch.object(stages, "authenticated_push") as push,
        ):
            with self.assertRaisesRegex(release.Invalid, "increase"):
                stages.publish_tag(Path("signed"), False)
            push.assert_not_called()
            git.reset_mock(side_effect=True)
            git.return_value = "signed-tag refs/tags/3.29.14-scylla"
            stages.publish_tag(Path("signed"), False)
            git.assert_called_once_with(
                "ls-remote", "origin", "refs/tags/3.29.14-scylla"
            )
            push.assert_called_once()

    def test_pending_upload_checks_current_tags_except_its_signed_tag(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "packages").mkdir()
            (root / "packages/package.whl").write_bytes(b"validated")
            state = {
                "packages": {"package.whl": "hash"},
                "version": "3.29.14", "tag": "3.29.14-scylla",
                "tag_object": "signed-tag",
                "target_ref": "refs/heads/branch-3.29",
            }
            own_tag = "signed-tag refs/tags/3.29.14-scylla\n"
            with (
                patch.object(stages, "verify_checkpoint", return_value=state),
                patch.object(stages.release, "blockers"),
                patch.object(stages.release, "pypi", return_value=None),
                patch.object(stages, "git") as git,
            ):
                pending = root / "pending"
                git.return_value = own_tag + "new-tag refs/tags/3.29.15-scylla"
                with self.assertRaisesRegex(release.Invalid, "increase"):
                    stages.stage_pypi_packages(root, pending)
                self.assertFalse(pending.exists())
                git.return_value = own_tag.replace("signed-tag", "wrong-tag")
                with self.assertRaisesRegex(release.Invalid, "tag conflicts"):
                    stages.stage_pypi_packages(root, pending)
                self.assertFalse(pending.exists())
                git.return_value = own_tag + "new-line refs/tags/3.30.0-scylla"
                stages.stage_pypi_packages(root, pending)
                self.assertEqual(
                    (pending / "package.whl").read_bytes(), b"validated"
                )

    def test_already_uploaded_packages_do_not_repeat_ordering_check(self):
        with (
            tempfile.TemporaryDirectory() as temporary,
            patch.object(stages, "verify_checkpoint", return_value={
                "packages": {"package.whl": "hash"}, "version": "3.29.14",
            }),
            patch.object(stages.release, "blockers"),
            patch.object(stages.release, "pypi", return_value=[{
                "filename": "package.whl", "digests": {"sha256": "hash"},
            }]),
            patch.object(stages, "git") as git,
        ):
            stages.stage_pypi_packages(
                Path(temporary), Path(temporary) / "pending"
            )
            git.assert_not_called()


class DocsArchiveTests(unittest.TestCase):
    def test_only_version_files_are_extracted(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive = root / "docs.zip"
            with zipfile.ZipFile(archive, "w") as payload:
                payload.writestr("99.0.1-scylla/index.html", "Retained docs")
                payload.writestr("release-docs.json", "{}")
            stages.extract_docs(archive, root / "html", "99.0.1-scylla")
            self.assertEqual(
                set(stages.files(root / "html")),
                {
                    "99.0.1-scylla/index.html",
                },
            )

    def test_unrelated_or_traversing_paths_are_rejected_before_extraction(
        self,
    ):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name in (
                "index.html",
                "stable/index.html",
                "99.0.2-scylla/index.html",
                "../index.html",
                "99.0.1-scylla/../index.html",
                "/index.html",
            ):
                with self.subTest(name=name):
                    archive = root / "docs.zip"
                    with zipfile.ZipFile(archive, "w") as payload:
                        payload.writestr("99.0.1-scylla/index.html", "Docs")
                        payload.writestr(name, "Unrelated file")
                    with self.assertRaisesRegex(release.Invalid, "exceeds"):
                        stages.extract_docs(
                            archive,
                            root / "html",
                            "99.0.1-scylla",
                        )
                    self.assertFalse((root / "html").exists())


if __name__ == "__main__":
    unittest.main()
