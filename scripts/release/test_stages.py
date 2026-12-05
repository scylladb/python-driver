"""Exercise staged handoff, real signing and resumable fake publishers."""

from contextlib import contextmanager
from pathlib import Path
import os
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import release
import stages
import test_release


class ReleaseMessageTests(unittest.TestCase):
    def test_plain_text_notes_are_included_in_merge_message(self):
        text = ("Unreleased\n==========\n\n99.0.1\n======\n2026-12-03\n\n"
                "Fix connection recovery (#123).\n\n3.29.13\n=======\n2026-11-02\nOld notes.")
        with patch.object(stages, "git", return_value=text):
            message = stages.release_message({
                "candidate": "candidate", "version": "99.0.1", "tag": "99.0.1-scylla",
                "target_ref": "refs/heads/master", "repository": stages.REHEARSAL, "pr": 1,
            })
        self.assertIn("Fix connection recovery (#123).", message)
        self.assertNotIn("Old notes", message)

    def test_notes_stop_before_older_three_or_four_part_releases(self):
        notes = "Bug Fixes\n---------\n* Fix the current release.\n  Keep its details (#123)."
        for previous in ("3.29.13", "3.24.7.1"):
            with self.subTest(previous=previous):
                text = ("Unreleased\n==========\n\n99.0.1\n======\n2026-12-03\n\n"
                        + notes + "\n\n" + previous + "\n=======\n2026-11-02\n"
                        "\n* Old release change.\n")
                self.assertEqual(stages.changelog_notes(text, "99.0.1"),
                                 ("2026-12-03", notes))

    def test_older_notes_cannot_fill_an_empty_current_release(self):
        text = ("Unreleased\n==========\n\n99.0.1\n======\n2026-12-03\n\n"
                "3.24.7.1\n========\n2026-11-02\n\n* Old release change.\n")
        with self.assertRaisesRegex(release.Invalid, "notes are empty"):
            stages.changelog_notes(text, "99.0.1")

    def test_notes_must_match_the_selected_version(self):
        text = "Unreleased\n==========\n\n99.0.1\n======\n2026-12-03\n\n* Fix.\n"
        with self.assertRaisesRegex(release.Invalid, "prepared version"):
            stages.changelog_notes(text, "99.0.2")


class PreflightRequestTests(unittest.TestCase):
    def test_approval_wait_and_caller_retry_reuse_recorded_run(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            event = root / "event.json"
            stages.write(event, {"pull_request": {
                "head": {"repo": {"full_name": stages.REHEARSAL}},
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
                        "id": 456, "display_title": "Release preflight " + request,
                        "head_sha": "base", "status": "waiting", "conclusion": None,
                        "path": ".github/workflows/release-publish.yml",
                        "event": "workflow_dispatch", "html_url": "https://github.com/run/456",
                    }
                elif "/runs?" in path:
                    return {"workflow_runs": [workflow] if workflow else []}
                else:
                    self.assertTrue(path.endswith("/runs/456"))
                    return workflow

            with (patch.dict(os.environ, GITHUB_REPOSITORY=stages.REHEARSAL,
                             GITHUB_RUN_ID="123", GITHUB_SHA="source",
                             GITHUB_EVENT_PATH=str(event)),
                  patch.object(stages, "git", return_value="base refs/heads/branch-test"),
                  patch.object(stages, "api", side_effect=api),
                  patch.object(stages.time, "sleep") as sleep):
                checkpoint = root / "preflight/request.json"
                stages.request_preflight("99.0.2", True, checkpoint)
                original = checkpoint.read_bytes()
                # More than the old ten-minute limit still waits for approval.
                with self.assertRaisesRegex(release.Invalid, "rerun only this failed wait job"):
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
                with self.assertRaisesRegex(release.Invalid, "rerun its failed jobs"):
                    stages.wait_preflight(checkpoint, True, attempts=1)
                workflow["head_sha"] = "another-base"
                with self.assertRaisesRegex(release.Invalid, "identity differs"):
                    stages.wait_preflight(checkpoint, True, attempts=1)
                with patch.dict(os.environ, GITHUB_RUN_ID="other-caller"):
                    with self.assertRaisesRegex(release.Invalid, "another validation run"):
                        stages.wait_preflight(checkpoint, True, attempts=1)


class StageTests(unittest.TestCase):
    @contextmanager
    def candidate(self):
        previous = Path.cwd()
        with tempfile.TemporaryDirectory() as temporary:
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
                    ["git", "-c", "user.name=Test", "-c",
                     "user.email=test@example.invalid", "commit-tree", tree,
                     "-p", base, "-p", head], input="Queue candidate\n", text=True,
                ).strip()
                git("update-ref", release.CANDIDATE_REF, candidate)
                directory = root / "candidate"
                directory.mkdir()
                git("bundle", "create", str(directory / "source.bundle"), release.CANDIDATE_REF)
                stages.write(directory / "candidate.json", {
                    "repository": stages.REHEARSAL, "run_id": "123",
                    "version": "99.0.1", "tag": "99.0.1-scylla",
                    "date": "2026-12-03", "baseline": base,
                    "candidate": candidate, "tree": tree,
                })
                stages.write(directory / "queue.json", {
                    "schema": stages.SCHEMA, "repository": stages.REHEARSAL,
                    "rehearsal": True, "producer_run": "123", "producer_sha": base,
                    "target_ref": "refs/heads/master", "pr": 1, "head": head,
                    "candidate": candidate, "tree": tree, "version": "99.0.1",
                    "tag": "99.0.1-scylla", "docs_tooling": base,
                })
                builds = root / "builds"
                test_release.archives(builds / "wheels-rehearsal-linux", "99.0.1")
                (builds / "source-dist").mkdir()
                for path in (builds / "wheels-rehearsal-linux").glob("*.tar.gz"):
                    path.rename(builds / "source-dist" / path.name)
                docs = root / "docs"
                (docs / "stable").mkdir(parents=True)
                (docs / "stable/index.html").write_text("Validated docs")
                stages.write(docs / "release-docs.json", {
                    "source_tree": tree, "tooling": base, "version": "99.0.1",
                })
                with patch.dict(os.environ, {
                    "GITHUB_REPOSITORY": stages.REHEARSAL, "GITHUB_RUN_ID": "123",
                    "GITHUB_SHA": base, "GITHUB_REF": "refs/heads/master",
                }):
                    validated = root / "validated"
                    stages.validate(directory, builds, docs, validated, True)
                    yield root, validated
            finally:
                os.chdir(previous)

    def test_complete_validation_signing_and_partial_publication_recovery(self):
        with self.candidate() as (root, validated):
            signed = root / "signed"
            stages.seal(validated, signed, True)
            state = stages.verify_checkpoint(signed, True)
            self.assertEqual(stages.git("rev-parse", state["commit"] + "^{tree}"), state["tree"])
            self.assertEqual(stages.git("show", "-s", "--format=%P", state["commit"]).split(),
                             [state["producer_sha"], state["head"]])
            self.assertEqual(stages.git("show", "-s", "--format=%B", state["commit"]),
                             "Release scylla-driver 99.0.1\n\n"
                             "Release date: 2026-12-03\n"
                             "Tag: 99.0.1-scylla\n"
                             "Release PR: https://github.com/dkropachev/python-driver/pull/1\n"
                             "Target branch: master\n\n"
                             "Release notes\n=============\n\n"
                             "Bug Fixes\n---------\n* Fixed an issue.")
            before = stages.files(signed)
            store = root / "fake-pypi"
            with self.assertRaisesRegex(release.Invalid, "Injected transient"):
                stages.fake_pypi(signed, store, fail_after=1)
            self.assertEqual(len(stages.read(store / "pypi.json")), 1)
            stages.fake_pypi(signed, store)
            stages.fake_pypi(signed, store)
            self.assertEqual(stages.read(store / "pypi.json"), state["packages"])
            stages.fake_docs(signed, root / "fake-docs")
            deployed = stages.read(root / "fake-docs/deployment.json")
            self.assertEqual(deployed["commit"], state["commit"])
            self.assertEqual(deployed["sha256"], stages.digest(signed / "docs.zip"))
            self.assertEqual(stages.files(signed), before)

    def test_modified_validation_payload_cannot_be_signed(self):
        with self.candidate() as (root, validated):
            (validated / "docs.zip").write_bytes(b"Changed after validation")
            with self.assertRaisesRegex(release.Invalid, "payload changed"):
                stages.seal(validated, root / "signed", True)

    def test_docs_builder_preserves_config_after_single_line_tag_list(self):
        with self.candidate() as (root, validated):
            conf = Path("docs/conf.py")
            conf.write_text("TAGS = ['3.29.13-scylla']\n"
                            "LATEST_VERSION = '3.29.13-scylla'\n"
                            "BRANCHES = ['master']\n"
                            "extensions = [\n    'sphinx.ext.autodoc',\n]\n")
            stages.git("add", "docs/conf.py")
            stages.git("-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                       "commit", "-m", "Documentation tooling")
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
                self.assertIn("LATEST_VERSION = '99.0.1-scylla'", text)
                self.assertIn("BRANCHES = []", text)
                self.assertIn("extensions = [\n    'sphinx.ext.autodoc',\n]\n", text)
                index = docs / "_build/dirhtml/stable/index.html"
                index.parent.mkdir(parents=True, exist_ok=True)
                index.write_text("Built documentation")

            with patch.object(stages.subprocess, "run", side_effect=run):
                stages.build_docs(root / "candidate", root / "built-docs", True)
            self.assertTrue((root / "built-docs/stable/index.html").is_file())

    def test_queue_uses_current_branch_not_stale_pr_base_snapshot(self):
        with self.candidate() as (root, validated):
            queue = stages.read(validated / "queue.json")
            remote = root / "remote.git"
            stages.git("init", "--bare", str(remote))
            stages.git("remote", "add", "origin", str(remote))
            stages.git("push", "origin", queue["producer_sha"] + ":refs/heads/master",
                       queue["head"] + ":refs/pull/1/head")
            stages.git("checkout", "--detach", queue["producer_sha"])
            pr = {"state": "open", "base": {"ref": "master", "sha": "stale-api-snapshot"},
                  "head": {"sha": queue["head"], "repo": {"full_name": stages.REHEARSAL}}}
            checks = {"check_runs": [{"name": "Release PR validation", "conclusion": "success",
                                      "app": {"slug": "github-actions"}}]}
            with patch.object(stages, "api", side_effect=[pr, checks]):
                stages.plan(root / "planned", 1, True)
            planned = stages.read(root / "planned/queue.json")
            self.assertEqual(planned["producer_sha"], queue["producer_sha"])
            self.assertEqual(planned["head"], queue["head"])
            self.assertEqual(planned["tree"], queue["tree"])

    def test_merge_preserves_exact_signed_commit_and_retry_checkpoint(self):
        with self.candidate() as (root, validated):
            signed = root / "signed"
            stages.seal(validated, signed, True)
            state = stages.read(signed / "release.json")
            remote = root / "remote.git"
            stages.git("init", "--bare", str(remote))
            stages.git("remote", "add", "origin", str(remote))
            stages.git("push", "origin", state["producer_sha"] + ":refs/heads/master")
            before = stages.files(signed)

            def push(repo, *refs):
                self.assertEqual(repo, stages.REHEARSAL)
                stages.git("push", "--atomic", "origin", *refs)

            with patch.object(stages, "authenticated_push", side_effect=push):
                stages.land(signed, True)
                stages.land(signed, True)
                stages.publication_ref(signed, True)
                stages.publication_ref(signed, True)
                stages.publish_tag(signed, True)
                stages.publish_tag(signed, True)
            self.assertEqual(stages.git("ls-remote", "origin",
                                        "refs/tags/release-publish-99.0.1-123").split()[0],
                             state["commit"])
            self.assertEqual(stages.git("ls-remote", "origin", "refs/heads/master").split()[0],
                             state["commit"])
            self.assertEqual(stages.git("ls-remote", "origin", "refs/tags/" + state["tag"]).split()[0],
                             state["tag_object"])
            artifact = {"id": 789, "name": "release-signed", "expired": False}
            restored = root / "restored"
            real_run = stages.run
            def download(*args, **kwargs):
                import shutil
                if args[0] == "gh":
                    shutil.copytree(signed, restored)
                    return ""
                return real_run(*args, **kwargs)
            with (patch.object(stages, "api", return_value={"artifacts": [artifact]}),
                  patch.object(stages, "run", side_effect=download),
                  patch.object(stages, "output") as outputs,
                  patch.dict(os.environ, RELEASE_GPG_PRIVATE_KEY="unavailable")):
                stages.restore_signed(restored, True)
                outputs.assert_called_once_with(restored="true", artifact=789,
                                                commit=state["commit"])
            self.assertEqual(stages.files(restored), before)

    def test_publication_ref_survives_branch_advance_and_rejects_replacement(self):
        with self.candidate() as (root, validated):
            state = stages.read(validated / "queue.json")
            state["commit"] = state["candidate"]
            remote = root / "remote.git"
            stages.git("init", "--bare", str(remote))
            stages.git("remote", "add", "origin", str(remote))
            stages.git("push", "origin", state["commit"] + ":refs/heads/master")

            def push(repo, *refs):
                stages.git("push", "origin", *refs)

            ref = "refs/tags/release-publish-99.0.1-123"
            with (patch.object(stages, "verify_checkpoint", return_value=state),
                  patch.object(stages, "authenticated_push", side_effect=push) as pushes):
                stages.publication_ref(validated, True)
                stages.git("-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                           "commit", "--allow-empty", "-m", "Next change")
                stages.git("push", "origin", "HEAD:refs/heads/master")
                self.assertNotEqual(stages.git("rev-parse", "HEAD"), state["commit"])
                stages.publication_ref(validated, True)
                self.assertEqual(stages.git("ls-remote", "origin", ref).split()[0],
                                 state["commit"])
                stages.git("push", "--force", "origin", "HEAD:" + ref)
                pushes.reset_mock()
                with self.assertRaisesRegex(release.Invalid, "never replace"):
                    stages.publication_ref(validated, True)
                pushes.assert_not_called()

    def test_checkpoint_tampering_cannot_reach_publisher(self):
        with self.candidate() as (root, validated):
            signed = root / "signed"
            stages.seal(validated, signed, True)
            (signed / "docs.zip").write_bytes(b"Wrong HTML")
            with self.assertRaisesRegex(release.Invalid, "payload changed"):
                stages.fake_docs(signed, root / "fake-docs")
            self.assertFalse((root / "fake-docs").exists())

    def test_rehearsal_cannot_be_used_upstream(self):
        with patch.dict(os.environ, GITHUB_REPOSITORY=stages.UPSTREAM):
            with self.assertRaisesRegex(release.Invalid, "mode does not match"):
                stages.repository(True)
        with patch.dict(os.environ, GITHUB_REPOSITORY=stages.REHEARSAL):
            with self.assertRaisesRegex(release.Invalid, "mode does not match"):
                stages.repository(False)

    def test_foreign_artifact_and_failed_producer_are_rejected(self):
        with self.candidate() as (root, validated):
            signed = root / "signed"
            stages.seal(validated, signed, True)
            state = stages.read(signed / "release.json")
            workflow = {
                "status": "completed", "conclusion": "success",
                "head_sha": state["producer_sha"], "event": "workflow_dispatch",
                "path": ".github/workflows/release-queue.yml",
            }
            artifact = {"name": "release-signed", "expired": False,
                        "workflow_run": {"id": 456}}
            with (patch.dict(os.environ, GITHUB_SHA=state["commit"]),
                  patch.object(stages, "api", side_effect=[workflow, artifact])):
                with self.assertRaisesRegex(release.Invalid, "Artifact ID"):
                    stages.producer(signed, True, "1", "123", state["commit"])
            workflow["conclusion"] = "failure"
            with (patch.dict(os.environ, GITHUB_SHA=state["commit"]),
                  patch.object(stages, "api", return_value=workflow)):
                with self.assertRaisesRegex(release.Invalid, "did not complete"):
                    stages.producer(signed, True, "1", "123", state["commit"])
            workflow["conclusion"] = "success"
            artifact["workflow_run"]["id"] = 123
            with (patch.dict(os.environ, GITHUB_SHA=state["commit"]),
                  patch.object(stages, "api", side_effect=[workflow, artifact])):
                self.assertEqual(
                    stages.producer(signed, True, "1", "123", state["commit"]), state)

    def test_fork_preflight_never_contacts_pypi_or_pushes(self):
        with self.candidate():
            with (patch.object(stages, "api", return_value={"enabled": True}),
                  patch.object(stages, "git", return_value=""),
                  patch.object(stages.release, "git") as push,
                  patch.object(stages, "urlopen") as network):
                stages.preflight("99.0.1", True)
                network.assert_not_called()
                self.assertIn("--dry-run", push.call_args.args)

    def test_preflight_rejects_missing_immutability_before_credentials(self):
        with patch.dict(os.environ, GITHUB_REPOSITORY=stages.UPSTREAM):
            with (patch.object(stages, "api", return_value={"enabled": False}),
                  patch.object(stages, "signer") as credentials):
                with self.assertRaisesRegex(release.Invalid, "immutable"):
                    stages.preflight("99.0.1", False)
                credentials.assert_not_called()

    def test_production_requires_all_platform_artifacts(self):
        with self.candidate() as (root, validated):
            directory = root / "candidate"
            queue = stages.read(directory / "queue.json")
            queue["rehearsal"] = False
            stages.write(directory / "queue.json", queue)
            with patch.object(stages, "repository", return_value=stages.UPSTREAM):
                with self.assertRaisesRegex(release.Invalid, "platform artifacts"):
                    stages.validate(directory, root / "builds", root / "docs",
                                    root / "production", False)


if __name__ == "__main__":
    unittest.main()
