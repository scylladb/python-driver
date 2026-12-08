"""
Exercise native queue provenance, landing and immutable retry
boundaries.
"""

from contextlib import contextmanager
import os
from pathlib import Path
import unittest
from unittest.mock import patch

import native_queue
import release
import stages
import test_stages
import test_signing
import signing


@contextmanager
def candidate():
    with test_stages.StageTests().candidate() as (root, validated):
        old = stages.read(validated / "queue.json")
        queue = {
            **old,
            "native_queue": True,
            "repository": stages.UPSTREAM,
            "rehearsal": False,
            "base_sha": old["producer_sha"],
            "producer_sha": old["candidate"],
        }
        info = stages.read(validated / "candidate.json")
        info.update(repository=stages.UPSTREAM, baseline=queue["candidate"])
        stages.write(validated / "queue.json", queue)
        stages.write(validated / "candidate.json", info)
        validation = stages.read(validated / "validation.json")
        validation["build_artifacts"] = sorted(release.BUILD_ARTIFACTS)
        validation["payloads"] = stages.files(validated)
        validation["payloads"].pop("validation.json")
        stages.write(validated / "validation.json", validation)
        remote = root / "remote.git"
        stages.git("init", "--bare", str(remote))
        stages.git("remote", "add", "origin", str(remote))
        stages.git("push", "origin", queue["base_sha"] + ":refs/heads/master")
        stages.git("push", "origin", old["head"] + ":refs/pull/42/head")
        stages.git("fetch", "origin")
        stages.git("checkout", "--detach", queue["candidate"])
        workflow = {
            "id": 123,
            "head_sha": queue["producer_sha"],
            "event": "merge_group",
            "path": ".github/workflows/release-queue.yml",
            "status": "completed",
            "conclusion": "success",
            "repository": {"full_name": stages.UPSTREAM},
            "head_repository": {"full_name": stages.UPSTREAM},
        }
        event = root / "event.json"
        stages.write(
            event,
            {
                "action": "checks_requested",
                "merge_group": {
                    "head_sha": queue["candidate"],
                    "base_sha": queue["base_sha"],
                    "base_ref": queue["target_ref"],
                    "head_ref": "refs/heads/gh-readonly-queue/master/pr-42-"
                    + old["head"],
                },
                "workflow_run": workflow,
            },
        )

        def pr_api(endpoint):
            if endpoint.endswith("/pulls/42"):
                return {
                    "state": "open",
                    "base": {"ref": "master"},
                    "head": {
                        "sha": old["head"],
                        "repo": {"full_name": stages.UPSTREAM},
                    },
                }
            if "/check-runs?" in endpoint:
                return {
                    "total_count": 1,
                    "check_runs": [
                        {
                            "name": "Release PR validation",
                            "conclusion": "success",
                            "app": {"slug": "github-actions"},
                        }
                    ],
                }
            raise AssertionError(endpoint)

        with (
            patch.dict(
                os.environ,
                GITHUB_REPOSITORY=stages.UPSTREAM,
                GITHUB_SHA=queue["candidate"],
                GITHUB_RUN_ID="123",
                GITHUB_EVENT_NAME="merge_group",
                GITHUB_EVENT_PATH=str(event),
            ),
            patch.object(native_queue, "api", side_effect=pr_api),
        ):
            yield root, validated, queue, workflow


class NativeSourceTests(unittest.TestCase):
    def test_release_requires_preflight_on_its_exact_pr_head(self):
        with candidate() as (root, _, queue, _):
            group = stages.read(Path(os.environ["GITHUB_EVENT_PATH"]))[
                "merge_group"
            ]
            original = native_queue.api.side_effect
            for conclusion, app in (
                ("failure", "github-actions"),
                ("success", "other-app"),
            ):

                def api(endpoint):
                    value = original(endpoint)
                    if "check-runs?" in endpoint:
                        value["check_runs"][0].update(
                            conclusion=conclusion, app={"slug": app}
                        )
                    return value

                with (
                    self.subTest(conclusion=conclusion, app=app),
                    patch.object(native_queue, "api", side_effect=api),
                    self.assertRaisesRegex(release.Invalid, "exact PR head"),
                ):
                    native_queue.release_pr(group, stages.UPSTREAM)
            group["head_sha"] = queue["base_sha"]
            with self.assertRaisesRegex(release.Invalid, "single release PR"):
                native_queue.release_pr(group, stages.UPSTREAM)

    def test_preparation_exports_group_head_without_remote_mutation(
        self,
    ):
        with candidate() as (root, _, queue, _):
            destination = root / "native-candidate"
            native_queue.prepare(destination)
            info = stages.checkout_candidate(destination)
            self.assertEqual(info["candidate"], queue["candidate"])
            self.assertEqual(info["baseline"], queue["candidate"])
            self.assertEqual(
                stages.git("ls-remote", "origin", "refs/heads/master").split()[
                    0
                ],
                queue["base_sha"],
            )

    def test_normal_group_is_not_a_release(self):
        with candidate() as (root, _, queue, _):
            stages.git("checkout", "--detach", queue["base_sha"])
            event = stages.read(Path(os.environ["GITHUB_EVENT_PATH"]))
            event["merge_group"]["head_sha"] = queue["base_sha"]
            stages.write(Path(os.environ["GITHUB_EVENT_PATH"]), event)
            with (
                patch.dict(os.environ, GITHUB_SHA=queue["base_sha"]),
                patch.object(native_queue, "output") as output,
            ):
                native_queue.prepare(root / "normal")
            output.assert_called_once_with(release="false")
            self.assertFalse((root / "normal").exists())

    def test_manifest_cannot_select_another_producer_or_bundle(self):
        with candidate() as (_, validated, queue, workflow):
            native_queue.verify_source(validated, workflow)
            for key, value in (
                ("producer_sha", queue["base_sha"]),
                ("producer_run", "456"),
                ("target_ref", "refs/heads/evil"),
                ("tree", "0" * 40),
            ):
                with self.subTest(key=key):
                    changed = {**queue, key: value}
                    stages.write(validated / "queue.json", changed)
                    manifest = stages.read(validated / "validation.json")
                    manifest["payloads"]["queue.json"] = release.sha256(
                        validated / "queue.json"
                    )
                    stages.write(validated / "validation.json", manifest)
                    with self.assertRaises(release.Invalid):
                        native_queue.verify_source(validated, workflow)
                    stages.write(validated / "queue.json", queue)
            # A matching manifest cannot substitute another bundle
            # revision.
            stages.git("update-ref", release.CANDIDATE_REF, queue["base_sha"])
            (validated / "source.bundle").unlink()
            stages.git(
                "bundle",
                "create",
                str(validated / "source.bundle"),
                release.CANDIDATE_REF,
            )
            manifest = stages.read(validated / "validation.json")
            manifest["payloads"] = stages.files(validated)
            manifest["payloads"].pop("validation.json")
            stages.write(validated / "validation.json", manifest)
            with self.assertRaisesRegex(release.Invalid, "bundle differs"):
                native_queue.verify_source(validated, workflow)

    def test_only_successful_upstream_native_producer_is_accepted(self):
        with (
            candidate() as (_, _, _, workflow),
            patch.dict(os.environ, GITHUB_EVENT_NAME="workflow_run"),
        ):
            with patch.object(native_queue, "api", return_value=workflow):
                self.assertEqual(native_queue.producer()[1], workflow)
            for key, value in (
                ("event", "workflow_dispatch"),
                ("path", ".github/workflows/release.yml"),
                ("conclusion", "cancelled"),
                ("head_sha", "0" * 40),
                ("head_repository", {"full_name": "other/repo"}),
            ):
                with (
                    self.subTest(key=key),
                    patch.object(
                        native_queue,
                        "api",
                        return_value={**workflow, key: value},
                    ),
                    self.assertRaises(release.Invalid),
                ):
                    native_queue.producer()


class LandingTests(unittest.TestCase):
    def test_unmerged_candidate_fails_and_late_landing_can_retry(self):
        with (
            candidate() as (_, validated, queue, workflow),
            patch.object(
                native_queue,
                "producer",
                return_value=(stages.UPSTREAM, workflow),
            ),
            patch.object(native_queue, "output") as output,
        ):
            self.assertIsNone(native_queue.landed_commit(queue))
            with self.assertRaisesRegex(release.Invalid, "rerun this failed"):
                native_queue.wait_landed(validated, attempts=1)
            output.assert_not_called()
            self.assertFalse((validated / "landing.json").exists())
            stages.git(
                "push", "origin", queue["candidate"] + ":refs/heads/master"
            )
            native_queue.wait_landed(validated, attempts=1)
            output.assert_called_once_with(landed="true")

    def test_rebased_landing_accepts_same_tree_and_later_branch_progress(self):
        with candidate() as (_, validated, queue, workflow):
            # GitHub may land a different SHA from its synthetic group
            # commit.
            landed = stages.run(
                "git",
                "-c",
                "user.name=Test",
                "-c",
                "user.email=t@example.org",
                "commit-tree",
                queue["tree"],
                "-p",
                queue["base_sha"],
                "-m",
                "Rebase release",
            )
            stages.git("push", "origin", landed + ":refs/heads/master")
            self.assertNotEqual(landed, queue["candidate"])
            self.assertEqual(native_queue.landed_commit(queue), landed)
            stages.git("checkout", "--detach", landed)
            Path("later").write_text("ordinary subsequent change")
            stages.git("add", "later")
            stages.git(
                "-c",
                "user.name=Test",
                "-c",
                "user.email=t@example.org",
                "commit",
                "-m",
                "Later change",
            )
            stages.git("push", "origin", "HEAD:refs/heads/master")
            self.assertEqual(native_queue.landed_commit(queue), landed)
            with (
                patch.object(
                    native_queue,
                    "producer",
                    return_value=(stages.UPSTREAM, workflow),
                ),
                patch.object(native_queue, "output") as output,
            ):
                native_queue.wait_landed(validated, attempts=1)
            output.assert_called_once_with(landed="true")
            self.assertEqual(
                stages.read(validated / "landing.json")["merged_commit"],
                landed,
            )

    def test_landed_code_with_different_tree_is_rejected(self):
        with candidate() as (_, _, queue, _):
            Path("unvalidated").write_text("code")
            stages.git("add", "unvalidated")
            stages.git(
                "-c",
                "user.name=Test",
                "-c",
                "user.email=t@example.org",
                "commit",
                "-m",
                "Changed after queue validation",
            )
            different = stages.run(
                "git",
                "-c",
                "user.name=Test",
                "-c",
                "user.email=t@example.org",
                "commit-tree",
                stages.git("rev-parse", "HEAD^{tree}"),
                "-p",
                queue["base_sha"],
                "-m",
                "Different merged tree",
            )
            stages.git("push", "origin", different + ":refs/heads/master")
            self.assertIsNone(native_queue.landed_commit(queue))


class NativeRecoveryTests(unittest.TestCase):
    def test_retry_before_signing_can_start_but_lost_signatures_cannot(self):
        with (
            candidate() as (root, _, _, workflow),
            patch.object(
                native_queue,
                "producer",
                return_value=(stages.UPSTREAM, workflow),
            ),
            patch.dict(os.environ, GITHUB_RUN_ATTEMPT="2"),
            patch.object(native_queue, "output") as output,
        ):
            inventory = {"total_count": 0, "artifacts": []}
            for result in ("skipped", "success", "failure", None):
                jobs = {
                    "total_count": 1,
                    "jobs": [
                        {
                            "steps": [
                                {
                                    "name": "Check landed queue signing "
                                    "prerequisites",
                                    "status": "completed",
                                    "conclusion": "failure"
                                    if result == "skipped"
                                    else "success",
                                },
                                {
                                    "name": "Sign landed queue tree",
                                    "status": "completed",
                                    "conclusion": result,
                                },
                            ]
                        }
                    ],
                }
                with (
                    self.subTest(result=result),
                    patch.object(
                        native_queue, "api", side_effect=[inventory, jobs]
                    ),
                ):
                    if result == "skipped":
                        native_queue.restore(root / "restore")
                        output.assert_called_with(restored="false")
                    else:
                        with self.assertRaisesRegex(
                            release.Invalid, "Signing started"
                        ):
                            native_queue.restore(root / "restore")

    def test_expired_checkpoint_is_never_resigned(self):
        with (
            candidate() as (root, _, _, workflow),
            patch.object(
                native_queue,
                "producer",
                return_value=(stages.UPSTREAM, workflow),
            ),
            patch.object(
                native_queue,
                "api",
                return_value={
                    "total_count": 1,
                    "artifacts": [{"name": "release-signed", "expired": True}],
                },
            ),
            self.assertRaisesRegex(release.Invalid, "expired"),
        ):
            native_queue.restore(root / "restore")


class NativeSigningTests(test_signing.SigningFixture):
    def test_signed_child_and_retries_preserve_branch_and_payloads(
        self,
    ):
        with (
            candidate() as (root, validated, queue, workflow),
            patch.object(
                native_queue,
                "producer",
                return_value=(stages.UPSTREAM, workflow),
            ),
            patch.object(release, "blockers"),
            patch.dict(
                os.environ,
                GITHUB_RUN_ID="456",
                RUNNER_TEMP=str(root),
                RELEASE_GPG_PRIVATE_KEY_FILE=str(self.private),
                RELEASE_GPG_PASSPHRASE=self.password,
            ),
            patch.multiple(
                signing,
                PRIMARY=self.primary,
                SIGNING=self.subkey,
                PUBLIC_KEY=self.public,
            ),
        ):
            stages.git(
                "push", "origin", queue["candidate"] + ":refs/heads/master"
            )
            native_queue.wait_landed(validated, attempts=1)
            signed = root / "signed"
            inputs = root / "signing-input"
            with patch.object(
                release, "blockers", side_effect=release.Invalid("blocker")
            ):
                with self.assertRaisesRegex(release.Invalid, "blocker"):
                    native_queue.prepare_signing(validated, inputs)
            self.assertFalse(inputs.exists())
            self.assertFalse(signed.exists())
            native_queue.prepare_signing(validated, inputs)
            # Retrying a closed blocker reaches signing with no API checks
            # inside the credential-bearing step.
            with patch.object(
                native_queue,
                "producer",
                side_effect=AssertionError("network in signer"),
            ):
                native_queue.sign(inputs, signed)
            state = stages.verify_checkpoint(signed, False)
            self.assertEqual(
                stages.git("show", "-s", "--format=%P", state["commit"]),
                queue["candidate"],
            )
            self.assertEqual(state["tree"], queue["tree"])
            self.assertEqual(
                stages.git("ls-remote", "origin", "refs/heads/master").split()[
                    0
                ],
                queue["candidate"],
            )
            inventory = stages.files(signed)
            real_run = stages.run

            def download_or_git(*args):
                if args[0] != "gh":
                    return real_run(*args)

            with (
                patch.object(
                    native_queue,
                    "api",
                    return_value={
                        "total_count": 1,
                        "artifacts": [
                            {
                                "name": "release-signed",
                                "expired": False,
                                "id": 789,
                            }
                        ],
                    },
                ),
                patch.object(
                    stages, "run", side_effect=download_or_git
                ) as download,
                patch.object(native_queue, "output") as output,
            ):
                native_queue.restore(signed)
            self.assertEqual(
                sum(call.args[0] == "gh" for call in download.call_args_list),
                1,
            )
            output.assert_called_once_with(restored="true", artifact=789)
            self.assertEqual(stages.files(signed), inventory)
            (signed / "docs.zip").write_bytes(b"tampered")
            with self.assertRaisesRegex(release.Invalid, "payload changed"):
                stages.verify_checkpoint(signed, False)


if __name__ == "__main__":
    unittest.main()
