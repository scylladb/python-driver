"Exercise partial publication recovery without writing to external services."

from contextlib import contextmanager
from pathlib import Path
import os
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import release
import test_release


class PublicationTests(unittest.TestCase):
    def setUp(self):
        environment = test_release.isolated_git_environment()
        environment.__enter__()
        self.addCleanup(environment.__exit__, None, None, None)
        launch = patch.object(
            release, "launch_ref", return_value="refs/heads/master"
        )
        launch.start()
        self.addCleanup(launch.stop)

    @contextmanager
    def github(
        self, published=False, immutable=True, partial=False,
        latest="3.29.13-scylla", tag_lookup=True,
    ):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            for name in (
                "package.whl",
                "package.whl.asc",
                "SHA256SUMS",
                "SHA256SUMS.asc",
                "publisher.asc",
            ):
                (directory / name).write_text(name)
            state = {
                "tag": "3.29.14-scylla",
                "commit": "commit",
                "tag_object": "signed-tag",
                "version": "3.29.14",
            }
            existing = {
                "id": 1,
                "tag_name": state["tag"],
                "draft": not published,
                "immutable": immutable,
            }
            assets = [
                {"name": p.name, "digest": "sha256:" + release.sha256(p)}
                for p in directory.iterdir()
            ]
            uploaded = assets[:1] if partial else assets.copy()
            events = []

            def api(endpoint, **kwargs):
                events.append(("api", endpoint))
                if endpoint == "releases/tags/" + state["tag"]:
                    return existing.copy() if tag_lookup else None
                if endpoint == "releases/1":
                    return existing.copy()
                if endpoint == "releases/latest":
                    return {"tag_name": latest} if latest else None
                raise AssertionError(endpoint)

            def pages(endpoint):
                if endpoint == "releases":
                    events.append(("list", endpoint))
                    return iter([existing.copy()])
                self.assertEqual(endpoint, "releases/1/assets")
                return iter(uploaded)

            def gh(*args, **kwargs):
                if "DELETE" in args:
                    self.assertEqual(args, (
                        "repos/" + release.REPOSITORY + "/releases/assets/123",
                        "--method", "DELETE",
                    ))
                    events.append(("delete", 123))
                    uploaded[:] = [a for a in uploaded if a.get("id") != 123]
                    return None
                events.append(("gh", kwargs["payload"]))
                self.assertEqual(kwargs["payload"]["draft"], False)
                existing["draft"] = False

            def command(*args, **kwargs):
                events.append(("upload", args))
                name = Path(args[4]).name
                uploaded.append(
                    {
                        "name": name,
                        "digest": "sha256:" + release.sha256(directory / name),
                    }
                )

            with (
                patch.object(release, "remote_ref", return_value="signed-tag"),
                patch.object(release, "api", side_effect=api),
                patch.object(release, "gh", side_effect=gh),
                patch.object(
                    release,
                    "pages",
                    side_effect=pages,
                ),
                patch.object(release, "command", side_effect=command),
            ):
                yield directory, state, existing, uploaded, events

    def test_partial_draft_upload_only_missing_assets_then_publish(self):
        with self.github(partial=True) as (
            directory,
            state,
            existing,
            uploaded,
            events,
        ):
            original = uploaded[0].copy()
            release.github_release(directory, state)
            self.assertEqual(uploaded[0], original)
            self.assertEqual(
                len([event for event in events if event[0] == "upload"]), 4
            )
            self.assertFalse(existing["draft"])
            self.assertEqual(
                [event[0] for event in events][-2:], ["gh", "api"]
            )

    def test_draft_list_fallback_recovers_interrupted_asset_upload(self):
        with self.github(partial=True, tag_lookup=False) as fixture:
            directory, state, existing, uploaded, events = fixture
            original = uploaded[0].copy()
            uploaded.append({"id": 123, "name": "package.whl.asc",
                             "state": "starter", "size": 0, "digest": None})
            release.github_release(directory, state)
            self.assertEqual(uploaded[0], original)
            self.assertIn(("list", "releases"), events)
            self.assertEqual(events.count(("delete", 123)), 1)
            self.assertEqual(sum(kind == "upload" for kind, _ in events), 4)
            self.assertFalse(existing["draft"])

    def test_only_empty_starters_in_valid_drafts_can_be_removed(self):
        for changes, published, conflict in (
            ({"state": "uploaded"}, False, False),
            ({"size": 1}, False, False),
            ({"digest": "sha256:changed"}, False, False),
            ({"id": None}, False, False),
            ({"name": "unexpected"}, False, False),
            ({}, True, False),
            ({}, False, True),
        ):
            with self.subTest(changes=changes, published=published,
                              conflict=conflict), self.github(
                                  published=published, partial=True
                              ) as fixture:
                directory, state, existing, uploaded, events = fixture
                uploaded.append({"id": 123, "name": "package.whl.asc",
                                 "state": "starter", "size": 0,
                                 "digest": None, **changes})
                if conflict:
                    uploaded.append({"name": "SHA256SUMS",
                                     "digest": "sha256:changed"})
                with self.assertRaises(release.Invalid):
                    release.github_release(directory, state)
                self.assertTrue(all(kind == "api" for kind, _ in events))

    def test_published_immutable_release_is_verification_only(self):
        with self.github(published=True) as (
            directory,
            state,
            existing,
            uploaded,
            events,
        ):
            release.github_release(directory, state)
            self.assertTrue(all(event[0] == "api" for event in events))

    def test_latest_designation_follows_version_order_at_publication(self):
        for latest, expected in (
            (None, "true"),
            ("3.29.13-scylla", "true"),
            ("3.29.15-scylla", "false"),
            ("3.30.0-scylla", "false"),
            ("custom-release", "false"),
        ):
            with (
                self.subTest(latest=latest),
                self.github(latest=latest) as fixture,
            ):
                directory, state, existing, uploaded, events = fixture
                release.github_release(directory, state)
                payload = next(value for kind, value in events if kind == "gh")
                self.assertEqual(payload["make_latest"], expected)

    def test_missing_published_asset_or_mutable_release_rejected(self):
        for partial, immutable in ((True, True), (False, False)):
            with self.github(
                published=True, partial=partial, immutable=immutable
            ) as (
                directory,
                state,
                existing,
                uploaded,
                events,
            ):
                with self.assertRaises(release.Invalid):
                    release.github_release(directory, state)
                self.assertTrue(all(event[0] == "api" for event in events))

    def test_changed_existing_signature_rejected_without_replacement(self):
        with self.github() as (directory, state, existing, uploaded, events):
            signature = next(
                a for a in uploaded if a["name"] == "package.whl.asc"
            )
            uploaded[:] = [signature]
            signature["digest"] = "sha256:changed"
            with self.assertRaisesRegex(release.Invalid, "hash differs"):
                release.github_release(directory, state)
            self.assertTrue(all(event[0] == "api" for event in events))

    def test_remote_tag_conflict_stops_github_publication(self):
        with (
            patch.object(release, "remote_ref", return_value="other-tag"),
            patch.object(release, "api") as api,
        ):
            with self.assertRaises(release.Invalid):
                release.github_release(
                    Path("/unused"),
                    {"tag": "3.29.14-scylla", "tag_object": "signed-tag"},
                )
            api.assert_not_called()

    def test_public_staging_needs_no_publisher_credentials(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp) / "signed"
            (directory / "dist").mkdir(parents=True)
            (directory / "dist/a.whl").write_bytes(b"original")
            (directory / "dist/b.whl").write_bytes(b"already uploaded")
            state = {
                "version": "3.29.14",
                "commit": "signed",
                "tag": "3.29.14-scylla",
                "tag_object": "tag",
                "packages": {
                    p.name: release.sha256(p)
                    for p in (directory / "dist").iterdir()
                },
            }
            uploaded = [
                {
                    "filename": "b.whl",
                    "digests": {"sha256": state["packages"]["b.whl"]},
                }
            ]
            pending = Path(temp) / "pending"
            with (
                patch.object(release, "verify_state", return_value=state),
                patch.object(release, "blockers"),
                patch.object(release, "publisher_ready") as publisher,
                patch.object(release, "check_push_target",
                             return_value="baseline"),
                patch.object(release, "api") as api,
                patch.object(release, "remote_ref", return_value=None),
                patch.object(release, "git", return_value=""),
                patch.object(release, "pypi", return_value=uploaded),
                patch.object(release, "output") as output,
            ):
                release.stage_publication(directory, pending)
                publisher.assert_not_called()
                api.assert_not_called()
            self.assertEqual([p.name for p in pending.iterdir()], ["a.whl"])
            self.assertEqual((pending / "a.whl").read_bytes(), b"original")
            output.assert_called_once_with(missing="true", commit="signed")

    def test_actual_upload_files_must_match_signed_package_hashes(self):
        with tempfile.TemporaryDirectory() as temp:
            pending = Path(temp)
            package = pending / "a.whl"
            package.write_bytes(b"signed package")
            state = {"packages": {"a.whl": release.sha256(package)}}
            release.verify_pending(state, pending, ["a.whl"])
            # A retry may contain a package already uploaded with the same hash.
            release.verify_pending(state, pending, [])
            package.write_bytes(b"changed after staging")
            with self.assertRaisesRegex(release.Invalid, "differs"):
                release.verify_pending(state, pending, ["a.whl"])
            package.unlink()
            with self.assertRaisesRegex(release.Invalid, "missing"):
                release.verify_pending(state, pending, ["a.whl"])
            (pending / "unsigned.whl").write_bytes(b"unexpected")
            with self.assertRaisesRegex(release.Invalid, "differs"):
                release.verify_pending(state, pending, [])

    def test_conflicting_push_target_stops_before_upload_directory_exists(
        self,
    ):
        with tempfile.TemporaryDirectory() as temp:
            pending = Path(temp) / "pending"
            with (
                patch.object(
                    release, "verify_state", return_value={"commit": "signed"}
                ),
                patch.object(release, "blockers"),
                patch.object(release, "publisher_ready"),
                patch.object(release, "api", return_value={"enabled": True}),
                patch.object(
                    release,
                    "check_push_target",
                    side_effect=release.Invalid("Cannot update destination"),
                ),
                patch.object(release, "pypi") as pypi,
            ):
                with self.assertRaises(release.Invalid):
                    release.prepublish(Path("/unused"), pending)
                self.assertFalse(pending.exists())
                pypi.assert_not_called()

    def test_retained_upload_rechecks_remote_release_order(self):
        for ref, tag, uploaded, accepted in (
            ("refs/heads/branch-3.29.x", "3.29.15-scylla", False, False),
            ("refs/heads/branch-3.29.x", "3.30.0-scylla", False, True),
            ("refs/heads/master", "3.30.0-scylla", False, False),
            ("refs/heads/branch-3.29.x", "3.29.14-scylla", False, True),
            ("refs/heads/branch-3.29.x", "3.29.15-scylla", True, True),
        ):
            with (
                self.subTest(ref=ref, tag=tag, uploaded=uploaded),
                tempfile.TemporaryDirectory() as temp,
            ):
                directory = Path(temp)
                (directory / "dist").mkdir()
                (directory / "dist/a.whl").write_bytes(b"retained")
                digest = release.sha256(directory / "dist/a.whl")
                state = {
                    "version": "3.29.14", "tag": "3.29.14-scylla",
                    "commit": "signed", "tag_object": "tag",
                    "packages": {"a.whl": digest},
                }
                published = [
                    {"filename": "a.whl", "digests": {"sha256": digest}}
                ]
                pending = directory / "pending"
                with (
                    patch.object(release, "verify_state", return_value=state),
                    patch.object(release, "blockers"),
                    patch.object(release, "publisher_ready"),
                    patch.object(release, "check_push_target",
                                 return_value="baseline"),
                    patch.object(
                        release, "api", return_value={"enabled": True}
                    ),
                    patch.object(release, "remote_ref", return_value=None),
                    patch.object(
                        release, "pypi",
                        return_value=published if uploaded else [],
                    ),
                    patch.object(release, "launch_ref", return_value=ref),
                    patch.object(
                        release, "git", return_value="sha\trefs/tags/" + tag
                    ) as git,
                    patch.object(release, "output"),
                ):
                    if accepted:
                        release.prepublish(directory, pending)
                        self.assertEqual(
                            len(list(pending.iterdir())), 0 if uploaded else 1
                        )
                    else:
                        with self.assertRaisesRegex(
                            release.Invalid, "increase existing releases"
                        ):
                            release.prepublish(directory, pending)
                        self.assertFalse(pending.exists())
                    if uploaded:
                        git.assert_not_called()
                    else:
                        self.assertIn("ls-remote", git.call_args.args)

    def test_pypi_verification_conflict_stops_immediately(self):
        with (
            patch.object(
                release,
                "pypi",
                return_value=[
                    {"filename": "a.whl", "digests": {"sha256": "other"}}
                ],
            ),
            patch.object(release.time, "sleep") as sleep,
        ):
            with self.assertRaises(release.Invalid):
                release.verify_pypi(
                    {"version": "3.29.14", "packages": {"a.whl": "expected"}}
                )
            sleep.assert_not_called()

    def test_push_is_atomic_and_has_no_force_or_tag_recreation(self):
        state = {
            "baseline": "baseline",
            "commit": "signed",
            "tag": "3.29.14-scylla",
            "tag_object": "signed-tag",
        }
        with (
            patch.object(
                release, "gh", return_value={"login": "scylladb-publisher"}
            ),
            patch.object(release, "check_push_target",
                         return_value="baseline"),
            patch.object(
                release, "remote_ref", side_effect=["signed-tag", "signed-tag"]
            ),
            patch.object(release, "git") as git,
        ):
            release.push(state)
            args = git.call_args.args
            self.assertIn("--atomic", args)
            self.assertNotIn("--force", args)
            self.assertIn(
                "--force-with-lease=refs/heads/master:baseline", args)
            self.assertEqual(
                args[-2:],
                (
                    "signed:refs/heads/master",
                    "refs/tags/3.29.14-scylla:refs/tags/3.29.14-scylla",
                ),
            )

    def test_deleted_or_changed_branch_cannot_be_recreated_by_push(self):
        for deleted in (True, False):
            with (
                self.subTest(deleted=deleted),
                tempfile.TemporaryDirectory() as temporary,
            ):
                root = Path(temporary)

                def git(*args):
                    return subprocess.check_output(
                        ["git", *args], cwd=root, text=True, stderr=subprocess.PIPE,
                    ).strip()
                git("init", "--quiet")
                git("init", "--bare", "--quiet", str(root / "remote"))

                def commit(message):
                    git(
                        "-c", "user.name=Test",
                        "-c", "user.email=test@example.invalid",
                        "-c", "commit.gpgsign=false", "commit", "--quiet",
                        "--allow-empty", "-m", message,
                    )
                    return git("rev-parse", "HEAD")
                baseline = commit("Baseline")
                signed = commit("Signed release")
                tag = "3.29.14-scylla"
                git("-c", "tag.gpgsign=false", "tag", tag)
                advanced = commit("Concurrent change")
                remote = str(root / "remote")
                ref = "refs/heads/master"
                git("push", remote, baseline + ":" + ref)

                def observed(name):
                    value = git("ls-remote", remote, name).split()
                    return value[0] if value else None

                def racing_push(*args):
                    # Change the remote only after production's probe succeeds.
                    if deleted:
                        git("--git-dir=" + remote, "update-ref", "-d", ref)
                    else:
                        git("push", remote, advanced + ":" + ref)
                    args = tuple(remote if arg.startswith("https://github.com/")
                                 else arg for arg in args)
                    return git(*args)
                state = {"baseline": baseline, "commit": signed, "tag": tag,
                         "tag_object": signed}
                with (
                    patch.object(release, "gh", return_value={
                                 "login": "scylladb-publisher"}),
                    patch.object(release, "remote_ref", side_effect=observed),
                    patch.object(release, "git", side_effect=racing_push),
                ):
                    with self.assertRaises(subprocess.CalledProcessError):
                        release.push(state)
                self.assertEqual(observed(ref), None if deleted else advanced)
                self.assertIsNone(observed("refs/tags/" + tag))

    def test_publisher_bypass_is_specific_and_pr_rule_is_preserved(self):
        for members, actors, accepted in [
            (
                [{"login": "scylladb-publisher"}],
                [
                    {
                        "actor_type": "Team",
                        "actor_id": 99,
                        "bypass_mode": "always",
                    }
                ],
                True,
            ),
            (
                [{"login": "scylladb-publisher"}, {"login": "contributor"}],
                [
                    {
                        "actor_type": "Team",
                        "actor_id": 99,
                        "bypass_mode": "always",
                    }
                ],
                False,
            ),
            ([{"login": "scylladb-publisher"}], [], False),
        ]:
            with (
                patch.object(
                    release,
                    "gh",
                    side_effect=[
                        {"login": "scylladb-publisher"},
                        {"id": 99},
                        {"state": "active"},
                        members,
                    ],
                ),
                patch.object(
                    release,
                    "api",
                    side_effect=[
                        [{"type": "pull_request", "ruleset_id": 123}],
                        {"bypass_actors": actors},
                    ],
                ),
            ):
                if accepted:
                    release.publisher_ready()
                else:
                    with self.assertRaises(release.Invalid):
                        release.publisher_ready()

    def test_maintenance_push_does_not_update_master(self):
        ref = "refs/heads/branch-3.29.x"
        state = {
            "baseline": "baseline",
            "commit": "signed",
            "tag": "3.29.14-scylla",
            "tag_object": "signed-tag",
        }
        with (
            patch.object(
                release, "gh", return_value={"login": "scylladb-publisher"}
            ),
            patch.object(release, "launch_ref", return_value=ref),
            patch.object(release, "check_push_target",
                         return_value="baseline") as check,
            patch.object(release, "remote_ref", return_value="signed-tag"),
            patch.object(release, "git") as git,
        ):
            release.push(state)
            check.assert_called_once_with(state)
            self.assertIn("--atomic", git.call_args.args)
            self.assertIn("--force-with-lease=" + ref + ":baseline",
                          git.call_args.args)
            self.assertEqual(git.call_args.args[-2], "signed:" + ref)
            self.assertNotIn("signed:refs/heads/master", git.call_args.args)

    def test_maintenance_publication_checks_its_own_protection(self):
        for branch, endpoint in (
            ("branch-3.29.x", "branch-3.29.x"),
            ("branch-next/stable", "branch-next%2Fstable"),
        ):
            with (
                self.subTest(branch=branch),
                patch.object(
                    release, "launch_ref", return_value="refs/heads/" + branch
                ),
                patch.object(
                    release,
                    "gh",
                    side_effect=[
                        {"login": "scylladb-publisher"},
                        {"id": 99},
                        {"state": "active"},
                        [{"login": "scylladb-publisher"}],
                    ],
                ),
                patch.object(
                    release,
                    "api",
                    side_effect=[
                        [{"type": "pull_request", "ruleset_id": 123}],
                        {"bypass_actors": []},
                    ],
                ) as api,
            ):
                with self.assertRaisesRegex(
                    release.Invalid, "publisher-only team bypass"
                ):
                    release.publisher_ready()
                self.assertEqual(
                    api.call_args_list[0].args[0],
                    "rules/branches/" + endpoint + "?per_page=100&page=1"
                )

    def test_every_page_of_branch_rules_requires_publisher_bypass(self):
        first = [{"type": "pull_request", "ruleset_id": 123}]
        first += [{"type": "required_signatures"}] * 99
        with (
            patch.object(release, "gh", side_effect=[
                {"login": "scylladb-publisher"}, {"id": 99},
                {"state": "active"}, [{"login": "scylladb-publisher"}],
            ]),
            patch.object(release, "api", side_effect=[
                first, [{"type": "pull_request", "ruleset_id": 456}],
                {"bypass_actors": [{"actor_type": "Team", "actor_id": 99,
                                    "bypass_mode": "always"}]},
                {"bypass_actors": []},
            ]) as api,
        ):
            with self.assertRaisesRegex(release.Invalid, "publisher-only team bypass"):
                release.publisher_ready()
            self.assertTrue(api.call_args_list[1].args[0].endswith("page=2"))
            self.assertEqual(api.call_args_list[-1].args[0], "rulesets/456")

    def test_wrong_publisher_account_cannot_push(self):
        with (
            patch.object(release, "gh", return_value={"login": "contributor"}),
            patch.object(release, "git") as git,
        ):
            with self.assertRaises(release.Invalid):
                release.push({})
            git.assert_not_called()


if __name__ == "__main__":
    unittest.main()


class GitEnvironmentTests(unittest.TestCase):
    def test_fixtures_leave_hostile_caller_repository_unchanged(self):
        import test_stages
        with (
            test_release.isolated_git_environment(),
            tempfile.TemporaryDirectory() as temporary,
        ):
            caller = Path(temporary)

            def git(*args):
                return subprocess.check_output(
                    ["git", *args], cwd=caller, text=True,
                )

            git("init", "--quiet")
            git("-c", "user.name=Caller", "-c", "user.email=caller@example.invalid",
                "-c", "commit.gpgsign=false", "commit", "--allow-empty",
                "--quiet", "-m", "Caller")
            git("remote", "add", "origin", "https://example.invalid/caller")
            baseline = (git("rev-parse", "HEAD"), git("show-ref"),
                        (caller / ".git/config").read_bytes())
            suite = unittest.TestSuite([
                PublicationTests(
                    "test_deleted_or_changed_branch_cannot_be_recreated_by_push"),
                test_stages.MetadataDiffTests(
                    "test_only_literal_values_can_change_in_place"),
                test_stages.MergeValidatedReleaseTests(
                    "test_landing_and_retry_accept_descendants_but_reject_divergence"),
            ])
            with patch.dict(os.environ, GIT_DIR=str(caller / ".git"),
                            GIT_WORK_TREE=str(caller),
                            GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="user.name",
                            GIT_CONFIG_VALUE_0="Hostile"):
                result = unittest.TestResult()
                suite.run(result)
            self.assertTrue(result.wasSuccessful(), result.errors + result.failures)
            self.assertEqual(baseline, (git("rev-parse", "HEAD"), git("show-ref"),
                                       (caller / ".git/config").read_bytes()))
