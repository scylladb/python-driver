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

"""Exercise release-note recovery with real event/output files and mocked API pages."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import tempfile
import textwrap
import unittest
from unittest.mock import patch


WORKFLOW = (Path(__file__).resolve().parents[2]
            / ".github/workflows/label-release-notes.yml")


def step_script(name):
    step = WORKFLOW.read_text().split(f"      - name: {name}\n", 1)[1]
    script = step.split("          python3 - <<'PY'\n", 1)[1].split("          PY\n", 1)[0]
    return textwrap.dedent(script)


class TrustedLabelerConfigurationTests(unittest.TestCase):
    def test_configuration_is_fetched_at_the_immutable_base_commit(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {
                "CONFIG_REF": "a" * 40,
                "GITHUB_REPOSITORY": "scylladb/python-driver",
                "RUNNER_TEMP": directory,
            }),
            patch("subprocess.check_output", return_value="trusted rules") as api,
        ):
            exec(compile(step_script("Load trusted labeler configuration"), str(WORKFLOW), "exec"), {})
            self.assertEqual((Path(directory) / "release-notes-labeler.yml").read_text(), "trusted rules")
            self.assertEqual(api.call_args.args[0][-1],
                             "repos/scylladb/python-driver/contents/.github/labeler.yml?ref=" + "a" * 40)
        source = WORKFLOW.read_text()
        self.assertIn("CONFIG_REF: ${{ github.event.merge_group.base_sha || github.sha }}", source)
        self.assertIn("configuration-path: ${{ runner.temp }}/release-notes-labeler.yml", source)

    def test_configuration_fetch_errors_do_not_fall_back_to_candidate_rules(self):
        with (
            patch.dict(os.environ, {"CONFIG_REF": "a" * 40, "GITHUB_REPOSITORY": "scylladb/python-driver"}),
            patch("subprocess.check_output", side_effect=RuntimeError("fetch failed")),
            self.assertRaisesRegex(RuntimeError, "fetch failed"),
        ):
            exec(compile(step_script("Load trusted labeler configuration"), str(WORKFLOW), "exec"), {})

    def test_mutable_configuration_refs_are_rejected(self):
        with (
            patch.dict(os.environ, {"CONFIG_REF": "master"}),
            patch("subprocess.check_output") as api,
            self.assertRaises(ValueError),
        ):
            exec(compile(step_script("Load trusted labeler configuration"), str(WORKFLOW), "exec"), {})
        api.assert_not_called()


class ClassificationCompletionTests(unittest.TestCase):
    def setUp(self):
        self.check = {
            "id": 42, "head_sha": "a" * 40, "app": {"slug": "github-actions"},
            "details_url": "https://github.com/scylladb/python-driver/actions/runs/17/job/42",
            "status": "completed", "conclusion": "success",
            "output": {"annotations_count": 0},
        }

    def verify(self, pages=None, failure=None):
        pages = [[]] if pages is None else pages
        with (
            patch.dict(os.environ, {
                "CHECK_RUN_ID": "42", "GITHUB_SHA": "a" * 40,
                "GITHUB_REPOSITORY": "scylladb/python-driver", "GITHUB_RUN_ID": "17",
            }),
            patch("subprocess.check_output", side_effect=failure or [
                json.dumps(value) for value in [self.check, *pages]
            ]) as api,
        ):
            exec(compile(step_script("Reject incomplete classification"), str(WORKFLOW), "exec"), {})
        return api.call_args_list

    def test_completed_check_without_warnings_passes(self):
        calls = self.verify()
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0].args[0], ["gh", "api", "repos/scylladb/python-driver/check-runs/42"])

    def test_silent_labeler_skip_warning_blocks_success(self):
        self.check["output"]["annotations_count"] = 1
        for level in ("warning", "failure"):
            with self.subTest(level=level), self.assertRaisesRegex(ValueError, "skipped work"):
                self.verify([[{
                    "annotation_level": level,
                    "message": "Could not find pull request #42, skipping",
                }]])

    def test_annotations_are_paginated_before_acceptance(self):
        self.check["output"]["annotations_count"] = 101
        pages = [[{"annotation_level": "notice"}] * 100, [{"annotation_level": "notice"}]]
        calls = self.verify(pages)
        self.assertTrue(calls[-1].args[0][-1].endswith("annotations?per_page=100&page=2"))
        pages[-1][0]["annotation_level"] = "warning"
        with self.assertRaisesRegex(ValueError, "skipped work"):
            self.verify(pages)

    def test_incomplete_annotation_inventory_is_rejected(self):
        self.check["output"]["annotations_count"] = 1
        with self.assertRaisesRegex(ValueError, "inventory is incomplete"):
            self.verify()

    def test_other_checks_and_unfinished_or_failed_results_are_rejected(self):
        for field, value in (
            ("id", 43), ("head_sha", "b" * 40), ("app", {"slug": "other"}),
            ("details_url", "https://github.com/scylladb/python-driver/actions/runs/18/job/42"),
            ("status", "in_progress"), ("conclusion", "neutral"),
        ):
            with self.subTest(field=field), patch.dict(self.check, {field: value}):
                with self.assertRaisesRegex(ValueError, "identity or completion"):
                    self.verify()

    def test_api_failure_is_not_success(self):
        with self.assertRaisesRegex(RuntimeError, "API failed"):
            self.verify(failure=RuntimeError("API failed"))


class ReleaseNotesRecoveryTests(unittest.TestCase):
    def run_selector(self, event, requested="", pages=(), failure=None):
        source = WORKFLOW.read_text()
        script = textwrap.dedent(source.split(
            "          python3 - <<'PY'\n", 1,
        )[1].split("          PY\n", 1)[0])
        with tempfile.TemporaryDirectory() as directory:
            event_path = Path(directory) / "event.json"
            output = Path(directory) / "output"
            event_path.write_text(json.dumps(event))
            with (
                patch.dict(os.environ, {
                    "PR_NUMBERS": requested,
                    "GITHUB_EVENT_PATH": str(event_path),
                    "GITHUB_OUTPUT": str(output),
                    "GITHUB_REPOSITORY": "scylladb/python-driver",
                }),
                patch("subprocess.check_output", side_effect=failure or [
                    json.dumps(page) for page in pages
                ]) as api,
            ):
                exec(compile(script, str(WORKFLOW), "exec"), {})
            numbers = output.read_text().splitlines()[1:-1]
            return list(map(int, filter(None, numbers))), api.call_args_list

    def pull(self, number, merged_days=None, updated_days=0):
        now = datetime.now(timezone.utc)

        def ago(days):
            return (now - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")

        return {
            "number": number,
            "merged_at": ago(merged_days) if merged_days is not None else None,
            "updated_at": ago(updated_days),
        }

    def queue_event(self, number=42, branch="master"):
        return {
            "action": "checks_requested",
            "merge_group": {
                "base_ref": f"refs/heads/{branch}",
                "head_ref": f"refs/heads/gh-readonly-queue/{branch}/pr-{number}-abc123",
            },
        }

    def test_queue_classifies_its_unmerged_pr_on_each_maintained_branch(self):
        for branch in ("master", "branch-3.29.x"):
            with self.subTest(branch=branch):
                numbers, calls = self.run_selector(self.queue_event(branch=branch), pages=[[]])
                self.assertEqual(numbers, [42])
                self.assertEqual(len(calls), 1)

    def test_unrecognized_queue_refs_and_actions_fail_classification(self):
        for head_ref in (
            "refs/heads/unrelated/pr-42-abc123",
            "refs/heads/gh-readonly-queue/other/pr-42-abc123",
            "refs/heads/gh-readonly-queue/master/pr-0-abc123",
            "refs/heads/gh-readonly-queue/master/pr-42-abc123/pr-43-abc123",
        ):
            with self.subTest(head_ref=head_ref), self.assertRaises(ValueError):
                event = self.queue_event()
                event["merge_group"]["head_ref"] = head_ref
                self.run_selector(event)
        event = self.queue_event()
        event["action"] = "destroyed"
        with self.assertRaises(ValueError):
            self.run_selector(event)

    def test_classifier_is_only_invoked_from_the_queue_or_manual_dispatch(self):
        header = WORKFLOW.read_text().split("\njobs:", 1)[0]
        self.assertIn("\n  workflow_call:", header)
        self.assertIn("\n  workflow_dispatch:", header)
        self.assertNotIn("\n  pull_request_target:", header)
        self.assertNotIn("\n  pull_request:", header)
        queue = WORKFLOW.with_name("release-queue.yml").read_text()
        self.assertIn("uses: ./.github/workflows/label-release-notes.yml", queue)
        self.assertIn("RELEASE_NOTES: ${{ needs.release-notes.result }}", queue)
        self.assertIn("needs: classify", WORKFLOW.read_text())
        self.assertIn("CHECK_RUN_ID: ${{ needs.classify.outputs.check-run-id }}", WORKFLOW.read_text())

    def test_queue_recovers_missed_prs_across_pages_and_branches(self):
        first = [self.pull(1329, merged_days=1)] + [self.pull(1)] * 99
        second = [self.pull(1330, merged_days=2), self.pull(8, merged_days=60),
                  self.pull(9, updated_days=40)]
        numbers, calls = self.run_selector(self.queue_event(1330), pages=[first, second])
        self.assertEqual(numbers, [1329, 1330])
        self.assertEqual(len(calls), 2)
        for page, call in enumerate(calls, 1):
            self.assertEqual(call.args[0], [
                "gh", "api", "repos/scylladb/python-driver/pulls"
                f"?state=closed&sort=updated&direction=desc&per_page=100&page={page}",
            ])

    def test_recovery_stops_after_the_recent_update_window(self):
        page = [self.pull(42, merged_days=1)] + [self.pull(1, updated_days=40)] * 99
        numbers, calls = self.run_selector({}, pages=[page])
        self.assertEqual(numbers, [42])
        self.assertEqual(len(calls), 1)

    def test_manual_recovery_with_no_recent_merges_is_empty(self):
        numbers, calls = self.run_selector({}, pages=[[]])
        self.assertEqual(numbers, [])
        self.assertEqual(len(calls), 1)

    def test_manual_numbers_support_bulk_backfill_without_a_date_limit(self):
        numbers, calls = self.run_selector({}, requested="1330,1329 1330\n7")
        self.assertEqual(numbers, [7, 1329, 1330])
        self.assertEqual(calls, [])

    def test_invalid_manual_input_fails_instead_of_silently_skipping_prs(self):
        for requested in ("0", "-1", "42,", "42; echo bad", "abc"):
            with self.subTest(requested=requested), self.assertRaises(ValueError):
                self.run_selector({}, requested=requested)

    def test_api_failure_does_not_report_successful_recovery(self):
        with self.assertRaisesRegex(RuntimeError, "API failed"):
            self.run_selector({}, failure=RuntimeError("API failed"))
