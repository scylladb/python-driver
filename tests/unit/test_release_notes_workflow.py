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

    def test_ordinary_events_only_classify_the_affected_pr(self):
        for action in ("opened", "synchronize", "edited", "reopened", "closed"):
            with self.subTest(action=action):
                numbers, calls = self.run_selector({
                    "action": action, "pull_request": {"number": 42, "merged": False},
                })
                self.assertEqual(numbers, [42])
                self.assertEqual(calls, [])

    def test_merge_recovers_missed_prs_across_pages_and_branches(self):
        first = [self.pull(1329, merged_days=1)] + [self.pull(1)] * 99
        second = [self.pull(1330, merged_days=2), self.pull(8, merged_days=60),
                  self.pull(9, updated_days=40)]
        numbers, calls = self.run_selector({
            "action": "closed", "pull_request": {"number": 1330, "merged": True},
        }, pages=[first, second])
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
