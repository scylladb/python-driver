"""Evaluate the release job gates for skips, recovery, failure and dry runs."""

from pathlib import Path
import os
import subprocess
import re
import unittest
from unittest.mock import patch
import sys

WORKFLOW = (
    Path(__file__).resolve().parents[2] / ".github/workflows/release-publish.yml"
)


def job_source(job):
    source = WORKFLOW.read_text().split(f"\n  {job}:\n", 1)[1]
    return re.split(r"\n  [a-z][a-z-]*:\n", source, maxsplit=1)[0]


def expression(condition, values, cancelled=False):
    # These job conditions use only literals, equality and boolean operators.
    # actionlint separately checks the complete YAML and GitHub expression
    # syntax.
    condition = (
        condition.removeprefix(">-")
        .strip()
        .removeprefix("${{")
        .removesuffix("}}")
        .strip()
    )
    condition = condition.replace("cancelled()", repr(cancelled))
    condition = re.sub(
        r"(?:needs|steps)\.[a-z-]+\.(?:result|outputs\.[a-z-]+)|inputs\.[a-z-]+|github\.[a-z_.]+",
        lambda match: repr(values[match.group()]),
        condition,
    )
    condition = condition.replace("&&", " and ").replace("||", " or ")
    condition = re.sub(r"!(?!=)", " not ", condition)
    return eval(" ".join(condition.split()), {"__builtins__": {}, "contains": lambda value, part: part.lower() in value.lower()}, {})


def gate(job, values, cancelled=False):
    condition = re.search(
        r"\n    if: (.+?)(?=\n    [a-z-]+:)", job_source(job), re.S
    ).group(1)
    return expression(condition, values, cancelled)


class WorkflowTests(unittest.TestCase):
    def test_docs_wait_for_publication_with_any_administrator(self):
        source = WORKFLOW.with_name("docs-pages.yml").read_text()
        condition = re.search(
            r"\n    if: (.+?)(?=\n    [a-z-]+:)", source, re.S
        ).group(1)
        for event, actor, message, expected in (
            ("push", "admin", "Release 3.29.14\n\nRelease-Publisher: true", False),
            ("push", "scylladb-publisher", "Legacy release", False),
            ("push", "admin", "Update docs", True),
            ("workflow_dispatch", "admin", "Release-Publisher: true", True),
        ):
            with self.subTest(event=event, actor=actor, message=message):
                self.assertEqual(expression(condition, {
                    "github.event_name": event,
                    "github.actor": actor,
                    "github.event.head_commit.message": message,
                }), expected)


class StagedWorkflowTests(unittest.TestCase):
    def test_publisher_checkouts_use_the_immutable_workflow_commit(self):
        workflow = WORKFLOW.with_name("release-publish.yml")
        source = workflow.read_text()
        checkouts = re.findall(
            r"uses: actions/checkout@[^\n]+\n        with:\n"
            r"(.*?)(?=\n      -|\n\n|\Z)", source, re.S,
        )
        self.assertTrue(checkouts)
        for checkout in checkouts:
            with self.subTest(checkout=checkout):
                self.assertIn("ref: ${{ github.sha }}", checkout)
                self.assertNotIn("inputs.release-commit", checkout)

    def test_native_queue_requires_all_validation_before_success(self):
        workflow = WORKFLOW.with_name("release-queue.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            required = ["candidate", "docs", "helper-tests", "packages", "integration"]
            values = {f"needs.{name}.result": "success" for name in required}
            values["needs.candidate.outputs.release"] = "true"
            self.assertTrue(gate("validation", values))
            self.assertFalse(gate("validation", values, cancelled=True))
            for dependency in required:
                for result in ("failure", "cancelled", "skipped"):
                    with self.subTest(dependency=dependency, result=result):
                        self.assertFalse(gate("validation", {
                            **values, f"needs.{dependency}.result": result,
                        }))
            self.assertFalse(gate("validation", {
                **values, "needs.candidate.outputs.release": "false",
            }))
            for name in required + ["validation"]:
                source = job_source(name)
                self.assertNotIn("secrets.", source)
                self.assertNotIn("environment:", source)
            source = workflow.read_text()
            self.assertIn("merge_group:", source)
            self.assertIn("name: Release queue validation", source)
            for forbidden in ("workflow_dispatch:", "merge-validated-release",
                              "create-publication-ref", "git push"):
                self.assertNotIn(forbidden, source)

    def test_required_queue_gate_rejects_failed_skipped_or_cancelled_ci(self):
        workflow = WORKFLOW.with_name("release-queue.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            source = job_source("gate")
        command = source.split("        run: |\n", 1)[1]
        command = "\n".join(line.removeprefix("          ")
                            for line in command.splitlines())

        def run(**values):
            environment = {**os.environ, "CANDIDATE": "success", "RELEASE": "false",
                           "WHEELS": "success", "COVERAGE": "success",
                           "RELEASE_NOTES": "success",
                           "VALIDATION": "skipped", **values}
            return subprocess.run(["bash", "-e", "-c", command],
                                  env=environment, capture_output=True).returncode

        self.assertEqual(run(), 0)
        for dependency in ("CANDIDATE", "WHEELS", "COVERAGE", "RELEASE_NOTES"):
            for result in ("failure", "cancelled", "skipped"):
                with self.subTest(dependency=dependency, result=result):
                    self.assertNotEqual(run(**{dependency: result}), 0)
        self.assertNotEqual(run(RELEASE=""), 0)
        self.assertEqual(run(RELEASE="true", VALIDATION="success", WHEELS="skipped"), 0)
        for result in ("failure", "cancelled", "skipped"):
            with self.subTest(release_validation=result):
                self.assertNotEqual(run(RELEASE="true", VALIDATION=result), 0)
                self.assertNotEqual(run(RELEASE="true", VALIDATION="success", COVERAGE=result), 0)
                self.assertNotEqual(run(RELEASE="true", VALIDATION="success", RELEASE_NOTES=result), 0)
        self.assertNotEqual(run(CANDIDATE="skipped",
                                WHEELS="skipped", COVERAGE="skipped"), 0)
        self.assertIn("needs: [candidate, wheels, coverage, validation, release-notes]", source)
        # Queue CI runs once under the required workflow, not independently.
        for name in ("build-test.yml", "coverage.yml"):
            standalone = WORKFLOW.with_name(name).read_text()
            self.assertNotIn("\n  merge_group:", standalone)
            self.assertIn("\n  workflow_call:", standalone)
        self.assertIn("uses: ./.github/workflows/build-test.yml", workflow.read_text())
        self.assertIn("uses: ./.github/workflows/coverage.yml", workflow.read_text())

    def test_queue_jobs_are_separate_from_the_pr_entry_check(self):
        queue = WORKFLOW.with_name("release-queue.yml").read_text()
        entry = WORKFLOW.with_name("pr-checks.yml").read_text()
        queue_header = queue.split("\njobs:", 1)[0]
        entry_header, entry_jobs = entry.split("\njobs:", 1)
        self.assertIn("\n  merge_group:", queue_header)
        self.assertNotIn("\n  pull_request:", queue_header)
        self.assertIn("\n  pull_request:", entry_header)
        self.assertNotIn("\n  merge_group:", entry_header)
        self.assertNotIn("\n  workflow_call:", entry_header)
        for source in (queue, entry):
            self.assertIn("name: Release queue validation", source)
        self.assertEqual(re.findall(r"^  [a-z-]+:", entry_jobs, re.M),
                         ["  queue-entry:"])
        self.assertNotIn("uses:", entry_jobs)
        self.assertNotIn("secrets.", entry)
        self.assertNotIn('if [ "$EVENT" = pull_request ]', queue)

    def test_queue_wheels_use_unit_tests_and_preserve_existing_pr_platforms(self):
        with patch.object(sys.modules[__name__], "WORKFLOW",
                          WORKFLOW.with_name("build-test.yml")):
            source = job_source("test-wheels-build")
        target = re.search(r"      target: (.+)", source).group(1)
        smoke = re.search(r"      smoke_tests: (.+)", source).group(1)
        for event, platforms, smoke_tests in (
            ("merge_group", "linux,linux-aarch64", False),
            ("pull_request",
             "linux,macos-x86,macos-arm,windows,linux-aarch64", True),
        ):
            with self.subTest(event=event):
                values = {"github.event_name": event}
                self.assertEqual(expression(target, values), platforms)
                self.assertEqual(expression(smoke, values), smoke_tests)

    def test_queue_workflows_have_distinct_concurrency_and_ignore_pr_opt_outs(self):
        groups = []
        for name, job, label in (
            ("build-test.yml", "test-wheels-build", "disable-test-build"),
            ("coverage.yml", "coverage", "disable-coverage-tests"),
        ):
            workflow = WORKFLOW.with_name(name)
            source = workflow.read_text()
            groups.append(re.search(r"  group: (.+)", source).group(1))
            with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
                job_text = job_source(job)
            condition = re.search(
                r"\n    if: (.+?)(?=\n    [a-z-]+:)", job_text, re.S,
            ).group(1)
            # Simulate an opt-out label, including when considering queue jobs.
            condition = condition.replace(
                "contains(github.event.pull_request.labels.*.name, '" + label + "')",
                "('present' == 'present')",
            )
            self.assertTrue(expression(condition, {"github.event_name": "merge_group"}))
            self.assertFalse(expression(condition, {"github.event_name": "pull_request"}))
        groups.append(re.search(r"  group: (.+)",
                                WORKFLOW.with_name("release-queue.yml").read_text()).group(1))
        self.assertEqual(len(groups), len(set(groups)))

    def test_publication_reuses_signed_artifact_without_rebuilding(self):
        workflow = WORKFLOW.with_name("release-publish.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            for name in ("tag", "pypi-stage", "pypi", "verify-pypi", "github", "docs"):
                with self.subTest(job=name):
                    source = job_source(name)
                    self.assertIn("artifact-ids:", source)
                    self.assertIn("run-id: ${{ github.run_id }}", source)
                    self.assert_publication_has_no_build_or_signing(source)
            sign = job_source("sign")
            self.assertIn("needs: checkpoint", sign)
            self.assertIn("needs.checkpoint.outputs.restored != 'true'", sign)
            self.assertIn("name: release-signed", sign)
            self.assertNotIn("overwrite: true", sign)
            checkpoint = job_source("checkpoint")
            self.assertIn("needs.handoff.outputs.landed == 'true'", checkpoint)
            self.assertIn("native_queue.py restore", checkpoint)

    def test_partial_sign_retry_rechecks_cached_predecessor_outputs(self):
        workflow = WORKFLOW.with_name("release-publish.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            sign = job_source("sign")
            self.assertLess(sign.index("native_queue.py restore"),
                            sign.index("native_queue.py sign"))
            self.assertIn("steps.restore.outputs.artifact ||", sign)
            self.assertNotIn("secrets.", sign.split(
                "- name: Recheck original checkpoint", 1)[1].split(
                    "- uses: actions/download-artifact", 1)[0])
            # A partial rerun keeps checkpoint.restored=false. A new restore
            # result must still suppress all signing work and its upload.
            steps = re.split(r"\n      - ", sign)[1:]
            protected = [step for step in steps if any(name in step for name in (
                "uses: actions/download-artifact", "name: Sign landed queue tree",
                "id: signed", "name: Check landed queue signing prerequisites",
            ))]
            self.assertEqual(len(protected), 4)
            for step in protected:
                condition = re.search(r"\n        if: (.+)", step).group(1)
                for restored in ("true", "false"):
                    self.assertEqual(expression(condition, {
                        "needs.checkpoint.outputs.restored": "false",
                        "steps.restore.outputs.restored": restored,
                    }), restored == "false")
            checks = sign.split(
                "- name: Check landed queue signing prerequisites", 1)[1]
            self.assertLess(checks.index("native_queue.py prepare-signing"),
                            checks.index("- name: Sign landed queue tree"))
            self.assertNotIn("secrets.", checks.split(
                "- name: Sign landed queue tree", 1)[0])

    def test_production_pypi_staging_authenticates_github_blocker_check(self):
        workflow = WORKFLOW.with_name("release-publish.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            source = job_source("pypi-stage")
            self.assertNotIn("environment:", source)
            permissions = source.split("    permissions:\n", 1)[1].split(
                "    steps:\n", 1
            )[0]
            self.assertIn("      issues: read\n", permissions)
            pending = source.split(
                "- name: Stage only missing production PyPI files", 1
            )[1].split("\n      - uses:", 1)[0]
            self.assertIn("GH_TOKEN: ${{ github.token }}", pending)
            self.assertNotIn("secrets.PUBLISHER_TOKEN", pending)

    def test_release_docs_use_version_scoped_deployment_and_shared_lock(self):
        workflow = WORKFLOW.with_name("release-publish.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            source = job_source("docs")
            self.assertIn("group: docs-pages", source)
            self.assertIn("cancel-in-progress: false", source)
            self.assertIn("stages.py deploy-docs --input", source)
            self.assertNotIn("./docs/_utils/deploy.sh", source)
            refresh = job_source("refresh-docs")
            self.assertIn("needs: docs", refresh)
            self.assertIn("needs.docs.result == 'success'", refresh)
            self.assertIn(
                "gh workflow run docs-pages.yml --ref master", refresh
            )
            self.assertNotIn("group: docs-pages", refresh)

    def test_candidate_tests_cannot_modify_the_validation_inventory(self):
        workflow = WORKFLOW.with_name("release-queue.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            validation = job_source("validation")
            self.assertNotIn("unittest", validation)
            helpers = job_source("helper-tests")
            self.assertIn("stages.py checkout-candidate", helpers)
            self.assertIn("unittest discover -s scripts/release", helpers)
            self.assertNotIn("upload-artifact@", helpers)

    def assert_publication_has_no_build_or_signing(self, source):
        for forbidden in ("secrets.GPG_", "uv build", "make -C docs"):
            self.assertNotIn(forbidden, source)
        self.assertNotRegex(
            source, r"""\bstages\.py["']?\s+(?:\\\s*)?["']?sign-release\b"""
        )

    def test_publication_guard_detects_quoted_signing_commands(self):
        for command in (
            'python3 stages.py sign-release --input validated',
            'python3 "$RUNNER_TEMP/tools/stages.py" '
            'sign-release --input validated',
            "python3 'scripts/release/stages.py' "
            "sign-release --input validated",
            'python3 "$RUNNER_TEMP/tools/stages.py" \\\n'
            '  "sign-release" --input validated',
        ):
            with (
                self.subTest(command=command),
                self.assertRaises(AssertionError),
            ):
                self.assert_publication_has_no_build_or_signing(command)
        self.assert_publication_has_no_build_or_signing(
            'python3 "$RUNNER_TEMP/tools/stages.py" '
            'verify-checkpoint --input signed'
        )

    def test_publication_requires_successful_native_queue_and_actual_landing(self):
        with patch.object(sys.modules[__name__], "WORKFLOW",
                          WORKFLOW.with_name("release-publish.yml")):
            source = WORKFLOW.read_text()
            self.assertIn("workflow_run:", source)
            self.assertIn("workflows: [Release queue]", source)
            values = {
                "github.event_name": "workflow_run",
                "github.repository": "scylladb/python-driver",
                "github.event.workflow_run.event": "merge_group",
                "github.event.workflow_run.conclusion": "success",
            }
            self.assertTrue(gate("handoff", values))
            for key, value in (("github.event_name", "workflow_dispatch"),
                               ("github.event.workflow_run.event", "pull_request"),
                               ("github.event.workflow_run.conclusion", "failure"),
                               ("github.repository", "other/repo")):
                self.assertFalse(gate("handoff", {**values, key: value}))
            handoff = job_source("handoff")
            self.assertIn("native_queue.py download", handoff)
            self.assertIn("native_queue.py wait-landed", handoff)
            self.assertNotIn("environment:", handoff)
            for restored in ("true", "false"):
                for result in ("success", "failure", "skipped", "cancelled"):
                    values = {
                        "needs.checkpoint.result": "success",
                        "needs.checkpoint.outputs.restored": restored,
                        "needs.sign.result": result,
                    }
                    self.assertEqual(gate("tag", values), result == "success" or
                                     (restored == "true" and result == "skipped"))
                    self.assertFalse(gate("tag", values, cancelled=True))

    def test_publication_keeps_the_noncancelling_release_lock(self):
        source = WORKFLOW.read_text()
        concurrency = source.split("\nconcurrency:\n", 1)[1].split(
            "\npermissions:", 1
        )[0]
        self.assertIn("|| 'python-driver-release'", concurrency)
        self.assertIn("queue: max", concurrency)
        self.assertIn("cancel-in-progress: false", concurrency)

    def test_publication_credentials_are_not_used_for_public_work(self):
        workflow = WORKFLOW.with_name("release-publish.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            for job in (
                "preflight-checks", "handoff", "pypi-stage", "verify-pypi",
                "checkpoint", "docs",
            ):
                source = job_source(job)
                for forbidden in (
                    "environment:", "secrets.", "id-token: write",
                ):
                    self.assertNotIn(forbidden, source)
            upload = job_source("pypi")
            self.assertIn("environment: release", upload)
            self.assertIn("id-token: write", upload)
            self.assertIn("needs.pypi-stage.outputs.artifact", upload)
            self.assertIn("check-pypi", upload)
            self.assertIn("skip-existing: true", upload)
            self.assertLess(upload.index("check-pypi"),
                            upload.index("pypa/gh-action-pypi-publish@"))
            self.assertNotIn("stage-pypi-packages", upload)
            self.assertNotIn("verify-pypi", upload)
            self.assertIn("attestations: true", upload)

    def test_publication_waits_for_successful_or_unneeded_upload(self):
        for filename, source in (("release-publish.yml", "pypi-stage"),):
            with patch.object(sys.modules[__name__], "WORKFLOW",
                              WORKFLOW.with_name(filename)):
                for missing in ("true", "false"):
                    for result in ("success", "failure", "skipped", "cancelled"):
                        values = {
                            f"needs.{source}.result": "success",
                            f"needs.{source}.outputs.missing": missing,
                            "needs.pypi.result": result,
                            "needs.publisher-ready.result": "success",
                        }
                        self.assertEqual(gate("verify-pypi", values),
                                         result == "success" or
                                         (missing == "false" and result == "skipped"))
                        self.assertFalse(gate("verify-pypi", values, cancelled=True))
                        self.assertFalse(gate("verify-pypi", {
                            **values, f"needs.{source}.result": "failure",
                        }))
                downstream = "github"
                for result in ("failure", "skipped", "cancelled"):
                    self.assertFalse(gate(downstream, {
                        "needs.verify-pypi.result": result,
                    }))


    def test_preflight_wait_is_separate_and_preserves_request_on_retry(self):
        for filename, requester in (
            ("release-pr.yml", "checks"),
        ):
            with patch.object(
                sys.modules[__name__], "WORKFLOW", WORKFLOW.with_name(filename)
            ):
                with self.subTest(workflow=filename):
                    request = job_source(requester)
                    wait = job_source("publisher-ready")
                    self.assertIn("request-preflight", request)
                    self.assertIn("name: release-preflight-request", request)
                    self.assertIn("wait-preflight", wait)
                    self.assertIn("name: release-preflight-request", wait)
                    self.assertNotIn("request-preflight", wait)
                    self.assertNotIn("uv build", wait)


if __name__ == "__main__":
    unittest.main()
