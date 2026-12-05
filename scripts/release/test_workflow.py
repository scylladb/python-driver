"""Evaluate the release job gates for skips, recovery, failure and dry runs."""

from pathlib import Path
import re
import unittest
from unittest.mock import patch
import sys

WORKFLOW = (
    Path(__file__).resolve().parents[2] / ".github/workflows/release.yml"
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
        r"needs\.[a-z-]+\.(?:result|outputs\.[a-z-]+)|inputs\.[a-z-]+",
        lambda match: repr(values[match.group()]),
        condition,
    )
    condition = condition.replace("&&", " and ").replace("||", " or ")
    condition = re.sub(r"!(?!=)", " not ", condition)
    return eval(" ".join(condition.split()), {"__builtins__": {}}, {})


def gate(job, values, cancelled=False):
    condition = re.search(
        r"\n    if: (.+?)(?=\n    [a-z-]+:)", job_source(job), re.S
    ).group(1)
    return expression(condition, values, cancelled)


class WorkflowTests(unittest.TestCase):
    def test_signing_requires_all_validation_or_original_retained_state(self):
        for job, dry_run in (("sign", True), ("publish", False)):
            baseline = {
                "needs.prepare.result": "success",
                "needs.prepare.outputs.retained": "false",
                "needs.build.result": "success",
                "needs.metadata.result": "success",
                "needs.integration.result": "success",
                "inputs.skip-integration-matrix": False,
                "inputs.dry-run": dry_run,
            }
            with self.subTest(job=job):
                self.assertTrue(gate(job, baseline))
                self.assertFalse(
                    gate(
                        job, dict(baseline, **{"inputs.dry-run": not dry_run})
                    )
                )
                for dep in (
                    "prepare",
                    "build",
                    "metadata",
                    "integration",
                ):
                    for result in ("failure", "cancelled"):
                        with self.subTest(
                            dep=dep, result=result
                        ):
                            self.assertFalse(
                                gate(
                                    job,
                                    dict(
                                        baseline,
                                        **{
                                            f"needs.{dep}.result": result,
                                        },
                                    ),
                                )
                            )
                skipped = dict(
                    baseline,
                    **{
                        "needs.integration.result": "skipped",
                    },
                )
                self.assertFalse(gate(job, skipped))
                self.assertTrue(
                    gate(
                        job,
                        dict(
                            skipped,
                            **{
                                "inputs.skip-integration-matrix": True,
                            },
                        ),
                    )
                )
                retained = dict(
                    baseline,
                    **{
                        "needs.prepare.outputs.retained": "true",
                        "needs.build.result": "skipped",
                        "needs.metadata.result": "skipped",
                        "needs.integration.result": "skipped",
                    },
                )
                self.assertTrue(gate(job, retained))
                self.assertFalse(gate(job, retained, cancelled=True))
                self.assertFalse(
                    gate(
                        job,
                        dict(
                            retained,
                            **{
                                "needs.prepare.result": "failure",
                            },
                        ),
                    )
                )

    def test_only_real_releases_use_the_approval_environment(self):
        source = WORKFLOW.read_text()
        self.assertEqual(source.count("    environment: release\n"), 1)
        self.assertIn("    environment: release-dry-run\n", job_source("sign"))
        self.assertIn("    environment: release\n", job_source("publish"))
        self.assertIn(
            "needs: [prepare, build, metadata, integration]",
            job_source("publish"),
        )
        for job in ("prepare", "build", "metadata", "integration", "docs"):
            with self.subTest(job=job):
                self.assertNotIn("environment:", job_source(job))
                self.assertNotIn("secrets.GPG_", job_source(job))
                self.assertNotIn("secrets.PUBLISHER_TOKEN", job_source(job))
                self.assertNotIn("id-token: write", job_source(job))
                self.assertNotIn("secrets: inherit", job_source(job))
        self.assertNotIn("secrets.PUBLISHER_TOKEN", job_source("sign"))
        self.assertNotIn("id-token: write", job_source("sign"))
        for secret in ("GPG_PRIVATE_KEY", "GPG_PASSPHRASE"):
            self.assertIn("secrets." + secret, job_source("sign"))
            self.assertIn("secrets." + secret, job_source("publish"))
        self.assertIn("secrets.PUBLISHER_TOKEN", job_source("publish"))
        self.assertIn("id-token: write", job_source("publish"))

    def test_checkpoint_precedes_publication_in_the_only_approved_job(self):
        for job in ("sign", "publish"):
            with self.subTest(job=job):
                source = job_source(job)
                restore = source.index('release.py" restore')
                sign = source.index('release.py" sign')
                verify = source.index('release.py" verify')
                checkpoint = source.index("name: release-state")
                self.assertLess(restore, sign)
                self.assertLess(sign, verify)
                self.assertLess(verify, checkpoint)
                self.assertIn("GH_TOKEN: ${{ github.token }}", source)
                self.assertIn("args+=(--require-retained)", source)
                self.assertNotIn("needs.prepare.outputs.retained !=", source)
                self.assertEqual(
                    source.count(
                        "if: steps.restore.outputs.retained != 'true'"
                    ),
                    4,
                )
                if job == "publish":
                    preflight = source.index('release.py" prepublish')
                    upload = source.index("pypa/gh-action-pypi-publish@")
                    finish = source.index('release.py" finish')
                    self.assertLess(checkpoint, preflight)
                    self.assertLess(preflight, upload)
                    self.assertLess(upload, finish)
                else:
                    self.assertNotIn("pypa/gh-action-pypi-publish", source)
                    self.assertNotIn("prepublish", source)
                    self.assertNotIn('release.py" finish', source)

    def test_dry_runs_preserve_project_and_integration_validation(self):
        for dry_run in (False, True):
            values = {
                "inputs.dry-run": dry_run,
                "inputs.skip-integration-matrix": False,
                "needs.prepare.outputs.retained": "false",
            }
            self.assertTrue(gate("build", values))
            self.assertTrue(gate("integration", values))
            self.assertFalse(
                gate(
                    "integration",
                    dict(values, **{"inputs.skip-integration-matrix": True}),
                )
            )
        self.assertIn(
            "ignore_tests: ${{ inputs.skip-tests }}", job_source("build")
        )
        matrix = WORKFLOW.with_name("release-matrix.yml").read_text()
        self.assertIn("scylla: [LATEST, PRIOR, LTS-LATEST, LTS-PRIOR]", matrix)
        self.assertIn("PROTOCOLS: '3,4'", matrix)
        for override in ("PYTEST_ADDOPTS", "--ignore=", "--deselect="):
            self.assertNotIn(override, matrix)

    def test_dry_runs_and_failures_cannot_publish_or_deploy_docs(self):
        for dry_run in (True, False):
            for result in ("success", "failure", "skipped", "cancelled"):
                for job, dependency in (("docs", "publish"),):
                    values = {
                        f"needs.{dependency}.result": result,
                        "inputs.dry-run": dry_run,
                    }
                    with self.subTest(job=job, result=result, dry_run=dry_run):
                        self.assertEqual(
                            gate(job, values),
                            result == "success" and not dry_run,
                        )
                        self.assertFalse(gate(job, values, cancelled=True))


class StagedWorkflowTests(unittest.TestCase):
    def test_finalizer_requires_complete_validation_in_each_mode(self):
        workflow = WORKFLOW.with_name("release-queue.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            for rehearsal in (False, True):
                required = ["candidate", "publisher-ready", "docs"] + (
                    ["rehearsal-packages"] if rehearsal else ["packages", "integration"])
                values = {"inputs.rehearsal": rehearsal}
                values.update({f"needs.{name}.result": "success" if name in required else "skipped"
                               for name in ("candidate", "publisher-ready", "docs", "packages", "integration",
                                            "rehearsal-packages")})
                self.assertTrue(gate("validation", values))
                self.assertFalse(gate("validation", values, cancelled=True))
                for dependency in required:
                    for result in ("failure", "cancelled", "skipped"):
                        with self.subTest(rehearsal=rehearsal, dependency=dependency, result=result):
                            self.assertFalse(gate("validation", {
                                **values, f"needs.{dependency}.result": result,
                            }))
            self.assertIn("needs: validation", job_source("finalize"))
            # Explicit status guards also override GitHub's default success()
            # check on intentionally skipped ancestors in either build mode.
            for job, dependency in (("finalize", "validation"), ("publish", "finalize")):
                self.assertIn("!cancelled()", job_source(job))
                for result in ("success", "failure", "skipped", "cancelled"):
                    self.assertEqual(gate(job, {f"needs.{dependency}.result": result}),
                                     result == "success")
                    self.assertFalse(gate(job, {f"needs.{dependency}.result": result},
                                          cancelled=True))
            finalizer = job_source("finalize")
            self.assertLess(finalizer.index("restore-signed"), finalizer.index('stages.py" seal'))
            self.assertLess(finalizer.index("name: release-signed"), finalizer.index('stages.py" land'))
            for name in ("candidate", "publisher-ready", "packages", "integration", "rehearsal-packages", "docs", "validation"):
                source = job_source(name)
                self.assertNotIn("secrets.GPG_", source)
                self.assertNotIn("secrets.PUBLISHER_TOKEN", source)

    def test_post_merge_publication_uses_original_artifact_without_build_or_signing(self):
        workflow = WORKFLOW.with_name("release-publish.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            for name in ("handoff", "tag", "pypi", "github", "docs"):
                with self.subTest(job=name):
                    source = job_source(name)
                    self.assertIn("artifact-ids: ${{ inputs.artifact-id }}", source)
                    self.assertIn("run-id: ${{ inputs.producer-run }}", source)
                    self.assert_publication_has_no_build_or_signing(source)

    def assert_publication_has_no_build_or_signing(self, source):
        for forbidden in ("secrets.GPG_", "uv build", "make -C docs"):
            self.assertNotIn(forbidden, source)
        self.assertNotRegex(source, r'''\bstages\.py["']?\s+(?:\\\s*)?["']?seal\b''')

    def test_publication_guard_detects_quoted_signing_commands(self):
        for command in (
            'python3 stages.py seal --input validated',
            'python3 "$RUNNER_TEMP/tools/stages.py" seal --input validated',
            "python3 'scripts/release/stages.py' seal --input validated",
            'python3 "$RUNNER_TEMP/tools/stages.py" \\\n  "seal" --input validated',
        ):
            with self.subTest(command=command), self.assertRaises(AssertionError):
                self.assert_publication_has_no_build_or_signing(command)
        self.assert_publication_has_no_build_or_signing(
            'python3 "$RUNNER_TEMP/tools/stages.py" verify --input signed')

    def test_dispatch_uses_retained_checkpoint_and_stable_ref(self):
        with patch.object(sys.modules[__name__], "WORKFLOW", WORKFLOW.with_name("release-queue.yml")):
            source = job_source("publish")
            self.assertIn("artifact-ids: ${{ needs.finalize.outputs.artifact }}", source)
            self.assertIn("publication-ref --input", source)
            self.assertIn('--ref "$RELEASE_REF"', source)
            self.assertNotIn("github.ref_name", source)
            self.assert_publication_has_no_build_or_signing(source)

    def test_preflight_wait_is_separate_and_preserves_request_on_retry(self):
        for filename, requester in (("release-pr.yml", "checks"), ("release-queue.yml", "candidate")):
            with patch.object(sys.modules[__name__], "WORKFLOW", WORKFLOW.with_name(filename)):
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
