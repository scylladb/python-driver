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
        r"needs\.[a-z-]+\.(?:result|outputs\.[a-z-]+)|inputs\.[a-z-]+|github\.[a-z_.]+",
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

    def test_signing_requires_all_validation_or_original_retained_state(self):
        job = "checkpoint"
        baseline = {
            "needs.prepare.result": "success",
            "needs.prepare.outputs.retained": "false",
            "needs.build.result": "success",
            "needs.metadata.result": "success",
            "needs.integration.result": "success",
            "inputs.skip-integration-matrix": False,
        }
        self.assertTrue(gate(job, baseline))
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

    def test_legacy_release_dispatch_builds_its_tag_outside_menu_window(self):
        docs = job_source("docs")
        self.assertIn("needs: [publish, prepare]", docs)
        self.assertIn("needs.prepare.outputs.version", docs)
        self.assertIn('release-tag="$RELEASE_TAG"', docs)
        publisher = WORKFLOW.with_name("docs-pages.yml").read_text()
        self.assertIn("RELEASE_DOCS_TAG: ${{ inputs.release-tag }}", publisher)

    def test_release_credentials_are_limited_to_credential_jobs(self):
        for job in (
            "prepare", "build", "metadata", "integration", "checkpoint",
            "publication-checks", "verify-pypi", "docs",
        ):
            with self.subTest(job=job):
                source = job_source(job)
                for forbidden in (
                    "environment:", "secrets.GPG_", "secrets.PUBLISHER_TOKEN",
                    "id-token: write", "secrets: inherit",
                ):
                    self.assertNotIn(forbidden, source)
        sign = job_source("sign")
        self.assertIn("'release-dry-run' || 'release'", sign)
        self.assertNotIn("secrets.PUBLISHER_TOKEN", sign)
        self.assertNotIn("id-token: write", sign)
        for secret in ("GPG_PRIVATE_KEY", "GPG_PASSPHRASE"):
            self.assertIn("secrets." + secret, sign)
        for job in ("publisher-ready", "publish"):
            source = job_source(job)
            self.assertIn("environment: release", source)
            self.assertIn("secrets.PUBLISHER_TOKEN", source)
            self.assertNotIn("secrets.GPG_", source)
            self.assertNotIn("id-token: write", source)
        upload = job_source("pypi")
        self.assertIn("environment: release", upload)
        self.assertIn("id-token: write", upload)
        self.assertIn("check-publication --pending pending", upload)
        self.assertNotIn("stage-publication", upload)
        self.assertIn("attestations: true", upload)
        self.assertIn("skip-existing: true", upload)
        self.assertLess(upload.index("check-publication"),
                        upload.index("pypa/gh-action-pypi-publish@"))

    def test_retry_checks_for_checkpoint_before_signing_again(self):
        sign = job_source("sign")
        self.assertLess(sign.index('release.py" restore'),
                        sign.index('release.py" sign'))
        self.assertLess(sign.index('release.py" sign'),
                        sign.index('release.py" verify'))
        self.assertLess(sign.index('release.py" verify'),
                        sign.index("name: release-state"))
        self.assertIn("if: steps.restore.outputs.retained != 'true'", sign)
        self.assertNotIn("prepublish", sign)
        self.assertNotIn("collect", sign)
        self.assertNotIn("pypa/gh-action-pypi-publish", sign)
        for retained in ("true", "false"):
            for result in ("success", "failure", "cancelled", "skipped"):
                values = {
                    "needs.checkpoint.result": result,
                    "needs.checkpoint.outputs.retained": retained,
                }
                self.assertEqual(gate("sign", values),
                                 result == "success" and retained != "true")
                self.assertFalse(gate("sign", values, cancelled=True))

    def test_publication_requires_new_or_restored_checkpoint(self):
        for dry_run in (True, False):
            for retained in ("true", "false"):
                for result in ("success", "failure", "skipped", "cancelled"):
                    values = {
                        "inputs.dry-run": dry_run,
                        "needs.checkpoint.result": "success",
                        "needs.checkpoint.outputs.retained": retained,
                        "needs.sign.result": result,
                    }
                    expected = not dry_run and (
                        result == "success" or
                        (retained == "true" and result == "skipped")
                    )
                    self.assertEqual(gate("publication-checks", values),
                                     expected)
                    self.assertFalse(gate("publication-checks", values,
                                          cancelled=True))
                    values["needs.checkpoint.result"] = "failure"
                    self.assertFalse(gate("publication-checks", values))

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

    def test_finalizer_requires_complete_validation_in_each_mode(self):
        workflow = WORKFLOW.with_name("release-queue.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            for rehearsal in (False, True):
                required = [
                    "candidate", "publisher-ready", "docs", "helper-tests",
                ] + (
                    ["rehearsal-packages"]
                    if rehearsal
                    else ["packages", "integration"]
                )
                values = {"inputs.rehearsal": rehearsal}
                values.update(
                    {
                        f"needs.{name}.result": "success"
                        if name in required
                        else "skipped"
                        for name in (
                            "candidate",
                            "publisher-ready",
                            "docs",
                            "helper-tests",
                            "packages",
                            "integration",
                            "rehearsal-packages",
                        )
                    }
                )
                self.assertTrue(gate("validation", values))
                self.assertFalse(gate("validation", values, cancelled=True))
                for dependency in required:
                    for result in ("failure", "cancelled", "skipped"):
                        with self.subTest(
                            rehearsal=rehearsal,
                            dependency=dependency,
                            result=result,
                        ):
                            self.assertFalse(
                                gate(
                                    "validation",
                                    {
                                        **values,
                                        f"needs.{dependency}.result": result,
                                    },
                                )
                            )
            self.assertIn("needs: validation", job_source("checkpoint"))
            for job, dependencies in (
                ("checkpoint", ("validation",)),

                ("publication-ref", ("finalize",)),
                ("publish", ("finalize", "publication-ref")),
            ):
                baseline = {f"needs.{dep}.result": "success"
                            for dep in dependencies}
                self.assertTrue(gate(job, baseline))
                self.assertFalse(gate(job, baseline, cancelled=True))
                for dependency in dependencies:
                    for result in ("failure", "skipped", "cancelled"):
                        values = {**baseline,
                                  f"needs.{dependency}.result": result}
                        self.assertFalse(gate(job, values))
            sign = job_source("sign")
            self.assertLess(sign.index("restore-signed"),
                            sign.index('stages.py" sign-release'))
            self.assertIn("name: release-signed", sign)
            self.assertNotIn('stages.py" merge-validated-release', sign)
            finalizer = job_source("finalize")
            self.assertIn("needs.sign.outputs.artifact", finalizer)
            self.assertNotIn("secrets.GPG_", finalizer)
            for restored in ("true", "false"):
                for result in ("success", "failure", "skipped", "cancelled"):
                    values = {
                        "needs.validation.result": "success",
                        "needs.checkpoint.result": "success",
                        "needs.checkpoint.outputs.restored": restored,
                        "needs.sign.result": result,
                    }
                    self.assertEqual(
                        gate("finalize", values),
                        result == "success" or
                        (restored == "true" and result == "skipped"),
                    )
                    self.assertFalse(gate("finalize", values,
                                          cancelled=True))
                    for dependency in ("validation", "checkpoint"):
                        self.assertFalse(gate("finalize", {
                            **values, f"needs.{dependency}.result": "failure",
                        }))
            for name in (
                "candidate",
                "publisher-ready",
                "packages",
                "integration",
                "rehearsal-packages",
                "docs",
                "helper-tests",
                "validation",
            ):
                source = job_source(name)
                self.assertNotIn("secrets.GPG_", source)
                self.assertNotIn("secrets.PUBLISHER_TOKEN", source)

    def test_publication_reuses_artifact_without_build_or_signing(self):
        workflow = WORKFLOW.with_name("release-publish.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            for name in ("handoff", "tag", "pypi-stage", "verify-pypi",
                         "rehearsal-pypi", "github", "docs"):
                with self.subTest(job=name):
                    source = job_source(name)
                    self.assertIn(
                        "artifact-ids: ${{ inputs.artifact-id }}", source
                    )
                    self.assertIn("run-id: ${{ inputs.producer-run }}", source)
                    self.assert_publication_has_no_build_or_signing(source)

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
            self.assertIn("!inputs.rehearsal", refresh)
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

    def test_dispatch_uses_retained_checkpoint_and_stable_ref(self):
        with patch.object(
            sys.modules[__name__],
            "WORKFLOW",
            WORKFLOW.with_name("release-queue.yml"),
        ):
            source = job_source("publish")
            self.assertIn("ARTIFACT: ${{ needs.finalize.outputs.artifact }}",
                          source)
            self.assertNotIn("environment:", source)
            self.assertNotIn("secrets.", source)
            self.assertIn("needs.publication-ref.outputs.ref", source)
            self.assertIn('--ref "$RELEASE_REF"', source)
            self.assertNotIn("github.ref_name", source)
            self.assert_publication_has_no_build_or_signing(source)
            ref = job_source("publication-ref")
            self.assertIn("create-publication-ref --input", ref)
            self.assertIn(
                "environment: ${{ inputs.rehearsal && "
                "'release-rehearsal' || 'release' }}", ref
            )
            creation = ref.split(
                "- name: Pin dispatch to a never-updated publication tag", 1
            )[1]
            self.assertIn(
                "GH_TOKEN: ${{ inputs.rehearsal && "
                "github.token || secrets.PUBLISHER_TOKEN }}", creation
            )

    def test_legacy_and_staged_publication_share_a_queue(self):
        legacy = WORKFLOW.read_text()
        staged = WORKFLOW.with_name("release-publish.yml").read_text()
        self.assertIn("group: python-driver-release", legacy)
        self.assertIn("|| 'python-driver-release'", staged)
        for source in (legacy, staged):
            concurrency = source.split("\nconcurrency:\n", 1)[1].split(
                "\npermissions:", 1
            )[0]
            self.assertIn("queue: max", concurrency)
            self.assertIn("cancel-in-progress: false", concurrency)

    def test_publication_credentials_are_not_used_for_public_work(self):
        workflow = WORKFLOW.with_name("release-publish.yml")
        with patch.object(sys.modules[__name__], "WORKFLOW", workflow):
            for job in (
                "preflight-checks", "handoff", "pypi-stage", "verify-pypi",
                "rehearsal-pypi", "docs",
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
        for filename in ("release.yml", "release-publish.yml"):
            with patch.object(sys.modules[__name__], "WORKFLOW",
                              WORKFLOW.with_name(filename)):
                staged = filename == "release-publish.yml"
                for rehearsal in ((True, False) if staged else (False,)):
                    for missing in ("true", "false"):
                        for result in (
                            "success", "failure", "skipped", "cancelled",
                        ):
                            source = "pypi-stage" if staged else (
                                "publication-checks"
                            )
                            values = {
                                "inputs.rehearsal": rehearsal,
                                f"needs.{source}.result": "success",
                                f"needs.{source}.outputs.missing": missing,
                                "needs.pypi.result": result,
                                "needs.publisher-ready.result": "success",
                                "needs.rehearsal-pypi.result": "success",
                            }
                            expected = rehearsal or (
                                result == "success" or
                                (missing == "false" and result == "skipped")
                            )
                            self.assertEqual(gate("verify-pypi", values),
                                             expected)
                            self.assertFalse(gate("verify-pypi", values,
                                                  cancelled=True))
                            if rehearsal:
                                values["needs.rehearsal-pypi.result"] = result
                                self.assertEqual(
                                    gate("verify-pypi", values),
                                    result == "success",
                                )
                            else:
                                values[f"needs.{source}.result"] = "failure"
                                self.assertFalse(gate("verify-pypi", values))
                for result in ("failure", "skipped", "cancelled"):
                    downstream = "github" if staged else "publish"
                    self.assertFalse(gate(downstream, {
                        "needs.verify-pypi.result": result,
                    }))


    def test_preflight_wait_is_separate_and_preserves_request_on_retry(self):
        for filename, requester in (
            ("release-pr.yml", "checks"),
            ("release-queue.yml", "candidate"),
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
