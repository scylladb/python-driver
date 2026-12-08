#!/usr/bin/env python3
"""
Bind native merge-queue validation to publication of its landed tree.
"""

import argparse
import os
from pathlib import Path
import re
import shutil
import tempfile
import time

import release
import stages
from stages import api, git, output, read, require, write


def source_version(ref):
    with tempfile.TemporaryDirectory(prefix="native-release-version-") as temp:
        root = Path(temp)
        (root / "cassandra").mkdir()
        (root / "cassandra/__init__.py").write_text(
            git("show", ref + ":cassandra/__init__.py")
        )
        return stages.version(root)


def release_pr(group, repo):
    """Bind the single queued release to its tested pull request head."""
    prefix = "refs/heads/gh-readonly-queue/" + group["base_ref"][11:]
    match = re.fullmatch(
        re.escape(prefix) + r"/pr-([1-9][0-9]*)(?:-[0-9a-f]+)?",
        group["head_ref"],
    )
    require(match, "Cannot identify the single queued release PR.")
    number = int(match[1])
    pr = api(f"repos/{repo}/pulls/{number}")
    require(
        pr["state"] == "open"
        and pr["base"]["ref"] == group["base_ref"][11:]
        and pr["head"]["repo"]["full_name"] == repo,
        "Release queue PR identity changed.",
    )
    head = pr["head"]["sha"]
    git("fetch", "origin", f"refs/pull/{number}/head")
    require(git("rev-parse", "FETCH_HEAD") == head, "Release PR head changed.")
    require(
        git("merge-tree", "--write-tree", group["base_sha"], head)
        == git("rev-parse", group["head_sha"] + "^{tree}"),
        "Merge group differs from the single release PR.",
    )
    checks = api(
        f"repos/{repo}/commits/{head}/check-runs?per_page=100&filter=latest"
    )
    require(
        checks["total_count"] <= 100,
        "Release PR check inventory is truncated.",
    )
    require(
        any(
            check["name"] == "Release PR validation"
            and check["conclusion"] == "success"
            and check["app"]["slug"] == "github-actions"
            for check in checks["check_runs"]
        ),
        "Release PR validation must pass on this exact PR head.",
    )
    return number, head


def prepare(destination):
    """
    Export GitHub's actual queue head; never synthesize or push a merge.
    """
    repo = stages.repository(False)
    require(
        os.environ["GITHUB_EVENT_NAME"] == "merge_group",
        "Native validation requires a merge_group event.",
    )
    event = read(Path(os.environ["GITHUB_EVENT_PATH"]))
    require(event["action"] == "checks_requested", "Unexpected queue action.")
    group = event["merge_group"]
    head, baseline, target = (
        group[key] for key in ("head_sha", "base_sha", "base_ref")
    )
    require(
        re.fullmatch(r"[0-9a-f]{40}", head)
        and re.fullmatch(r"[0-9a-f]{40}", baseline)
        and (
            target == "refs/heads/master"
            or re.fullmatch(r"refs/heads/branch-\d+\.\d+\.x", target)
        ),
        "Unexpected queue branch or source identity.",
    )
    require(
        head == os.environ["GITHUB_SHA"] == git("rev-parse", "HEAD"),
        "Checkout differs from GitHub's merge group.",
    )
    git("merge-base", "--is-ancestor", baseline, head)
    value = source_version(head)
    if value == source_version(baseline):
        output(release="false")
        return
    stages.check_release_diff(baseline, head)
    require(
        stages.validate_metadata(Path.cwd()) == value,
        "Prepared metadata differs from the merge group.",
    )
    release.check_version_order(value, target, [])
    tag = value + "-scylla"
    require(
        not git("ls-remote", "--tags", "origin", "refs/tags/" + tag),
        "Release tag already exists.",
    )
    pr_number, pr_head = release_pr(group, repo)
    tree = git("rev-parse", head + "^{tree}")
    destination.mkdir(parents=True, exist_ok=False)
    write(
        destination / "candidate.json",
        {
            "repository": repo,
            "run_id": os.environ["GITHUB_RUN_ID"],
            "baseline": head,
            "candidate": head,
            "tree": tree,
            "version": value,
            "tag": tag,
            "date": release.prepared_metadata_date(Path.cwd(), value),
        },
    )
    git("update-ref", release.CANDIDATE_REF, head)
    git(
        "bundle",
        "create",
        str(destination / "source.bundle"),
        release.CANDIDATE_REF,
    )
    write(
        destination / "queue.json",
        {
            "schema": stages.SCHEMA,
            "native_queue": True,
            "repository": repo,
            "rehearsal": False,
            "producer_run": os.environ["GITHUB_RUN_ID"],
            "producer_sha": head,
            "pr": pr_number,
            "head": pr_head,
            "base_sha": baseline,
            "target_ref": target,
            "candidate": head,
            "tree": tree,
            "version": value,
            "tag": tag,
            "docs_tooling": git("rev-parse", "origin/master"),
        },
    )
    output(release="true", version=value)


def producer():
    """
    Resolve only the producer named in GitHub's workflow_run webhook.
    """
    repo = stages.repository(False)
    require(
        os.environ["GITHUB_EVENT_NAME"] == "workflow_run",
        "Publication requires a workflow_run event.",
    )
    event = read(Path(os.environ["GITHUB_EVENT_PATH"]))
    webhook = event["workflow_run"]
    run_id = webhook["id"]
    require(type(run_id) is int and run_id > 0, "Invalid producer run ID.")
    workflow = api(f"repos/{repo}/actions/runs/{run_id}")
    require(
        workflow["event"] == "merge_group"
        and workflow["path"] == ".github/workflows/release-queue.yml"
        and workflow["status"] == "completed"
        and workflow["conclusion"] == "success"
        and workflow["head_sha"] == webhook["head_sha"]
        and workflow["repository"]["full_name"] == repo
        and workflow["head_repository"]["full_name"] == repo,
        "Producer is not a successful upstream native queue run.",
    )
    return repo, workflow


def download(destination):
    repo, workflow = producer()
    artifacts = api(
        f"repos/{repo}/actions/runs/{workflow['id']}/artifacts?per_page=100"
    )
    require(
        artifacts["total_count"] <= 100, "Producer inventory is truncated."
    )
    found = [
        item
        for item in artifacts["artifacts"]
        if item["name"] == "release-validated"
    ]
    if not found:
        # Ordinary code PRs have a successful queue gate without a
        # release.
        output(release="false")
        return
    require(
        len(found) == 1 and not found[0]["expired"],
        "Validated queue artifact is ambiguous or expired.",
    )
    stages.run(
        "gh",
        "run",
        "download",
        str(workflow["id"]),
        "--repo",
        repo,
        "--name",
        "release-validated",
        "--dir",
        str(destination),
    )
    verify_source(destination, workflow)
    output(release="true", artifact=found[0]["id"])


def verify_source(directory, workflow):
    queue, validation = stages.verify_validation(directory)
    info = read(directory / "candidate.json")
    require(
        queue.get("native_queue") is True
        and queue["repository"] == stages.repository(False)
        and queue["rehearsal"] is False
        and queue["producer_run"] == str(workflow["id"])
        and queue["producer_sha"] == workflow["head_sha"]
        and queue["candidate"] == workflow["head_sha"]
        and info["repository"] == queue["repository"]
        and info["run_id"] == queue["producer_run"]
        and info["baseline"] == info["candidate"] == queue["candidate"]
        and info["tree"] == queue["tree"]
        and info["version"] == queue["version"]
        and info["tag"] == queue["tag"] == queue["version"] + "-scylla"
        and set(validation["build_artifacts"]) == release.BUILD_ARTIFACTS,
        "Artifact identity differs from its native queue producer.",
    )
    require(
        queue["target_ref"] == "refs/heads/master"
        or re.fullmatch(r"refs/heads/branch-\d+\.\d+\.x", queue["target_ref"]),
        "Unexpected release branch.",
    )
    git("bundle", "verify", str(directory / "source.bundle"))
    git("fetch", str(directory / "source.bundle"), release.CANDIDATE_REF)
    require(
        git("rev-parse", "FETCH_HEAD") == queue["candidate"]
        and git("rev-parse", "FETCH_HEAD^{tree}") == queue["tree"],
        "Queue bundle differs from the validated source.",
    )
    git("merge-base", "--is-ancestor", queue["base_sha"], queue["candidate"])
    stages.check_release_diff(queue["base_sha"], queue["candidate"])
    require(
        source_version(queue["candidate"]) == queue["version"]
        and source_version(queue["base_sha"]) != queue["version"],
        "Queue candidate does not prepare a new release version.",
    )
    return queue, validation


def landed_commit(queue):
    """
    Accept an exact tested tree on the target's first-parent history.
    """
    git("fetch", "origin", queue["target_ref"])
    tip = git("rev-parse", "FETCH_HEAD")
    git("merge-base", "--is-ancestor", queue["base_sha"], tip)
    commits = git(
        "rev-list", "--first-parent", queue["base_sha"] + ".." + tip
    ).splitlines()
    for commit in reversed(commits):
        if git("rev-parse", commit + "^{tree}") == queue["tree"]:
            stages.check_release_diff(queue["base_sha"], commit)
            return commit
    return None


def wait_landed(directory, attempts=120):
    _, workflow = producer()
    queue, _ = verify_source(directory, workflow)
    for attempt in range(attempts):
        commit = landed_commit(queue)
        if commit:
            write(
                directory / "landing.json",
                {
                    "merged_commit": commit,
                    "publisher_run": os.environ["GITHUB_RUN_ID"],
                    "producer_run": queue["producer_run"],
                    "tree": queue["tree"],
                },
            )
            output(landed="true")
            return
        if attempt + 1 < attempts:
            time.sleep(10)
    raise release.Invalid(
        "Validated merge group did not land; publication skipped. "
        "If it lands later, rerun this failed handoff in the original run."
    )


def restore(destination):
    repo, workflow = producer()
    artifacts = api(
        f"repos/{repo}/actions/runs/{os.environ['GITHUB_RUN_ID']}"
        "/artifacts?per_page=100"
    )
    require(
        artifacts["total_count"] <= 100, "Publisher inventory is truncated."
    )
    found = [
        item
        for item in artifacts["artifacts"]
        if item["name"] == "release-signed"
    ]
    require(len(found) <= 1, "Signed checkpoint is ambiguous.")
    if not found:
        # A failed build or handoff can be retried before signing ever
        # started.
        # If signing did start, losing its immutable upload needs
        # inspection.
        for attempt in range(
            1, int(os.environ.get("GITHUB_RUN_ATTEMPT", "1"))
        ):
            jobs = api(
                f"repos/{repo}/actions/runs/{os.environ['GITHUB_RUN_ID']}"
                f"/attempts/{attempt}/jobs?per_page=100"
            )
            require(
                jobs["total_count"] <= 100,
                "Prior signing job history is truncated.",
            )
            require(
                not any(
                    step["name"] == "Sign landed queue tree"
                    and step["status"] != "queued"
                    and step.get("conclusion") != "skipped"
                    for job in jobs["jobs"]
                    for step in job.get("steps", [])
                ),
                "Signing started without a retained checkpoint; inspect prior "
                "signing before rebuilding or re-signing this release.",
            )
        output(restored="false")
        return
    require(
        not found[0]["expired"], "Signed checkpoint expired; do not re-sign."
    )
    stages.run(
        "gh",
        "run",
        "download",
        os.environ["GITHUB_RUN_ID"],
        "--repo",
        repo,
        "--name",
        "release-signed",
        "--dir",
        str(destination),
    )
    state = stages.verify_checkpoint(destination, False)
    require(
        state.get("native_queue") is True
        and state["publisher_run"] == os.environ["GITHUB_RUN_ID"]
        and state["producer_run"] == str(workflow["id"])
        and state["producer_sha"] == workflow["head_sha"],
        "Retained checkpoint belongs to another publication.",
    )
    require(
        landed_commit(state) == state["merged_commit"],
        "Retained release is no longer on target history.",
    )
    output(restored="true", artifact=found[0]["id"])


def prepare_signing(directory, destination):
    _, workflow = producer()
    landing = read(directory / "landing.json")
    # Landing is recorded after validation, outside the producer's
    # inventory.
    destination.mkdir(parents=True, exist_ok=False)
    try:
        validated = destination / "validated"
        shutil.copytree(directory, validated)
        (validated / "landing.json").unlink()
        queue, validation = verify_source(validated, workflow)
        commit = landed_commit(queue)
        require(
            commit
            and commit == landing["merged_commit"]
            and landing["publisher_run"] == os.environ["GITHUB_RUN_ID"]
            and landing["producer_run"] == queue["producer_run"]
            and landing["tree"] == queue["tree"],
            "Validated queue tree did not land on its target branch.",
        )
        release.blockers()
        require(
            not git("ls-remote", "origin", "refs/tags/" + queue["tag"]),
            "Release tag already exists without this run's checkpoint.",
        )
        release.check_version_order(
            queue["version"],
            queue["target_ref"],
            git("tag", "--list").splitlines(),
        )
        queue.update(
            merged_commit=commit, publisher_run=os.environ["GITHUB_RUN_ID"]
        )
        # GitHub owns the branch merge. The signed tag points to a
        # publisher
        # commit with the same tree and the landed merge as its only
        # parent.
        write(destination / "signing.json", queue)
    except BaseException:
        shutil.rmtree(destination)
        raise


def sign(directory, destination):
    """Cross the signing boundary only after retryable checks succeeded."""
    validated = directory / "validated"
    queue, validation = stages.verify_validation(validated)
    plan = read(directory / "signing.json")
    require(
        plan
        == {
            **queue,
            "merged_commit": plan["merged_commit"],
            "publisher_run": os.environ["GITHUB_RUN_ID"],
        }
        and queue["repository"] == stages.repository(False)
        and queue.get("native_queue") is True
        and re.fullmatch(r"[0-9a-f]{40}", plan["merged_commit"]),
        "Signing input differs from the verified landing plan.",
    )
    require(
        git("rev-parse", plan["merged_commit"] + "^{tree}") == queue["tree"],
        "Signing parent differs from the validated tree.",
    )
    stages.sign_checkpoint(
        validated,
        destination,
        False,
        plan,
        validation,
        [plan["merged_commit"]],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=[
            "prepare",
            "download",
            "wait-landed",
            "restore",
            "prepare-signing",
            "sign",
        ],
    )
    parser.add_argument("--input", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.action == "prepare":
        prepare(args.output)
    elif args.action == "download":
        download(args.output)
    elif args.action == "wait-landed":
        wait_landed(args.input)
    elif args.action == "restore":
        restore(args.output)
    elif args.action == "sign":
        sign(args.input, args.output)
    elif args.action == "prepare-signing":
        prepare_signing(args.input, args.output)


if __name__ == "__main__":
    main()
