#!/usr/bin/env python3
"""Validate, seal and publish a release across independent workflow runs.

Queue validation runs without release credentials. The finalizer signs its
retained tree and lands an ordinary fast-forward merge commit. Publishers use
artifact IDs, never the newest artifact with a matching name.
"""

import argparse
import ast
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import tempfile
import time
import zipfile
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import release
import signing

UPSTREAM = "scylladb/python-driver"
REHEARSAL = "dkropachev/python-driver"
SCHEMA = 1


def require(condition, message):
    release.require(condition, message)


def repository(rehearsal):
    expected = REHEARSAL if rehearsal else UPSTREAM
    require(os.environ.get("GITHUB_REPOSITORY") == expected,
            "Release mode does not match the repository.")
    return expected


def run(*args, cwd=None):
    result = subprocess.run(args, cwd=cwd, capture_output=True, text=True,
                            timeout=120)
    require(result.returncode == 0,
            f"{args[0]} failed (status {result.returncode}); output withheld.")
    return result.stdout.strip()


def git(*args):
    return run("git", *args)


def api(path, *args, **kwargs):
    return release.gh(path, *args, **kwargs)


def write(path, value):
    release.write_json(path, value)


def read(path):
    return release.read_json(path)


def digest(path):
    return release.sha256(path)


def files(root):
    result = {}
    for path in sorted(root.rglob("*")):
        require(not path.is_symlink(), "Artifact contains a symbolic link.")
        if path.is_file():
            result[path.relative_to(root).as_posix()] = digest(path)
    return result


def output(**values):
    if "GITHUB_OUTPUT" in os.environ:
        release.output(**values)


def version(root):
    tree = ast.parse((root / "cassandra/__init__.py").read_text())
    versions = [ast.literal_eval(node.value) for node in tree.body
                if isinstance(node, ast.Assign)
                and any(isinstance(target, ast.Name)
                        and target.id == "__version_info__"
                        for target in node.targets)]
    require(len(versions) == 1, "Package version is ambiguous.")
    value = ".".join(map(str, versions[0]))
    release.stable(value)
    return value


def validate_metadata(root):
    value = version(root)
    release.prepared_metadata_date(root, value)
    changelog_notes((root / "CHANGELOG.rst").read_text(), value)
    return value


def changelog_notes(text, value):
    header = re.match(
        r"Unreleased\n=+\n\s*" + re.escape(value)
        + r"\n=+\n(\d{4}-\d{2}-\d{2})\n", text,
    )
    require(header is not None, "Release notes do not match the prepared version.")
    notes = re.split(
        r"^\d+(?:\.\d+){2,3}\n=+\n", text[header.end():],
        maxsplit=1, flags=re.M,
    )[0].strip()
    release.require_notes(notes)
    return header.group(1), notes


def release_message(queue):
    """Read notes from the exact candidate tree, before signing its merge."""
    released, notes = changelog_notes(
        git("show", queue["candidate"] + ":CHANGELOG.rst"), queue["version"],
    )
    branch = queue["target_ref"].removeprefix("refs/heads/")
    return (
        f"Release scylla-driver {queue['version']}\n\n"
        f"Release date: {released}\n"
        f"Tag: {queue['tag']}\n"
        f"Release PR: https://github.com/{queue['repository']}/pull/{queue['pr']}\n"
        f"Target branch: {branch}\n\n"
        f"Release notes\n=============\n\n{notes}\n"
    )


def pr_candidate(directory):
    """Export the PR merge tree without credentials or remote writes."""
    value = validate_metadata(Path.cwd())
    commit = git("rev-parse", "HEAD")
    tree = git("rev-parse", "HEAD^{tree}")
    directory.mkdir(parents=True, exist_ok=False)
    git("update-ref", release.CANDIDATE_REF, commit)
    git("bundle", "create", str(directory / "source.bundle"), release.CANDIDATE_REF)
    write(directory / "candidate.json", {
        "repository": os.environ["GITHUB_REPOSITORY"],
        "run_id": os.environ["GITHUB_RUN_ID"], "baseline": os.environ["GITHUB_SHA"],
        "candidate": commit, "tree": tree, "version": value,
        "tag": value + "-scylla",
    })
    rehearsal = os.environ["GITHUB_REPOSITORY"] == REHEARSAL
    write(directory / "queue.json", {
        "rehearsal": rehearsal,
        "docs_tooling": commit if rehearsal else git("rev-parse", "origin/master"),
    })
    output(version=value)


def request_preflight(value, rehearsal, destination):
    """Dispatch trusted base-branch code using the actual publisher identity."""
    repo = repository(rehearsal)
    release.stable(value)
    event = read(Path(os.environ["GITHUB_EVENT_PATH"]))
    if "pull_request" in event:
        pr = event["pull_request"]
        require(pr["head"]["repo"]["full_name"] == repo,
                "Credential preflight accepts same-repository release PRs only.")
        branch = pr["base"]["ref"]
        baseline = git("ls-remote", "origin", "refs/heads/" + branch).split()[0]
    else:
        branch = os.environ["GITHUB_REF"].removeprefix("refs/heads/")
        baseline = os.environ["GITHUB_SHA"]
    # Stable across caller reruns, but scoped to its exact source and base.
    identity = [repo, os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_SHA"],
                baseline, value, rehearsal]
    request_id = hashlib.sha256(json.dumps(identity).encode()).hexdigest()
    endpoint = f"repos/{repo}/actions/workflows/release-publish.yml"
    def find_run():
        matches = []
        page = 1
        while True:
            runs = api(endpoint + f"/runs?event=workflow_dispatch&per_page=100&page={page}")
            matches.extend(item for item in runs["workflow_runs"]
                           if item["display_title"] == "Release preflight " + request_id)
            if len(runs["workflow_runs"]) < 100:
                break
            page += 1
        require(len(matches) <= 1, "Preflight run identity is ambiguous.")
        return matches[0] if matches else None

    workflow = find_run()
    if workflow is None:
        api(endpoint + "/dispatches", "--method", "POST", "--input", "-", payload={
            "ref": branch, "inputs": {
                "preflight-only": "true", "request-id": request_id,
                "version": value, "rehearsal": str(rehearsal).lower(),
            },
        })
        for attempt in range(60):
            workflow = find_run()
            if workflow is not None:
                break
            time.sleep(5)
    require(workflow is not None, "Preflight dispatch not visible; rerun to discover the same request.")
    require(workflow["head_sha"] == baseline,
            "Preflight branch changed; rerun PR validation.")
    destination.parent.mkdir(parents=True, exist_ok=True)
    write(destination, {
        "repository": repo, "caller_run": os.environ["GITHUB_RUN_ID"],
        "caller_sha": os.environ["GITHUB_SHA"], "baseline": baseline,
        "request_id": request_id, "run_id": workflow["id"],
    })
    print("Publisher preflight (approve this run if required):", workflow["html_url"])


def wait_preflight(checkpoint, rehearsal, attempts=660):
    """Resume the recorded run without redispatching or repeating builds."""
    repo = repository(rehearsal)
    state = read(checkpoint)
    require(state["repository"] == repo
            and state["caller_run"] == os.environ["GITHUB_RUN_ID"]
            and state["caller_sha"] == os.environ["GITHUB_SHA"],
            "Preflight checkpoint belongs to another validation run.")
    for attempt in range(attempts):
        workflow = api(f"repos/{repo}/actions/runs/{state['run_id']}")
        require(workflow["head_sha"] == state["baseline"]
                and workflow["display_title"] == "Release preflight " + state["request_id"]
                and workflow["path"] == ".github/workflows/release-publish.yml"
                and workflow["event"] == "workflow_dispatch",
                "Recorded publisher preflight identity differs.")
        if workflow["status"] == "completed":
            require(workflow["conclusion"] == "success",
                    "Publisher preflight failed; fix its settings and rerun its failed jobs, "
                    "then rerun this wait job: " + workflow["html_url"])
            print("Publisher preflight passed:", workflow["html_url"])
            return
        time.sleep(30)
    raise release.Invalid(
        "Publisher preflight still pending: " + workflow["html_url"]
        + "; approve/finish that run, then rerun only this failed wait job. "
          "The original request is retained; do not dispatch another preflight."
    )


def preflight(value, rehearsal):
    repo = repository(rehearsal)
    release.stable(value)
    # GITHUB_TOKEN cannot read repository Administration settings. The fork's
    # admin setup checks/enables this setting; publication still requires the
    # resulting GitHub release to be immutable. Production uses the publisher
    # credential and checks the setting here before merging.
    if not rehearsal:
        require(api(f"repos/{repo}/immutable-releases")["enabled"],
                "Enable immutable GitHub releases before merging a release.")
    require(not git("ls-remote", "--tags", "origin", "refs/tags/" + value + "-scylla"),
            "Release tag already exists.")
    if not rehearsal:
        release.publisher_ready()
        release.blockers()
        require(release.pypi(value) is None, "PyPI version already exists.")
        release.check_version_order(value, release.launch_ref(), git("tag", "--list").splitlines())
    # Generate notes without creating a draft/tag, so malformed configuration
    # is detected before the release merge.
    api(f"repos/{repo}/releases/generate-notes", "--method", "POST", "--input", "-",
        payload={"tag_name": value + "-scylla", "target_commitish": os.environ["GITHUB_SHA"]})
    with signer(rehearsal), signing.signing_session():
        pass  # The session verifies key protection, passphrase and a real signature.
    release.git(
        "-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential",
        "push", "--dry-run", "https://github.com/" + repo + ".git",
        "HEAD:" + os.environ["GITHUB_REF"],
    )
    if rehearsal:
        print("Fork signing and Git dry runs passed; PyPI authorization is simulated.")
        return
    # Exchange credentials from the same workflow/environment as publication,
    # then discard them. No package is uploaded during this preflight.
    try:
        url = os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"]
        request = Request(url + "&" + urlencode({"audience": "pypi"}), headers={
            "Authorization": "bearer " + os.environ["ACTIONS_ID_TOKEN_REQUEST_TOKEN"],
        })
        with urlopen(request, timeout=60) as response:
            token = json.load(response)["value"]
        request = Request("https://pypi.org/_/oidc/mint-token", method="POST",
                          data=json.dumps({"token": token}).encode(),
                          headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=60) as response:
            require(bool(json.load(response)["token"]), "PyPI returned no credential.")
    except Exception:
        raise release.Invalid("PyPI trusted-publisher credential exchange failed.") from None
    print("Publisher signing, Git dry run and PyPI credential exchange passed.")


def plan(directory, pr_number, rehearsal):
    repo = repository(rehearsal)
    pr = api(f"repos/{repo}/pulls/{pr_number}")
    require(pr["state"] == "open" and pr["head"]["repo"]["full_name"] == repo,
            "Queue accepts open release PRs from this repository only.")
    target = "refs/heads/" + pr["base"]["ref"]
    require(os.environ["GITHUB_REF"] == target,
            "Dispatch the queue from the release PR's base branch.")
    baseline = os.environ["GITHUB_SHA"]
    # GitHub's PR base SHA can retain an older PR snapshot after a base push.
    # Compare the actual branch ref to this workflow's launch SHA instead.
    remote = git("ls-remote", "origin", target).split()
    require(git("rev-parse", "HEAD") == baseline
            and remote and remote[0] == baseline,
            "Queue baseline differs from the selected branch.")
    checks = api(f"repos/{repo}/commits/{pr['head']['sha']}/check-runs?per_page=100&filter=latest")
    require(any(check["name"] == "Release PR validation"
                and check["conclusion"] == "success"
                and check["app"]["slug"] == "github-actions"
                for check in checks["check_runs"]),
            "Release PR validation must pass on this exact PR head.")
    git("fetch", "origin", f"refs/pull/{pr_number}/head")
    head = git("rev-parse", "FETCH_HEAD")
    require(head == pr["head"]["sha"], "Release PR head changed.")
    tree = git("merge-tree", "--write-tree", baseline, head)
    require(re.fullmatch(r"[0-9a-f]{40}", tree), "Release merge has conflicts.")
    candidate = release.git(
        "-c", "commit.gpgsign=false", "commit-tree", tree,
        "-p", baseline, "-p", head, payload=f"Validate release PR #{pr_number}\n",
        env={**os.environ, "GIT_AUTHOR_NAME": "Release Queue",
             "GIT_AUTHOR_EMAIL": "queue@example.invalid",
             "GIT_COMMITTER_NAME": "Release Queue",
             "GIT_COMMITTER_EMAIL": "queue@example.invalid"},
    )
    git("checkout", "--detach", candidate)
    value = validate_metadata(Path.cwd())
    tag = value + "-scylla"
    require(not git("ls-remote", "--tags", "origin", "refs/tags/" + tag),
            "Release tag already exists.")
    # The source bundle is also consumed by the existing platform builders.
    directory.mkdir(parents=True, exist_ok=False)
    candidate_info = dict(repository=repo, run_id=os.environ["GITHUB_RUN_ID"],
                          version=value, tag=tag, baseline=baseline,
                          date=release.prepared_metadata_date(Path.cwd(), value),
                          candidate=candidate, tree=tree)
    write(directory / "candidate.json", candidate_info)
    git("update-ref", release.CANDIDATE_REF, candidate)
    git("bundle", "create", str(directory / "source.bundle"), release.CANDIDATE_REF)
    tooling = baseline if rehearsal else git("rev-parse", "origin/master")
    write(directory / "queue.json", {
        "schema": SCHEMA, "repository": repo, "rehearsal": rehearsal,
        "producer_run": os.environ["GITHUB_RUN_ID"],
        "producer_sha": baseline, "target_ref": target,
        "pr": pr_number, "head": head, "candidate": candidate,
        "tree": tree, "version": value, "tag": tag, "docs_tooling": tooling,
    })
    output(version=value, candidate=candidate, tooling=tooling)


def checkout_candidate(directory):
    info = read(directory / "candidate.json")
    require(info["baseline"] == os.environ["GITHUB_SHA"]
            and info["run_id"] == os.environ["GITHUB_RUN_ID"]
            and info["repository"] == os.environ["GITHUB_REPOSITORY"],
            "Candidate belongs to another validation run.")
    git("bundle", "verify", str(directory / "source.bundle"))
    git("fetch", str(directory / "source.bundle"), release.CANDIDATE_REF)
    require(git("rev-parse", "FETCH_HEAD") == info["candidate"]
            and git("rev-parse", "FETCH_HEAD^{tree}") == info["tree"],
            "Candidate bundle differs from its manifest.")
    git("checkout", "--detach", info["candidate"])
    return info


def build_docs(candidate, destination, rehearsal):
    info = checkout_candidate(candidate)
    queue = read(candidate / "queue.json")
    repository(rehearsal)
    require(queue["rehearsal"] == rehearsal, "Documentation mode differs.")
    git("-c", "tag.gpgSign=false", "tag", info["tag"], info["candidate"])
    with tempfile.TemporaryDirectory(prefix="release-docs-") as temporary:
        tooling = Path(temporary) / "tooling"
        git("worktree", "add", "--detach", str(tooling), queue["docs_tooling"])
        try:
            conf = tooling / "docs/conf.py"
            text = conf.read_text()
            tags = ([info["tag"]] if rehearsal else [
                tag for tag in git("tag", "--list", "*-scylla").splitlines()
                if re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:\.[0-9]+)?-scylla", tag)
            ])
            tags.sort(key=lambda tag: tuple(map(int, tag[:-7].split("."))))
            for name, value in {"TAGS": tags, "LATEST_VERSION": tags[-1]}.items():
                text = release.replace_once(
                    text, r"^" + name + r" = (?:\[\n[\s\S]*?^\]|[^\n]+)$",
                    lambda match, name=name, value=value: name + " = " + repr(value),
                )
            if rehearsal:
                text = release.replace_once(text, r"^BRANCHES = .+$",
                                            lambda match: "BRANCHES = []")
            conf.write_text(text)
            subprocess.run(["make", "-C", str(tooling / "docs"), "multiversion"],
                           check=True, timeout=3600)
            subprocess.run(["make", "-C", str(tooling / "docs"), "redirects"],
                           check=True, timeout=120)
            built = tooling / "docs/_build/dirhtml"
            require((built / "stable/index.html").is_file(),
                    "Documentation is missing its stable index.")
            require((built / (info["tag"] if tags[-1] != info["tag"] else "stable")
                     / "index.html").is_file(), "Candidate documentation was not built.")
            shutil.copytree(built, destination)
            write(destination / "release-docs.json", {
                "version": info["version"], "source_tree": info["tree"],
                "tooling": queue["docs_tooling"], "tags": tags,
            })
        finally:
            git("worktree", "remove", "--force", str(tooling))
            git("tag", "--delete", info["tag"])


def validate(candidate, builds, docs, destination, rehearsal):
    repository(rehearsal)
    info = checkout_candidate(candidate)
    queue = read(candidate / "queue.json")
    require(queue["rehearsal"] == rehearsal, "Validation mode differs.")
    require(validate_metadata(Path.cwd()) == info["version"],
            "Prepared metadata changed.")
    expected = ({"source-dist", "wheels-rehearsal-linux"} if rehearsal
                else release.BUILD_ARTIFACTS)
    require({path.name for path in builds.iterdir()} == expected,
            "Required platform artifacts are missing.")
    destination.mkdir(parents=True, exist_ok=False)
    shutil.copytree(candidate, destination, dirs_exist_ok=True)
    packages = destination / "packages"
    packages.mkdir()
    for folder in builds.iterdir():
        distributions = list(folder.iterdir())
        require(distributions, "Build artifact is empty.")
        for path in distributions:
            require(path.is_file() and not path.is_symlink()
                    and path.name.endswith(".tar.gz" if folder.name == "source-dist" else ".whl")
                    and not (packages / path.name).exists(),
                    "Unexpected or duplicate package artifact.")
            shutil.copyfile(path, packages / path.name)
    hashes = release.package_hashes(packages, info["version"])
    docs_info = read(docs / "release-docs.json")
    require(docs_info["source_tree"] == info["tree"]
            and docs_info["tooling"] == queue["docs_tooling"]
            and docs_info["version"] == info["version"]
            and (docs / "stable/index.html").is_file(),
            "Documentation belongs to another candidate or tooling revision.")
    with zipfile.ZipFile(destination / "docs.zip", "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(files(docs)):
            archive.write(docs / path, path)
    write(destination / "validation.json", {
        "schema": SCHEMA, "packages": hashes,
        "payloads": files(destination), "build_artifacts": sorted(expected),
        "docs_files": files(docs),
    })


def verify_validation(directory):
    validation = read(directory / "validation.json")
    actual = files(directory)
    actual.pop("validation.json")
    require(validation["schema"] == SCHEMA and actual == validation["payloads"],
            "Validated payload changed or is incomplete.")
    queue = read(directory / "queue.json")
    require(queue["schema"] == SCHEMA, "Unknown queue manifest schema.")
    require(release.package_hashes(directory / "packages", queue["version"])
            == validation["packages"], "Validated packages differ.")
    return queue, validation


@contextmanager
def signer(rehearsal, public=None):
    """Production fingerprints cannot be overridden by workflow inputs."""
    if not rehearsal:
        yield
        return
    repository(True)
    previous = signing.PRIMARY, signing.SIGNING, signing.PUBLIC_KEY
    original_env = dict(os.environ)
    with tempfile.TemporaryDirectory(prefix="rehearsal-signing-") as temporary:
        home = Path(temporary)
        home.chmod(0o700)
        environment = {**os.environ, "GNUPGHOME": str(home)}
        def gpg(*args, payload=None):
            result = subprocess.run(
                ["gpg", "--no-options", "--homedir", str(home), "--batch",
                 "--pinentry-mode", "loopback", "--passphrase-fd", "0", *args],
                input=payload, capture_output=True, text=True, timeout=60,
            )
            require(result.returncode == 0, "Disposable signing operation failed.")
            return result.stdout
        try:
            if public is None:
                password = secrets.token_urlsafe(24)
                gpg("--quick-generate-key",
                    "ScyllaDB Publisher <publish.code@scylladb.com>",
                    "ed25519", "cert", "1y", payload=password + "\n")
                primary = next(line.split(":")[9] for line in
                               gpg("--with-colons", "--list-keys").splitlines()
                               if line.startswith("fpr:"))
                gpg("--quick-add-key", primary, "ed25519", "sign", "1y",
                    payload=password + "\n")
                public = home / "public.asc"
                public.write_text(gpg("--armor", "--export", primary))
                os.environ["RELEASE_GPG_PRIVATE_KEY"] = gpg(
                    "--armor", "--export-secret-subkeys", primary,
                    payload=password + "\n")
                os.environ["RELEASE_GPG_PASSPHRASE"] = password
            fingerprints = [line.split(":")[9] for line in
                            gpg("--with-colons", "--show-keys", str(public)).splitlines()
                            if line.startswith("fpr:")]
            require(len(fingerprints) == 2, "Disposable certificate is invalid.")
            signing.PRIMARY, signing.SIGNING = fingerprints
            signing.PUBLIC_KEY = public
            yield
        finally:
            signing.PRIMARY, signing.SIGNING, signing.PUBLIC_KEY = previous
            os.environ.clear()
            os.environ.update(original_env)
            subprocess.run(["gpgconf", "--homedir", str(home), "--kill", "gpg-agent"],
                           env=environment, capture_output=True, timeout=60)


def seal(validated, destination, rehearsal):
    repo = repository(rehearsal)
    queue, validation = verify_validation(validated)
    require(queue["repository"] == repo and queue["rehearsal"] == rehearsal
            and queue["producer_run"] == os.environ["GITHUB_RUN_ID"]
            and queue["producer_sha"] == os.environ["GITHUB_SHA"],
            "Validation was not produced by this queue run.")
    info = read(validated / "candidate.json")
    checkout_candidate(validated)
    require(git("rev-parse", "HEAD^{tree}") == queue["tree"]
            and git("show", "-s", "--format=%P", "HEAD").split()
            == [queue["producer_sha"], queue["head"]]
            and info["baseline"] == queue["producer_sha"]
            and info["candidate"] == queue["candidate"]
            and info["version"] == queue["version"]
            and info["tag"] == queue["tag"],
            "Validated tree differs from the retained bundle.")
    message = release_message(queue)
    shutil.copytree(validated, destination)
    with signer(rehearsal), signing.signing_session() as environment:
        environment.update({
            "GIT_AUTHOR_NAME": "ScyllaDB Publisher",
            "GIT_AUTHOR_EMAIL": "publish.code@scylladb.com",
            "GIT_COMMITTER_NAME": "ScyllaDB Publisher",
            "GIT_COMMITTER_EMAIL": "publish.code@scylladb.com",
        })
        commit = release.git(
            "commit-tree", "-S" + signing.SIGNING + "!", queue["tree"],
            "-p", info["baseline"], "-p", queue["head"],
            payload=message,
            env=environment,
        )
        git("update-ref", release.SIGNED_REF, commit)
        release.git("tag", "-s", queue["tag"], commit, "-m",
                    f"Release {queue['version']}", env=environment)
        git("bundle", "create", str(destination / "signed.bundle"),
            release.SIGNED_REF, "refs/tags/" + queue["tag"])
        shutil.copyfile(signing.PUBLIC_KEY, destination / "publisher.asc")
        payload_paths = list(files(destination))
        require(len({Path(name).name for name in payload_paths}) == len(payload_paths),
                "Release asset filenames must be unique before merging.")
        (destination / "SHA256SUMS").write_text("".join(
            f"{value}  {Path(name).name}\n" for name, value in files(destination).items()
        ))
        state = {
            **queue, "commit": commit,
            "tag_object": git("rev-parse", "refs/tags/" + queue["tag"]),
            "packages": validation["packages"], "payloads": files(destination),
            "primary": signing.PRIMARY, "signing": signing.SIGNING,
        }
        write(destination / "release.json", state)
        signed_files = [destination / "release.json", destination / "signed.bundle",
                        destination / "SHA256SUMS"]
        signed_files += sorted((destination / "packages").iterdir())
        signing.sign_files(signed_files, environment)
    verify_checkpoint(destination, rehearsal)
    output(commit=commit)


def verify_checkpoint(directory, rehearsal, commit=None):
    repo = repository(rehearsal)
    state = read(directory / "release.json")
    require(state["schema"] == SCHEMA and state["repository"] == repo
            and state["rehearsal"] == rehearsal,
            "Signed checkpoint has another repository or mode.")
    require(commit is None or state["commit"] == commit,
            "Checkpoint belongs to another release commit.")
    payloads = state["payloads"]
    actual = files(directory)
    signed_names = {"release.json", "signed.bundle", "SHA256SUMS"}
    signed_names |= {"packages/" + name for name in state["packages"]}
    expected = set(payloads) | {"release.json"} | {name + ".asc" for name in signed_names}
    require(set(actual) == expected
            and all(actual[name] == value for name, value in payloads.items()),
            "Signed checkpoint payload changed or is incomplete.")
    # The release.json signature authenticates the complete payload inventory.
    with signer(rehearsal, directory / "publisher.asc"):
        require(state["primary"] == signing.PRIMARY and state["signing"] == signing.SIGNING,
                "Unexpected release signing certificate.")
        require(rehearsal or (directory / "publisher.asc").read_bytes()
                == signing.PUBLIC_KEY.read_bytes(), "Production certificate changed.")
        with signing.public_environment() as environment:
            for name in sorted(signed_names):
                signing.verify_status(signing.gpg(
                    "--status-fd", "1", "--verify", directory / (name + ".asc"),
                    directory / name, env=environment,
                ))
        git("bundle", "verify", str(directory / "signed.bundle"))
        git("fetch", str(directory / "signed.bundle"),
            release.SIGNED_REF + ":" + release.SIGNED_REF,
            "refs/tags/" + state["tag"] + ":refs/tags/" + state["tag"])
        require(git("rev-parse", release.SIGNED_REF) == state["commit"]
                and git("rev-parse", state["commit"] + "^{tree}") == state["tree"]
                and git("show", "-s", "--format=%P", state["commit"]).split()
                == [state["producer_sha"], state["head"]],
                "Signed commit differs from the validated merge.")
        require(git("rev-parse", "refs/tags/" + state["tag"]) == state["tag_object"],
                "Release tag object differs.")
        require(git("show", "-s", "--format=%an%n%ae%n%cn%n%ce", state["commit"])
                == "ScyllaDB Publisher\npublish.code@scylladb.com\n"
                   "ScyllaDB Publisher\npublish.code@scylladb.com",
                "Release author or committer differs from the publisher.")
        signing.verify_commit(state["commit"])
        signing.verify_tag(state["tag"], state["commit"])
    return state


def producer(directory, rehearsal, artifact_id, producer_run, commit):
    state = verify_checkpoint(directory, rehearsal, commit)
    repo = repository(rehearsal)
    require(state["producer_run"] == str(producer_run), "Producer run differs.")
    for attempt in range(40):
        workflow = api(f"repos/{repo}/actions/runs/{producer_run}")
        if workflow["status"] == "completed":
            break
        time.sleep(3)
    require(workflow["head_sha"] == state["producer_sha"]
            and workflow["path"] == ".github/workflows/release-queue.yml"
            and workflow["event"] == "workflow_dispatch"
            and workflow["conclusion"] == "success",
            "Producer queue workflow did not complete successfully.")
    artifact = api(f"repos/{repo}/actions/artifacts/{artifact_id}")
    require(artifact["name"] == "release-signed" and not artifact["expired"]
            and str(artifact["workflow_run"]["id"]) == str(producer_run),
            "Artifact ID does not belong to the signed queue checkpoint.")
    require(os.environ["GITHUB_SHA"] == commit, "Publisher must run on the release commit.")
    return state


def restore_signed(destination, rehearsal):
    repo = repository(rehearsal)
    artifacts = api(f"repos/{repo}/actions/runs/{os.environ['GITHUB_RUN_ID']}/artifacts?per_page=100")
    found = [item for item in artifacts["artifacts"] if item["name"] == "release-signed"]
    require(len(found) <= 1, "Signed queue checkpoint is ambiguous.")
    if not found:
        current = git("ls-remote", "origin", os.environ["GITHUB_REF"]).split()
        require(current and current[0] == os.environ["GITHUB_SHA"],
                "Target advanced without a recoverable signed checkpoint.")
        output(restored="false")
        return
    require(not found[0]["expired"], "Signed checkpoint expired; do not re-sign.")
    run("gh", "run", "download", os.environ["GITHUB_RUN_ID"], "--repo", repo,
        "--name", "release-signed", "--dir", str(destination))
    state = verify_checkpoint(destination, rehearsal)
    require(state["producer_run"] == os.environ["GITHUB_RUN_ID"]
            and state["producer_sha"] == os.environ["GITHUB_SHA"],
            "Retained checkpoint belongs to another queue.")
    output(restored="true", artifact=found[0]["id"], commit=state["commit"])


def restore_fake(store):
    repo = repository(True)
    artifacts = api(f"repos/{repo}/actions/runs/{os.environ['GITHUB_RUN_ID']}/artifacts?per_page=100")
    found = [item for item in artifacts["artifacts"]
             if re.fullmatch(r"rehearsal-pypi-state-[0-9]+", item["name"])]
    if found:
        latest = max(found, key=lambda item: int(item["name"].rsplit("-", 1)[1]))
        require(not latest["expired"], "Fake publication state expired.")
        run("gh", "run", "download", os.environ["GITHUB_RUN_ID"], "--repo", repo,
            "--name", latest["name"], "--dir", str(store))


def authenticated_push(repo, *refs):
    release.git(
        "-c", "credential.helper=", "-c",
        "credential.helper=!gh auth git-credential", "push", "--atomic",
        "https://github.com/" + repo + ".git", *refs,
    )


def land(directory, rehearsal):
    state = verify_checkpoint(directory, rehearsal)
    require(state["producer_run"] == os.environ["GITHUB_RUN_ID"],
            "Finalizer can land only its own retained queue run.")
    repo = repository(rehearsal)
    remote = git("ls-remote", "origin", state["target_ref"]).split()
    require(remote and remote[0] in (state["producer_sha"], state["commit"]),
            "Target branch differs; rerun queue validation, never force push.")
    # Release policy intentionally uses the publisher's branch-rules bypass
    # without checking PR reviews, code-owner or last-push approvals. CI checks
    # the PR head and merged tree; configured release-environment approval
    # still gates this finalizer.
    authenticated_push(repo, state["commit"] + ":" + state["target_ref"])
    require(git("ls-remote", "origin", state["target_ref"]).split()[0] == state["commit"],
            "Final branch did not preserve the signed commit.")
    output(commit=state["commit"])


def publish_tag(directory, rehearsal):
    state = verify_checkpoint(directory, rehearsal)
    repo = repository(rehearsal)
    existing = git("ls-remote", "origin", "refs/tags/" + state["tag"]).split()
    require(not existing or existing[0] == state["tag_object"],
            "Existing release tag differs; never replace it.")
    authenticated_push(repo, "refs/tags/" + state["tag"] + ":refs/tags/" + state["tag"])


def publication_ref(directory, rehearsal):
    """Create a never-updated dispatch tag from this queue's signed checkpoint."""
    state = verify_checkpoint(directory, rehearsal)
    require(state["producer_run"] == os.environ["GITHUB_RUN_ID"]
            and state["producer_sha"] == os.environ["GITHUB_SHA"],
            "Publication ref belongs to another queue run.")
    name = "release-publish-" + state["version"] + "-" + state["producer_run"]
    ref = "refs/tags/" + name
    existing = git("ls-remote", "origin", ref).split()
    require(not existing or existing[0] == state["commit"],
            "Publication ref differs; never replace it.")
    authenticated_push(repository(rehearsal), state["commit"] + ":" + ref)
    require(git("ls-remote", "origin", ref).split()[0] == state["commit"],
            "Publication ref did not preserve the signed commit.")
    output(ref=name)


def fake_pypi(directory, store, fail_after=0):
    state = verify_checkpoint(directory, True)
    store.mkdir(parents=True, exist_ok=True)
    record = store / "pypi.json"
    uploaded = read(record) if record.exists() else {}
    count = 0
    for name, expected in sorted(state["packages"].items()):
        if name in uploaded:
            require(uploaded[name] == expected
                    and digest(store / name) == expected,
                    "Fake PyPI contains conflicting immutable bytes.")
            continue
        shutil.copyfile(directory / "packages" / name, store / name)
        uploaded[name] = expected
        write(record, uploaded)
        count += 1
        if fail_after and count == fail_after:
            raise release.Invalid("Injected transient failure after a partial PyPI upload.")
    require(uploaded == state["packages"], "Fake PyPI publication is incomplete.")


def fake_docs(directory, store):
    state = verify_checkpoint(directory, True)
    store.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(directory / "docs.zip", store / "docs.zip")
    write(store / "deployment.json", {
        "commit": state["commit"], "tree": state["tree"],
        "tooling": state["docs_tooling"], "sha256": digest(store / "docs.zip"),
    })


def publish_github(directory, rehearsal):
    state = verify_checkpoint(directory, rehearsal)
    release.REPOSITORY = repository(rehearsal)
    release.github_release(directory, state)


def pending_pypi(directory, destination):
    state = verify_checkpoint(directory, False)
    missing = release.missing_packages(state["packages"], release.pypi(state["version"]))
    destination.mkdir(parents=True, exist_ok=False)
    for name in missing:
        shutil.copyfile(directory / "packages" / name, destination / name)
    output(missing=str(bool(missing)).lower())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=[
        "pr", "pr-candidate", "request-preflight", "wait-preflight", "preflight", "plan", "checkout", "docs", "validate", "seal", "verify",
        "producer", "restore-signed", "restore-fake", "land", "tag", "fake-pypi",
        "fake-docs", "github", "pending-pypi", "verify-pypi", "publication-ref",
    ])
    parser.add_argument("--rehearsal", action="store_true")
    parser.add_argument("--pr", type=int)
    parser.add_argument("--version")
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--builds", type=Path)
    parser.add_argument("--docs", type=Path)
    parser.add_argument("--input", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--store", type=Path)
    parser.add_argument("--artifact-id")
    parser.add_argument("--producer-run")
    parser.add_argument("--commit")
    parser.add_argument("--fail-after", type=int, default=0)
    args = parser.parse_args()
    if args.action == "pr":
        print("Prepared release:", validate_metadata(Path.cwd()))
    elif args.action == "pr-candidate":
        pr_candidate(args.output)
    elif args.action == "request-preflight":
        request_preflight(args.version, args.rehearsal, args.output)
    elif args.action == "wait-preflight":
        wait_preflight(args.input, args.rehearsal)
    elif args.action == "preflight":
        preflight(args.version, args.rehearsal)
    elif args.action == "plan":
        plan(args.output, args.pr, args.rehearsal)
    elif args.action == "checkout":
        checkout_candidate(args.input)
    elif args.action == "docs":
        build_docs(args.candidate, args.output, args.rehearsal)
    elif args.action == "validate":
        validate(args.candidate, args.builds, args.docs, args.output, args.rehearsal)
    elif args.action == "seal":
        seal(args.input, args.output, args.rehearsal)
    elif args.action == "verify":
        verify_checkpoint(args.input, args.rehearsal, args.commit)
    elif args.action == "producer":
        producer(args.input, args.rehearsal, args.artifact_id, args.producer_run, args.commit)
    elif args.action == "restore-signed":
        restore_signed(args.output, args.rehearsal)
    elif args.action == "restore-fake":
        require(args.rehearsal, "Fake state requires rehearsal mode.")
        restore_fake(args.store)
    elif args.action == "land":
        land(args.input, args.rehearsal)
    elif args.action == "tag":
        publish_tag(args.input, args.rehearsal)
    elif args.action == "publication-ref":
        publication_ref(args.input, args.rehearsal)
    elif args.action == "fake-pypi":
        require(args.rehearsal, "Fake publishing requires rehearsal mode.")
        fake_pypi(args.input, args.store, args.fail_after)
    elif args.action == "fake-docs":
        require(args.rehearsal, "Fake publishing requires rehearsal mode.")
        fake_docs(args.input, args.store)
    elif args.action == "github":
        publish_github(args.input, args.rehearsal)
    elif args.action == "pending-pypi":
        pending_pypi(args.input, args.output)
    elif args.action == "verify-pypi":
        state = verify_checkpoint(args.input, False)
        release.verify_pypi(state)


if __name__ == "__main__":
    main()
