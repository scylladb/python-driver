# Releases through GitHub's merge queue

Prepare a `release/` pull request against `master` or `branch-MAJOR.MINOR.x`,
then add it to GitHub's merge queue. The queue validates its exact prospective
source tree; publication starts automatically after GitHub lands that tree.
There is no manual publication dispatch in the permanent release pipeline.

1. Land driver changes, release notes and tooling through ordinary reviewed PRs.
   Prepare the version, dated changelog, documentation version list and
   installation example together with `release.prepare_metadata()`. Release PRs
   may change only regular files `cassandra/__init__.py`, `CHANGELOG.rst`,
   `docs/conf.py` and `docs/installation.rst`. Python changes must be literal
   version metadata, and document changes must match the preparation tool.
   For example, after landing the release notes, prepare the next patch with:

   ```sh
   uv run python - 3.29.15 2026-12-09 <<'PY'
   from pathlib import Path
   import sys
   sys.path.insert(0, 'scripts/release')
   import release
   release.prepare_metadata(Path.cwd(), sys.argv[1], sys.argv[2])
   PY
   ```
2. **Release PR** checks metadata, all wheel platforms, the external integration
   matrix, docs and publisher credential preflight before queue entry.
3. **Release queue** handles only `merge_group: checks_requested`. The separate
   **PR checks** workflow runs the strict docs build and documentation tooling
   tests for every PR. Its required **Release queue validation** status passes
   only when those checks succeed, before queue entry, without displaying the
   queue jobs in PR runs.
   A package version change identifies a release candidate. It validates the metadata-only diff
   against the merge group's base and requires successful **Release PR
   validation** on its exact source PR head. The source PR must produce the
   same merge tree as the single queue entry. It exports GitHub's actual head,
   and builds the five wheel platforms, source distribution, four Scylla targets
   with protocols 3 and 4, documentation and release helper tests. Validation
   runs without release credentials. Its `release-validated` artifact retains
   the source, distributions, docs and complete hash inventory for 90 days.
   **Release queue validation** is the required gate. Ordinary PRs and merge
   groups without a version change pass this release-specific gate without
   publishing. The same required gate also requires full coverage for every queue
   entry and Linux x86_64/ARM64 wheel tests for ordinary entries. Release entries
   satisfy wheel testing through their five-platform package validation.
4. **Release publication** starts from the successful queue workflow's
   `workflow_run` event. Trusted default-branch helpers verify the exact upstream
   producer run, event, workflow path, source SHA, artifact inventory and bundle.
   They wait for the target branch's first-parent history to contain the exact
   tested tree after the recorded base. The handoff job has a 30-minute timeout,
   including artifact verification, Git operations and retry delays. This supports GitHub's
   rebase merge changing the commit SHA. Removed or unlanded queue entries do
   not publish. Publication never moves a source branch or writes queue refs.
   If the tree has not landed before polling ends, the handoff fails visibly.
   Rerun its failed jobs in the original run if the tree lands later.
5. After landing, the publisher creates a signed release commit with the same
   tested tree and the landed commit as its only parent. This additional commit
   is reachable through the signed `VERSION-scylla` tag; it does not move the
   target branch. The publisher signs the tag, distributions, checksum manifest
   and release manifest, then retains the immutable `release-signed` checkpoint
   before publication. The manifest binds the queue run and SHA, actual landed
   commit, publisher run, exact source tree and every payload hash.
6. Separate jobs publish the retained tag, upload missing PyPI files with OIDC
   and attestations, verify all PyPI hashes, publish an immutable GitHub release,
   and deploy the retained version documentation. These jobs do not build or
   sign again. Documentation deployment changes only the version directory and
   shares the `docs-pages` lock. A final master docs run refreshes shared aliases,
   menus and redirects.

Queue validation cancels older runs on the same ref. Publication and docs use
non-cancelling locks because cancelling during an upload can leave a partial
release. The publication lock serializes releases across maintained branches.

## Configuration

For each maintained branch, enable GitHub's native merge queue with one build
entry and one merge entry at a time, rebase merges, and require the GitHub Actions
check **Release queue validation** (app ID `15368`). Set the check response
timeout to 360 minutes; the audit requires at least 240 minutes to cover the
candidate job, 180-minute integration matrix and final validation. Deploy the
workflows before requiring the
check. Keep the existing pull-request protection and all repository admins'
Always bypass. Administrators can bypass merging rules; publication still needs
successful native queue validation and an exact landed-tree match.

Configure the PyPI trusted publisher for project **scylla-driver**:

| Field | Value |
| --- | --- |
| Owner | `scylladb` |
| Repository | `python-driver` |
| Workflow filename | `release-publish.yml` |
| Environment | `release` |

The `release` environment must allow the default branch, where `workflow_run`
runs, and trusted maintenance branches for preflight. Do not allow queue refs
access to that environment. Keep `GPG_PRIVATE_KEY`, `GPG_PASSPHRASE` and
`PUBLISHER_TOKEN` there, with no required reviewers or wait timer. Enable
immutable GitHub releases.

`PUBLISHER_TOKEN` needs Contents write for signed tags and GitHub releases. PyPI
uses GitHub OIDC (`id-token: write`), not that token. GitHub's normal token reads
workflow artifacts and blockers and updates docs. Runtime publication does not
query repository Administration settings or require an organization team.
An administrator can separately audit configuration without changing settings:

```sh
python3 scripts/release/check_settings.py --branch master --branch branch-3.29.x
```

Keep the scoped **Trusted pull request bookkeeping** Actions policy from
`scripts/release/bookkeeping-policy.json`. It allows only the release-note
labeler and Jira sync workflows to use their required events. The classifier
is called by the native merge queue and requires `merge_group`, `workflow_call`
and `workflow_dispatch`; Jira sync still requires `pull_request_target`.
Update the existing policy before enabling queue classification, or its failure
will block the required queue check. Create the policy once,
or update the existing matching policy ID; do not create duplicate policies:

```sh
gh api --method POST repos/scylladb/python-driver/actions/policies \
  --input scripts/release/bookkeeping-policy.json
# For an existing policy, use --method PUT and append /POLICY_ID instead.
```

`release-queue.yml` calls **Classify release notes** with label-write permissions
confined to that job. Its required validation gate waits for classification,
including recovery of labels for PRs merged in the last 30 days. Manual dispatch
of `label-release-notes.yml` remains available for recovery and older backfills.
Queue runs load `.github/labeler.yml` from the immutable queue base commit;
manual runs use the workflow commit. A dependent job checks the completed
classifier's identity and all its annotations. Warnings, including a skipped
PR after a failed fetch, prevent queue validation from succeeding.
The same workflow changes must be backported to each maintained release branch.

The optional credential preflight is dispatchable in `release-publish.yml` with
`preflight-only: true`, `rehearsal: false` and the prepared `version`; it cannot
enter publication. PR validation dispatches
trusted base code and retains its request ID. Preflight checks signing, an
authenticated Git push dry run and PyPI's OIDC exchange, then discards the PyPI
credential without uploading files.

Temporary `release-publish-*` dispatch tags are no longer created. Existing
legacy dispatch tags must retain their update/deletion protections.

## Recovery

Use **Re-run failed jobs** on the original publication run. Existing PyPI
filenames must have exactly the retained hashes; only missing files are uploaded.
A matching tag is reused, GitHub draft assets resume, and docs remain gated on
verified PyPI and immutable GitHub publication.

The signing job runs retryable landing, blocker and version checks in a
separate step before the signing boundary. A failed prerequisite can be retried
after its cause is fixed; a started signing step without a checkpoint still
requires inspection.

The signed checkpoint is never overwritten. Retrying the signing path restores
that checkpoint and verifies its signatures, producer, publisher and landed
history instead of signing again. If signing started but its immutable checkpoint
was not retained, or the checkpoint expired, stop and inspect the original
signing attempt and remote publication state. Do not regenerate signatures,
overwrite PyPI files, move a tag, or force push a release branch.

Use a separate clean clone for each checkpoint verification. Verification
fetches its signed history into a local `release-signed` ref; different releases
need not descend from that ref.

```sh
gh run download PUBLISHER_RUN_ID --repo scylladb/python-driver \
  --name release-signed --dir /safe/location/release-signed
GITHUB_REPOSITORY=scylladb/python-driver python3 scripts/release/stages.py \
  verify-checkpoint --input /safe/location/release-signed
```

Verification needs only the repository's public certificate and retained bundle.
The manifest records the exact queue source and the landed commit; the target
branch may have advanced normally since publication.

## Legacy 3.29.14 recovery

The manual `release.yml` and `publish-manually.yml` workflows are removed after
3.29.14 publication. Remove the temporary PyPI trusted publisher for `release.yml`;
keep the permanent `release-publish.yml` registration.

Legacy manual checkpoints use artifact `release-state` and
`release.py verify --state DIRECTORY`, with
`GITHUB_REPOSITORY=scylladb/python-driver`, `GITHUB_SHA` and `GITHUB_RUN_ID` set
to the baseline and run ID recorded in that checkpoint. Retry their original
run with its retained artifacts; do not feed legacy checkpoints to the native
queue publisher. Legacy publication may advance the source branch; inspect its recorded baseline
and current history before retrying an old run.

## Local validation

```sh
uv run pytest scripts/release tests/unit/test_release_helpers.py
go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.7 \
  -ignore 'unexpected key "queue" for "concurrency" section' \
  .github/workflows/release-queue.yml .github/workflows/release-publish.yml
```

Local tests use disposable Git repositories and protected GPG keys. Hosted CI
runs the complete platform and cluster matrices.
