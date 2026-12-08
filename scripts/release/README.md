# Staged release flow

See [PR #1317](https://github.com/scylladb/python-driver/pull/1317) for hosted
rehearsal evidence. Recovery procedures are documented below.

The new entry points are `release-pr.yml`, `release-queue.yml`, and
`release-publish.yml`. The older `release.yml` is retained during migration;
use only one release entry point for a version. Do not enable production staged
publication until its publisher registration and branch bypass are configured.

The main `stages.py` commands name the action they perform:

| Command | Action |
| --- | --- |
| `validate-pr` | Check prepared metadata and the release PR's merged diff. |
| `prepare-candidate` | Create the prospective merge commit for queue validation. |
| `validate-artifacts` | Check and collect the candidate packages and documentation. |
| `sign-release` | Sign the validated commit, tag and retained artifacts. |
| `merge-validated-release` | Fast-forward the target branch to that signed commit. |
| `verify-producer` | Check the signed checkpoint and its successful queue run before publication. |

1. Prepare a `release/` PR against `master` or the maintenance branch. Commit
   the version, dated changelog, documentation version metadata, and installation
   example together. `release.prepare_metadata()` can prepare those files.
   PR validation and the queue reject changes outside `cassandra/__init__.py`,
   `CHANGELOG.rst`, `docs/conf.py`, and `docs/installation.rst`, including file
   additions, deletions, renames, symlinks and executable-mode changes. The guard compares
   the final merge tree with its baseline, checks Python content, and permits
   only generated changelog and installation-document changes. Land release
   notes, tooling or
   driver changes through the normal reviewed PR process first.
   **Release PR validation** checks the merged diff, metadata, helper tests,
   package metadata, real documentation build, and publisher dry runs. On upstream
   it also runs the existing complete wheel and external integration matrices.
2. Dispatch **Release queue** on that PR's base branch with `release-pr` set
   to its number. The queue checks the successful PR check on the exact head,
   creates the prospective merge tree, and repeats validation against that tree.
   Builds and docs run without publication credentials. Documentation uses pinned
   master tooling (dependencies, Sphinx configuration and templates) and a local
   provisional tag, so no pushed tag is needed to build it. Pages and imported
   driver source come from the candidate release branch, including maintenance
   releases. Documentation selects the newest eight major/minor release lines.
   All patches are shown for the newest two lines; each older line shows only
   its latest patch. The candidate participates in that selection, including
   maintenance releases. Older maintenance versions still build and retain
   their version URLs without appearing in the menu.
   Candidate helper tests run on a separate runner from validation inventory
   creation, so they cannot rewrite the retained inventory before upload.
3. At the end of the queue, the finalizer creates a publisher-signed merge
   commit with exactly the tested tree and both original parents. It retains
   the signed bundle, packages, HTML archive, signatures and signed manifest as
   `release-signed` **before** moving the target branch. A fast-forward push
   lands that exact signed SHA. No GitHub squash/rebase/merge operation follows
   it. This publisher-controlled queue replaces the native GitHub merge queue
   for release PRs; its publisher needs the documented ruleset bypass.
   The signed commit message includes the package/version, release date, tag,
   release PR, target branch, and that version's complete changelog notes.
   Notes come from the validated candidate's Git tree, retaining their section
   headings and issue references and excluding previous releases.
4. The queue creates a lightweight `release-publish-VERSION-QUEUE_RUN_ID` tag
   pointing to the landed signed commit and dispatches **Release publication**
   on that tag. This dispatch tag is separate from the signed `VERSION-scylla`
   release tag; it is never moved or replaced, including on recovery. The
   publisher verifies the successful queue run, exact artifact ID, source tree,
   signatures, and commit identity. Separate jobs push the retained tag,
   upload missing PyPI files, publish the immutable GitHub release, and deploy
   the retained docs. They do not rebuild or sign again. Release documentation
   is retained under its version tag directory, such as `3.29.14-scylla/`.
   Deployment updates only that directory on the current `gh-pages` tree;
   other versions, `stable/`, branch docs, redirects and shared site files stay
   unchanged. Shared aliases and redirects remain the master docs publisher's
   responsibility. Both publishers share the `docs-pages` deployment lock and
   queue pending deployments instead of replacing them.
   After the version deployment succeeds, publication dispatches `docs-pages.yml`
   on master to refresh `stable/`, version menus and redirects separately.

Publisher preflight runs from trusted base-branch code in `release-publish.yml`.
Its public checks run outside the release environment; only the credential probe
uses the same workflow filename and environment as publication. PR CI dispatches
it and retains its run identity in `release-preflight-request`; a separate
`publisher-ready` job waits for completion. The queue repeats this process.
Caller reruns reuse the same request for the same source, base and version.
It checks the existing tag/version, version order, blockers, protected signing
subkey and passphrase, and an authenticated Git push dry run. In production it
also exchanges GitHub OIDC credentials for a short-lived PyPI credential, then
immediately discards it without uploading. This follows PyPI's documented
[token exchange](https://docs.pypi.org/trusted-publishers/using-a-publisher/#the-manual-way).
The real upload uses the pinned PyPA publishing action with attestations.

Configure a trusted publisher for project `scylla-driver`, owner `scylladb`,
repository `python-driver`, workflow **`release-publish.yml`**, environment
**`release`**. Keep `GPG_PRIVATE_KEY`, `GPG_PASSPHRASE`, and `PUBLISHER_TOKEN` in
that environment. Configure **no required reviewers**, wait timer, or approval
protection rules: credential jobs run automatically after their dependencies pass.
Keep the deployment branch/tag restrictions. Allow each maintained release branch
in its deployment branch policies, plus
the **tag** policy `release-publish-*` for publication. Create two active tag
rulesets matching `refs/tags/release-publish-*`:

- Restrict creations, with an **Always** bypass for the repository **Admin**
  role and organization administrators.
- Restrict updates and deletions, with no bypass actors, including the publisher.

The queue's `publication-ref` job uses `PUBLISHER_TOKEN` to create
the ref after verifying its signed checkpoint. Only actors explicitly authorized
by the creation ruleset may create a matching tag, including one pointing at
modified workflow code. `PUBLISHER_TOKEN` needs
Contents write, Issues read and Pull requests read, plus the relevant branch/tag
bypass permissions. An administrator account is not required by the publisher.
Keep the credential only in the protected `release`
environment, and protect every allowed release branch before granting it that
environment. This prevents untrusted tag revisions from accessing release
secrets or the PyPI trusted publisher; helper checks alone do not establish that
boundary. The publisher also requires a successful queue and the
original artifact ID, and its workflow SHA must equal the signed release SHA.
Configure these policies before enabling the staged flow in production.

Verify the live setup with an administrator credential after changing settings
and before enabling release automation:

```sh
python3 scripts/release/check_settings.py --branch master --branch branch-3.29.x
```

If a non-admin publisher has an additional Team or GitHub App creation bypass,
pass its numeric actor ID explicitly to the audit, for example
`--publisher-actor Team:123` or `--publisher-actor Integration:456`.
Repeat the option for each trusted actor. This option only audits existing
settings; it does not grant access or require a dedicated team. Administrator
bypass remains required, and update/deletion bypass remains forbidden.

Run this administrator audit separately from publication. Publisher preflight
checks signing, a Git push dry run and PyPI OIDC without reading repository
administration settings. Publication verifies the actual GitHub release's
immutable flag before deploying docs.

This read-only check covers environment branch and tag policies, signing-secret
names, branch protection, administrator bypass, publication-ref protection,
immutable releases and the Actions event policy for PR bookkeeping. It reports
all missing prerequisites together. Keep branch protection in place before
allowing a maintenance branch to use the release environment. Passing unit tests
or merging release code does not configure these repository settings.

GitHub blocks `pull_request_target` in public repositories unless an Actions
event policy explicitly allows it. The release-note labeler and Jira sync use
trusted default-branch workflows and never check out PR code. An administrator
can apply the policy scoped to those two workflows:

```sh
policy_ids=$(gh api --paginate repos/scylladb/python-driver/actions/policies \
  --jq '.policies[] | select(.name == "Trusted pull request bookkeeping") | .id')
case "$policy_ids" in
  '')
    gh api --method POST repos/scylladb/python-driver/actions/policies \
      --input scripts/release/bookkeeping-policy.json ;;
  *[!0-9]*)
    echo "Multiple matching policies; reconcile them before continuing." >&2
    exit 1 ;;
  *)
    gh api --method PUT "repos/scylladb/python-driver/actions/policies/$policy_ids" \
      --input scripts/release/bookkeeping-policy.json ;;
esac
```

Update an existing matching policy instead of creating duplicates. Keep the
workflow scope narrow; do not allow this event for arbitrary PR workflows.
All maintained release branches need these workflow/helper files and
`docs/_utils/deploy.sh`; master supplies the shared documentation build tooling.
The version deployment script runs from the release commit. Builds can target
any prepared release branch. On a named `branch-X.Y` or `branch-X.Y.x` target,
the release version must have the same major/minor line.
Legacy and staged publication share the `python-driver-release` concurrency
group, so their GitHub Latest updates cannot race. Pending publications queue
instead of replacing each other. Production landing and each tag, PyPI and
GitHub publication step recheck open `release-blocker` issues, including retries
after a delay. Before the first release-tag push and before uploading missing
packages, publication rechecks version order against current remote release
tags. It verifies an existing candidate tag against the retained signed tag
object. Retries of an existing tag or fully uploaded packages can finish
without repeating their respective ordering checks.

Only jobs that need the signing secrets, publisher credential or PyPI OIDC identity
reference `release`. Package collection, public preflight checks, checkpoint
recovery, PyPI staging, post-upload verification, fake uploads, docs and dispatch
run outside it. Credential jobs download immutable inputs and revalidate the
identities they act on. Signing performs a final checkpoint lookup on every
attempt before accessing the key; this also catches a checkpoint saved by a
previous failed attempt when the earlier recovery job was not rerun. Verification
and upload of the signed checkpoint remain with signing so subsequent failures
cannot cause a successful signer to run again.

The queue's `publish` job only dispatches the recorded publication ref and has no
release environment. PyPI staging retains only missing packages as an immutable
artifact; the production `pypi` job downloads that exact artifact ID and invokes
the publishing action, with OIDC and attestations. Immediately before uploading,
it rechecks the signed checkpoint, existing PyPI hashes, blockers and version
order. The action may skip existing files only after that check, so retrying a
partial upload works even when the earlier staging job is not rerun. Public
verification then checks the complete expected file set. If no files are missing,
this credential job is skipped and public verification still runs. Rehearsal uploads
run in a separate job without production credentials or OIDC.

## Fork rehearsal

On any maintainer's fork, pass `rehearsal=true` (the default). This mode is
rejected on upstream; production mode is rejected on forks. PyPI and docs
publishing write GitHub Actions artifacts only. They never upload to PyPI or
push `gh-pages`. Package and documentation builds are real. To bound rehearsal
cost, it builds a portable Linux wheel and sdist with an install/import check;
it does not run the five-platform or cluster integration matrices. Production
requires all of those matrix results and artifacts.

The fork uses a disposable protected Ed25519 signing subkey with the publisher's
name/email. This exercises real OpenPGP commit/tag/artifact verification without
copying production credentials into the fork. Its certificate is not the
registered production certificate and GitHub need not show its signature as
Verified. Production verification keeps the pinned production fingerprints.
Fork PyPI authorization is simulated; GitHub releases and tags are real fork
objects. Enable and verify release immutability with an administrator credential
before testing the fork; its normal `GITHUB_TOKEN` cannot read that admin-only
setting. Fork publication verifies the actual release's immutable flag.
Production uses the same separation between the settings audit and publication.

Set `inject-upload-failure=true` to fail the first publication attempt after one
fake PyPI file is stored. Rerun the failed publication jobs. The next attempt
restores `rehearsal-pypi-state-N`, verifies the stored file hashes, and uploads
only missing files. Inspect `rehearsal-docs-deployment-N` for the HTML archive
and the receipt recording its release commit/tree/tooling and SHA-256.

## Recovery

Rerun **failed jobs** on the original queue/publication run. A queue finalizer
rerun restores its already uploaded signed checkpoint before requesting signing
credentials. A publication rerun always downloads the original artifact ID and
retains the original commit, tag object, signatures and bytes. Conflicting
remote bytes are rejected. Never rerun all queue jobs after its PR has merged;
that is a new candidate validation and deliberately rejects the closed PR.

Preflight requires no deployment approval. The separate wait job can wait for
330 minutes without repeating builds while the dispatched run is queued or
running. If that wait expires, let the same preflight finish and rerun only the
caller's failed jobs. The retained request makes the wait resumable. If the
preflight itself failed, fix its settings and rerun its failed jobs first, then
rerun the caller's wait job.

If tag creation fails, rerun the queue's failed `publication-ref` job and its
dependent `publish` job. Tag creation reuses/creates its original publication tag
even if the target branch has advanced. If only dispatch fails, rerun `publish`;
it uses the successful tag job's recorded ref without release credentials.
**The queue must conclude successfully before any publication can pass handoff.** A manual dispatch cannot bypass a failed queue. After the queue
succeeds, manual publication recovery may dispatch `release-publish.yml` on
`release-publish-VERSION-QUEUE_RUN_ID` with the original `producer-run`,
`artifact-id`, and `release-commit`; never select the current branch tip.
Set `rehearsal=false` on upstream, or `true` on the test fork.
Retain the signed artifact
before its 90-day expiry. Expired or missing evidence is an explicit recovery
failure, not permission to rebuild or re-sign the same release.

Local verification:

```sh
python3 -m unittest discover -s scripts/release -p 'test_*.py' -v
actionlint -ignore 'unexpected key "queue" for "concurrency" section' .github/workflows/release-pr.yml .github/workflows/release-queue.yml .github/workflows/release-publish.yml
```

The narrow ignore covers GitHub's supported `concurrency.queue` setting, which
the pinned actionlint version does not recognize. Other syntax checks still run.

The following documents the legacy entry point retained for migration.

# Legacy Python driver releases

Dispatch **Release ScyllaDB Python Driver** (`release.yml`) on `master` or a
maintenance branch matching `branch-**` with an explicit
canonical stable `X.Y.Z` version. The package remains `scylla-driver`; the signed
annotated tag is `X.Y.Z-scylla`. The package stays at the released version after
publication. The selected branch must contain the release workflow and helpers.
Prereleases and historical republishing are outside this workflow.

The selected branch supplies the launch commit (`github.sha`). Preparation pins
the candidate commit and tree; builds, signing, verification and recovery use
those recorded objects without resolving the branch again. Publication uses
the original run's `GITHUB_REF` only to check protection and push the release
commit and tag atomically. A maintenance release never updates `master`.
Maintenance versions must increase within their major/minor line, even when a
newer line has already been released. An existing tag or PyPI version remains a
conflict on every branch.

Set `release-version` to the version you intend to publish. There is no automatic
patch increment. If the package already has that version, preparation verifies
the dated changelog section, empty `Unreleased` section, docs version metadata and
installation example, and preserves all files and the original release date.
Incomplete prepared metadata is rejected. If the requested version is higher
than the source version, preparation updates the metadata as described below.

## Validation and credential access

The launch SHA and preparation date are recorded once in `release-candidate`.
Preparation updates the package version, promotes changelog entries to a dated
release section, keeps an empty `Unreleased` heading, updates the documentation
version metadata, and updates the installation output example. A Git
bundle exports the candidate commit and tree to every builder.

The existing five-platform wheel builder retains its interpreter coverage and
runs its full configured wheel tests. Every platform artifact and the source
distribution must be present; all distribution names and archive metadata must
match the requested version. Twine checks package metadata. The integration
matrix checks out `python-driver-matrix` explicitly at
`dcb16da4c0c7f87e64fcc7751e3214343f6fc3b2`, loads the candidate bundle locally,
and runs protocols 3 and 4 against `LATEST`, `PRIOR`, `LTS-LATEST` and `LTS-PRIOR`.
A local candidate tag selects the runner's version-specific patches; it is never
pushed. The copied alias-resolution steps must be updated with the runner pin.

`skip-tests` skips project wheel tests. Release helper tests always run, and the
external matrix has its own `skip-integration-matrix` input. Open issues carrying
`release-blocker` are checked across every page before validation and immediately
before publication. Releases are serialized without cancelling an active run.

Preparation, builds, project and matrix tests, metadata checks, recovery,
package staging, public verification and downstream docs run without the
`release` environment. Only signing, publisher authorization, PyPI upload and
GitHub publication use that environment, with no approval gate. Helpers from the
launch SHA sign the exact tested tree as
`ScyllaDB Publisher <publish.code@scylladb.com>`, with:

- Primary certificate: `786703A4F7AC1E986C7CFB2318ED6CC7EBE7C5F9`
- Signing subkey: `7C0A5E8366A579484D1D352C2EC9B987C56EF1CA`

The private export must contain only the protected signing subkey. The primary
secret, other fingerprints, an unprotected export and an incorrect passphrase
are rejected. Dedicated temporary keyrings and agents are cleaned on failure
and handled cancellation. Only the signing step receives signing credentials;
builds receive none. Credential jobs parse archives and Git objects without
importing the driver or running candidate build code.

Public-only verification checks the commit, annotated tag, distributions and
checksum signatures. `release-state` retains the exact packages, signatures,
public certificate, signed Git bundle, candidate baseline and publication
identity **before any upload**. Its signed manifest covers all retained payloads.
Artifacts are retained for 90 days; archive a copy before expiry when recovery
may be needed.

## Publication

The top-level `release.yml` job uses PyPI OIDC with attestations enabled. Before
upload, it verifies signatures, release blockers, the remote baseline/tag and
existing PyPI file hashes. It stages
only missing packages for upload, then checks that PyPI exposes exactly the
expected filenames and SHA-256 hashes. It pushes the retained signed commit and
tag atomically using the protected publisher credential, without force.
Before staging missing packages, it rechecks current remote release tags using
the same version-order rule as preparation. A retained run with all packages
already uploaded can finish without repeating that ordering check.

Before dispatch, classify and verify merged PR labels as described in
[CONTRIBUTING.rst](../../CONTRIBUTING.rst#github-releases-and-release-notes).
Generated notes exclude `omit-from-release-notes`; publication does not wait for
classification automatically.

GitHub publication creates a draft with generated notes and asset-verification
instructions, attaches all packages, signatures, checksums,
state, signed bundle and public certificate, verifies asset digests, then
publishes. Only after the release's immutable flag and remote tag identity are
verified, the release workflow dispatches `docs-pages.yml` on `master` with
the published `release-tag`. This also builds an out-of-window maintenance
version without adding it to the menu. The docs
publisher uses master's tooling and configuration, and reads released content
from Git tags. A maintenance release does not need to merge its source into
master for its documentation to be published. The release workflow checks that
dispatch succeeds; docs build and deployment run separately under **Docs / Publish**.
If that run fails, fix the docs tooling on master and rerun the docs workflow
there. Signed release commits contain the `Release-Publisher: true` trailer,
which suppresses automatic docs deployment until publication completes, regardless
of which administrator pushes them. Legacy pushes from `scylladb-publisher` also
remain suppressed. Other changes to master can still rebuild the site.
An older maintenance release keeps a newer GitHub release's Latest designation.
Docs publication discovers stable tags and selects the newest eight major/minor
release lines. The newest two lines include every patch; each older line includes
only its latest patch. For example, while 3.29 is the newest line, all 3.29.x and
3.28.x patches are shown, with one patch per earlier line. A new minor line moves
that window automatically. Four-part versions sort numerically within their
major/minor line. Prerelease and upstream tags are excluded.
Sphinx derives `smv_latest_version` and the `stable` alias from the highest
selected tag; releases do not maintain a separate latest-version value.
`TAGS` is generated at build time; releases do not maintain a tag list.
`DEPRECATED_VERSIONS` retains the explicit selection from master.
The generated list is used only for the build and is not committed or retained
on `gh-pages`. Deployments share a concurrency group to serialize updates.
Shared rebuilds replace aliases, menus and rebuilt version directories while
preserving unlisted release version URLs.
Merge the docs publisher and catalog changes into master before enabling
the dispatch job on release branches. Backport that job to each maintained
release branch; docs tooling updates then only need to land on master.

`dry-run` needs no environment approval. Its signing job uses `release-dry-run`,
which has no required reviewers and contains only
`GPG_PRIVATE_KEY` and `GPG_PASSPHRASE`. It uses the existing Python signing
certificate and has no publisher credential or OIDC permission. Real signing and
publication use separate credential jobs in `release`, with no required reviewers.
Both modes collect signing inputs and restore existing checkpoints outside the
credential job. The signer rechecks recovery immediately before using the key.

`dry-run` performs preparation, builds, tests, signing and public verification,
and retains the signed checkpoint. It stops before PyPI upload, Git pushes,
GitHub release creation and docs deployment. Run a full dry run after
this workflow reaches `master`, before the first real release. PyPI OIDC itself
is exercised by the first real upload.

## Cutover

Configured during this implementation:

- `release` environment: no required reviewers or wait timer, administrator bypass
  disabled, deployments restricted to branch `master`. Allow the other trusted
  release branches and protected publication-tag pattern as described above before
  production staged cutover. Removing approval preserves the existing deployment
  restrictions and environment secrets.
- `release-dry-run` environment: no required reviewers, deployments restricted
  to `master`, with only the two signing secrets and no publisher credential.
- Environment secrets `GPG_PRIVATE_KEY`, `GPG_PASSPHRASE`, and `PUBLISHER_TOKEN`.
  The existing `~/.repos-gpg/scylladb/python-driver/signing-private.asc` and
  passphrase were supplied through stdin; only `publisher.asc` is committed.
  The publisher credential needs write access and the applicable ruleset bypass.
- Python public certificate registered on `scylladb-publisher`.
- Repository release immutability enabled for future releases.

Required before the first real release:

1. Grant the repository **Admin** role and organization administrators an
   **Always** bypass on each selected release branch's pull request ruleset
   (`master` uses ruleset `3470144`) and the publication-ref creation ruleset.
   Keep pull request requirements and all other branch rules. Keep the separate
   publication-ref update/deletion ruleset without bypass actors. Set
   `PUBLISHER_TOKEN` to a credential with Contents write, Issues read, Pull
   requests read and authorization through the relevant branch/tag rules. No
   dedicated publisher team or organization-management token scope is required.
2. A PyPI project owner must register a GitHub trusted publisher for project
   **scylla-driver**, owner **scylladb**, repository **python-driver**, workflow
   **release-publish.yml**, environment **release**. See
   [PyPI registration](https://docs.pypi.org/trusted-publishers/adding-a-publisher/).
   No authenticated PyPI management connection was available during implementation.
3. Merge this PR and retire the previous PyPI publisher registrations for
   `build-push.yml` and any old manual upload workflows. Their workflows retain
   builds; the PyPI upload job is removed in this PR. Verify the actual registered
   list in PyPI rather than deleting unrelated publishers.
4. Dispatch a `dry-run` on `master` with both test skips disabled.
   Inspect the build, matrix and signing results before dispatching a real release.

Before allowing `branch-**` in either release environment, extend the ruleset
requiring reviewed pull requests to the same `branch-**` pattern and retain the
administrator Always bypass. Protect every matching branch, including new
ones, before granting it access to signing secrets. Then allow `branch-**` in the
selected deployment-branch policies for both `release` and `release-dry-run`.
Deployment wildcards do not match `/`. For a slash-containing branch such as
`branch-next/stable`, add its exact name to both environment policies and ensure
the reviewed-PR ruleset and publisher bypass also cover that exact branch.
Repeat this for each supported slash-containing branch before enabling releases.
Keep the deployment restrictions and secret separation; do not add reviewers.
Run a full dry run from the maintenance branch before its first real release.
These repository settings are separate from workflow files; merging a backport
does not change them.

For key rotation, update the public certificate and fingerprints together,
register the certificate on the publisher account, replace environment secrets,
and repeat the full dry run. Do not export or upload the primary secret.

## Reruns and manual recovery

Use **Re-run failed jobs** or **Re-run all jobs** on the original workflow run.
Do not dispatch a new run for the same published version. Preparation restores
that run's candidate and original date. If `release-state` already exists,
builds and signing are skipped and the retained bytes and signed history are
verified. The credential job rechecks this run's checkpoint even when only the
failed publication job is rerun and preparation still has its original outputs.
It downloads the same signed state and never re-signs it. An expected checkpoint
that disappears or cannot be read blocks the run instead of enabling signing.
Existing PyPI files must match the original hashes; only missing files are
uploaded. GitHub draft uploads resume at missing assets without regenerating
notes, including drafts not returned by the tag lookup. Already published
releases must be immutable and complete. Existing signatures are never replaced,
and existing tags are never moved.

A failure before the signed checkpoint is retained has no external publication;
rerunning may rebuild and sign. A checkpoint upload failure prevents publication.
Once the checkpoint exists, any mismatch, expiration or ambiguous state requires
manual investigation. Never delete the recovery artifact to force regeneration.

Download a checkpoint with:

```sh
gh run download RUN_ID --repo scylladb/python-driver \
  --name release-state --dir /safe/location/release-state
```

The signed `release.json` records the baseline SHA, run ID, candidate tree, signed
commit, tag object and package hashes. For local verification, check out the
**recorded baseline** in a fresh clone, use the helpers from that checkout, and
set `GITHUB_REPOSITORY=scylladb/python-driver`, `GITHUB_SHA` to the recorded
baseline and `GITHUB_RUN_ID` to the original run ID. For legacy master
checkpoints, also set `GITHUB_REF=refs/heads/master`; their original helpers
require it. Current helpers ignore `GITHUB_REF` during verification and do not
need the current branch tip.
Then run `python3 scripts/release/release.py verify --state /safe/location/release-state`.
No signing credentials are needed. Verification imports only the public key and
loads signed Git objects from the retained bundle.

If the push destination advances beyond both the original baseline and the
retained signed commit, publication cannot update it without overwriting history.
The retained release can still be verified. Pause release activity and
inspect the retained state, current Git history, PyPI filenames/hashes and GitHub
assets. Do not rebase, cherry-pick, amend or re-sign the retained release commit;
do not replace signatures, overwrite PyPI files, or move an existing tag. A
maintainer must decide an explicit history-recovery procedure or abandon that
version and release a new higher version. Any PyPI files already published remain
immutable evidence even if the release is abandoned. The workflow never repairs
branch history automatically.

If pushing fails after PyPI succeeds, fix the credential/ruleset or network issue
and rerun the original run while its baseline is still valid. If GitHub asset
upload fails, resume its draft. If immutability verification fails after GitHub
publication, investigate repository settings and release state before rerunning;
docs remain gated. Keep the original artifacts throughout recovery.

## Local checks

```sh
uv run pytest tests/unit/test_release_helpers.py
python3 -m unittest discover -s scripts/release -p 'test_*.py' -v
actionlint -ignore 'unexpected key "queue" for "concurrency" section' .github/workflows/release.yml .github/workflows/release-matrix.yml
```

The primary unit suite covers portable metadata and publication guards on the
supported wheel platforms. Release preparation also runs the complete dedicated
helper suite, including its disposable-key and cancellation checks.

Tests use disposable protected GPG keys and mocked remote services. They cover
metadata/version checks, blocker pagination, candidate identities, branch
movement, artifact completeness, signature verification and cleanup, partial
uploads, conflicting hashes, publication order and immutable release recovery.
Platform wheel builds and live Scylla integration run in GitHub Actions.
