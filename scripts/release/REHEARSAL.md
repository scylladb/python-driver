# Fork release rehearsal: 2026-12-03

The staged flow completed on `dkropachev/python-driver`, with fake PyPI and docs
publication. Upstream implementation:
[PR #1317](https://github.com/scylladb/python-driver/pull/1317).
Fork staging: [PR #9](https://github.com/dkropachev/python-driver/pull/9).
Prepared release [PR #8](https://github.com/dkropachev/python-driver/pull/8)
merged into isolated branch `branch-release-rehearsal`. The fork's original
`master` commit remains `3eb4e39777c06bb0ab49e13d4b2ca1bb0173f5f6`, and its default
branch was restored to `master` after testing.

## GitHub Actions results

- [Release PR validation](https://github.com/dkropachev/python-driver/actions/runs/47185190969)
  passed real package/docs builds, metadata checks, helper tests, actionlint and
  publisher preflight. Production platform and cluster matrices were skipped
  in fork rehearsal mode.
- [Release queue](https://github.com/dkropachev/python-driver/actions/runs/47187176015)
  passed candidate construction, real Linux wheel/sdist and docs builds, artifact
  inventory validation, strict Twine checks, **92 release helper tests**, signing,
  checkpoint retention, exact-commit merge, and publisher dispatch.
- [Release publication](https://github.com/dkropachev/python-driver/actions/runs/47187981070)
  passed on attempt 2. Attempt 1 deliberately failed after storing one fake
  PyPI file. Rerunning failed jobs restored that file and published the missing
  file using the original checkpoint. Handoff and tag jobs were reused.
- [GitHub release](https://github.com/dkropachev/python-driver/releases/tag/99.0.1-scylla)
  is published and immutable. All 16 asset hashes match the signed checkpoint.
  Tag and GitHub release publication were real fork operations.

The original signed artifact ID is **15766502344**, with digest
`sha256:c22d01d6632cc730b094a3a904bd6534dabd4606fe7ca20d1c2c5dfb187e0cec`.
Both publication attempts consumed that same artifact. No rebuild or re-signing
ran during the retry.

```text
signed commit  3a9996d109ccd19b601a5f02f8301dd94b66d930
tested tree    c20264b27d882454e9c1019649f53a43430c85ef
tag object     82f95d358de7ecfad9970f8fd1bcf1352c47610a
docs tooling   4f296c20ec1e661da9649fa1421f0f52596cd395
HTML zip SHA256 2f4f741a5e057d13f6ebc8ca1b6ab4dc20d7cc3876159ad281e1e8eb711318a4
wheel SHA256    1835b85d91949ce659cd39c9966a95f98a934b05df54c7c73ec9fdcd791fde47
sdist SHA256    187551ccab13f02415a63988c6957c30e739b9615843155e7449f0a7c7494df4
```

Independent verification downloaded the retained checkpoint and both fake PyPI
attempts, verified OpenPGP signatures in a fresh Git repository, compared the
remote branch/tag/commit parents/tree, checked all GitHub asset digests, and
compared the fake docs receipt/archive against the signed inventory. The first
fake PyPI snapshot contains one file; the second contains both expected hashes.
The publisher workflow's SHA equals the signed merge commit, which GitHub also
records as PR #8's merge commit.

Fork signing used a disposable protected Ed25519 subkey:

```text
primary 6740979C37C88EB80D2A3CBAB60A5599A84E15CE
signing A88770B95A99DC0A6B4FA0FFC004FD542F021C7F
```

Its OpenPGP signatures verify. GitHub reports `unknown_key` because this test
certificate is not registered to an account. Production retains the fixed
publisher certificate; production signing credentials were not copied into the
fork.

## Coverage and fixes

Hosted testing caught and fixed two queue errors: GitHub's implicit status gate
skipped finalization after intentionally skipped ancestor jobs, and the PR API
retained an old base SHA after the target branch advanced. Explicit status
guards and a current remote-ref baseline check now have regression coverage.
Fork preflight also avoids the admin-only immutability settings endpoint, which
`GITHUB_TOKEN` cannot read. Administrator setup verified/enabled that setting;
publication then verified the actual release's immutable flag. Production
preflight keeps its administrator-permission check.

Local checks also passed: 21 documentation catalog/metadata tests, strict Twine
validation, wheel installation/import outside the source checkout, real docs
builds before a remote tag exists, signature/tamper and producer ownership
checks, checkpoint recovery without private keys, and exact commit/tag
preservation through repeated pushes to a local bare Git repository.

PyPI and docs publication wrote only Actions artifacts. No real PyPI upload,
`gh-pages` push, or upstream repository change occurred. Production PyPI
credential exchange, real docs deployment, five-platform wheel builds and
cluster matrices remain outside this bounded fork rehearsal.

The fork initially blocked Actions despite enabled API settings. Its Actions
page required a separate re-enable action for the fork usage banner. Hosted
execution succeeded after that was cleared.

## Repeat testing

Use a new prepared version and PR against an isolated base containing these
workflows. Temporarily make that base the fork's default branch to register the
workflow files, enable release immutability with an administrator credential,
and dispatch `release-queue.yml` after its exact PR head passes validation.
Set `rehearsal=true` and `inject-upload-failure=true`; rerun failed publication
jobs after the deliberate first-attempt failure. Restore `master` as the default
branch afterward. The immutable `99.0.1-scylla` test release must not be replaced.
