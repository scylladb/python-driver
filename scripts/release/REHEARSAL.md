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

## Review recovery rehearsal: 2026-12-05

Implementation commit `1190ff37210e4355584b9f1fd4f51eee082316c0` was tested with
prepared release [PR #10](https://github.com/dkropachev/python-driver/pull/10)
against isolated fork branch `branch-review-rehearsal`. Release notes used a
plain paragraph to exercise preparation, revalidation and the signed merge
message without requiring a list marker.

- [Release PR run](https://github.com/dkropachev/python-driver/actions/runs/47522788058)
  completed on attempt 2. Attempt 1's caller was deliberately cancelled while
  [its preflight](https://github.com/dkropachev/python-driver/actions/runs/47522987844)
  waited for environment approval. After approving that original preflight,
  rerunning the caller's failed jobs resumed the retained request. There was
  exactly one matching preflight run, and the successful build job retained
  its original execution timestamps; packages and docs were not rebuilt.
- [Release queue](https://github.com/dkropachev/python-driver/actions/runs/47523202929)
  built real packages/docs, passed 104 release helper tests, signed and landed
  the tested merge, then deliberately failed its `publish` job. A temporary
  tag-creation restriction injected that failure. After removing that one
  restriction, the target branch was advanced to a new commit before rerunning
  only the failed dispatch job. The retry created
  `release-publish-99.0.2-47523202929` at the original signed commit and succeeded.
  Active rules still restrict updates and deletion of these publication tags,
  without bypass actors. The rehearsal environment allowed the release branch
  and `release-publish-*` tags.
- [Publication](https://github.com/dkropachev/python-driver/actions/runs/47523620651)
  ran at that original signed SHA, not the advanced branch tip. Attempt 1
  deliberately failed after storing one fake PyPI file. Attempt 2 restored
  that state, completed fake PyPI and docs publication, and published the real
  immutable [fork GitHub release](https://github.com/dkropachev/python-driver/releases/tag/99.0.2-scylla).

```text
signed commit       d8a073d0a36f86963959bc0523a36c085a2f3b71
tested tree         07d373e81a8cda2df4945f1da0bb0d07036ac273
signed tag object   c09e4df64a9e8d2980127de67b7c7a4414315a8f
advanced branch tip 6d3bf58922055286cab02de8adb6c8552d631e7a
signed artifact ID  15934585389
```

Independent verification in a fresh Git repository checked the checkpoint's
OpenPGP signatures, commit parents/tree and publisher identity, signed tag,
successful producer and artifact ownership, and all 16 GitHub asset hashes.
Both fake PyPI attempts and the docs receipt/archive matched the original
checkpoint. GitHub rejected a forced update of the protected publication tag,
which still resolves to the signed release SHA. As in the first rehearsal,
GitHub reports `unknown_key` for the disposable certificate; its signatures
verify locally.

The test used disposable fork signing and fake PyPI/docs publication. The
fork's default branch and rehearsal environment settings were restored afterward;
the publication tag protection remains active. Production settings were not
changed. Local validation passed 104 release helper tests, 22 focused
docs/metadata tests plus 18 subtests, and actionlint on all three staged workflows.
