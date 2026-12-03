# Fork release rehearsal: 2026-12-03

Implementation branch: `dkropachev/python-driver:ci/staged-release`.
Prepared release PR: https://github.com/dkropachev/python-driver/pull/8,
targeting isolated branch `branch-release-rehearsal`, version `99.0.1`.
The fork's `master` branch was not updated.

## Passed locally

- Release helper unit tests: 91 passed, including real protected OpenPGP signing,
  signature/tamper checks, failed-producer and foreign-artifact rejection,
  validation dependency gates, and checkpoint recovery without a private key.
- Documentation catalog and release metadata tests: 21 passed.
- Actionlint on all changed workflows.
- Real wheel and source distribution build; strict Twine validation of both.
- Install/import of the wheel from outside the source checkout.
- Real multiversion documentation build for the candidate before any remote tag
  exists, using pinned tooling and a temporary local tag.
- Full local handoff using those actual distributions and HTML: validation,
  protected disposable signing, signed bundle verification, a deliberately
  interrupted fake PyPI upload, successful resume, and fake docs deployment.
  All signed payloads and signatures remained byte-identical across retries.
- Real Git pushes to an isolated local bare repository: repeated merge/tag
  publication preserved the exact signed commit and tag object.
- GitHub release-note generation preflight on the fork, without creating a
  draft or tag.

Local full-build receipt:

```text
signed commit  6ccf261b702e9074c2697cfad882690dd0a6f550
tree           8f2b68204bb9e74075fda8d6a6992d15420e5aa4
tag object     29b040af3700f76cb3a768369ee8f2b0eebef8c4
HTML zip SHA256 f9745e3c8504596510118a94545a53673919181b31052fa03f2dd06c41ebd044
wheel SHA256    828a39446370b50bfee307877ea1dc942fb1a29090456fcb25686fbe465c6b13
sdist SHA256    40147fb6fe36a5c9ca938606b0105e442b6cf023796d77306aa155685dbabd89
```

The receipt and signed payloads are retained locally under
`/tmp/python-driver-staged-e2e-v2/`. This is local test evidence, not a successful
GitHub Actions producer run or a published release.

## GitHub-hosted execution blocked

GitHub refuses workflow dispatch with HTTP 422:
`Actions has been disabled for this repository.`
The repository permissions endpoint reports `enabled: true`, and the workflow
is `active`. Setting repository permissions to enabled and enabling the workflow
through the API did not resolve the rejection. Creating PR #8 also produced no
workflow runs. The fork's Actions page must be checked for an enable banner or
GitHub-side restriction before hosted testing can continue.

No PyPI upload, `gh-pages` push, upstream change, remote release tag, or GitHub
release was made during these tests. The fork's release immutability setting
was enabled for the intended GitHub publication rehearsal. Its default branch
was temporarily set to the isolated test base to register workflows, then
restored to `master`.

## Resume hosted testing

1. Re-enable fork workflows at https://github.com/dkropachev/python-driver/actions.
2. Update `branch-release-rehearsal` to `ci/staged-release`. Temporarily make it
   the fork's default branch so the new workflow files can be dispatched.
3. Reopen PR #8 or update its head to trigger **Release PR validation**. Confirm
   its exact head has a successful check.
4. Dispatch `release-queue.yml` on `branch-release-rehearsal` with
   `release-pr=8`, `rehearsal=true`, and `inject-upload-failure=true`.
5. Confirm the queue lands its retained signed SHA and starts publication at
   that SHA. Expect the first fake PyPI attempt to fail after one file.
6. Rerun failed publication jobs. Verify original artifact ID, commit, tag
   object and signatures are unchanged, both fake PyPI hashes match, and the
   fake docs receipt records the same source tree and archive hash.
7. Confirm the fork GitHub release is immutable and its assets match the signed
   checkpoint. Restore the fork's original default branch `master`.

Production PyPI authentication, real docs deployment, five-platform wheel
builds and cluster matrices have not been exercised by this bounded fork test.
