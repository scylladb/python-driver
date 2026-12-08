# Releasing the Python driver

Follow the [release workflow guide](scripts/release/README.md) for configuration,
preparation, validation, publication and recovery. It is the canonical procedure.

Prepare a release PR with a new stable `X.Y.Z` version against `master` or its
maintenance branch, then add the PR to GitHub's native merge queue. **Release
queue** validates the exact prospective source tree without release credentials.
**Release publication** starts automatically after GitHub lands that tested tree.

The package is `scylla-driver`; the signed release tag is `X.Y.Z-scylla`. The
publisher retains a signed commit and tag with the landed tree and publishes
verified artifacts without moving the source branch. Manual dispatch in the
permanent publisher is limited to credential preflight and cannot publish.

Before queue entry, classify merged PRs using the
[release notes policy](CONTRIBUTING.rst#github-releases-and-release-notes).
For failed runs, follow the guide's rerun and immutable-checkpoint recovery
instructions.
