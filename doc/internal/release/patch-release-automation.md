# Patch Release Automation

Patch releases (`vX.Y.Z` with `Z > 0`) are moving from `vitess-releaser` to the
[`Release` workflow](../../../.github/workflows/release.yml). The workflow lives on `main` and releases
any supported release branch. RC and GA releases keep using `vitess-releaser`.

This document describes the target process and what is in place today.

## Status

| Part | State |
|---|---|
| Dry run: plan, release commits, packages, `vitess/lite` image, Java build | in place |
| Weekly scheduled dry run of every supported branch | in place, needs the `RELEASE_BRANCHES` repository variable |
| Approval gate, push of the commits and tags, GitHub release, Docker Hub check, Maven Central, milestones, Slack | not built yet |

Until the publishing half lands, patch releases still follow [How to Release](./how-to-release.md).

## Running a dry run

```
gh workflow run release.yml -f release_branch=release-23.0
```

The run pushes and publishes nothing and uses no secrets. Its summary shows:

- the version, derived from `go/vt/servenv/version.go` on the branch (`X.Y.Z-SNAPSHOT` releases `X.Y.Z`);
- the pull requests in the release;
- open issues and pull requests labelled `Release Blocker: release-X.0`, which fail the run;
- the release notes;
- the release commit and the back-to-dev commit, with their hashes and diffs;
- the packages and their checksums.

The release commits, the release notes and the packages are attached to the run as artifacts.

Pass `-f sha=<commit>` to require that the branch tip is still the commit you looked at.

The same steps run locally and read-only against the real repository:

```
RELEASE_BRANCH=release-23.0 OUT_DIR=/tmp/plan REMOTE=origin tools/release/plan.sh
```

## Rules of the process

**The commits on the branch decide what a release contains.** The changelog lists the pull requests
behind the commits between the previous tag and the released commit. The milestone is not consulted. A
pull request with a wrong or missing milestone is still in the release notes, and the run summary lists
the differences. After a release, the workflow sets the milestone of every released pull request.

**A release is cut from one pinned commit.** The workflow records the tip of the release branch when
it starts. The final push only succeeds if the branch still points at that commit. Patch releases have
no code freeze: a pull request merged during a run makes the push fail, and the release is started again.

**Everything is built before anything is visible.** The packages, the `vitess/lite` image and the Java
artifacts are built from the release commit and smoke-tested before the commit is pushed. The packages
that get published are the ones built in that step.

**The release commits are made by the workflow, not through pull requests.** The release commit holds
the release notes, the changelog, the version in `version.go` and the Java poms, and the image tags in
the examples. The back-to-dev commit moves the version to the next `-SNAPSHOT`. Each commit may only
touch an allowlist of paths. Both carry the committer date of the commit they are built on, so the
same plan always produces the same two commit hashes, and a dry run shows the hashes a release
would push.

**One push is the point of no return.** The release commit, the back-to-dev commit and the tags
`vX.Y.Z` and `v0.X.Z` are pushed atomically by the `vitess-bot` App.

**Publishing steps check before they act.** A tag, a published release, an image tag or a Maven
version that already exists is verified and never rewritten, so re-running the failed jobs of a run is
the way to recover.

## Jobs

| Job | What it does | State |
|---|---|---|
| `plan` | Pins the branch tip, derives the version, lists the pull requests since the previous tag, checks release blockers. | in place |
| `prepare` | Builds the release commit and the back-to-dev commit into a git bundle. | in place |
| `build-packages` | Builds the tar.gz, deb and rpm packages with `tools/make-release-packages.sh`, checksums them and checks `vtgate --version`. | in place |
| `build-image` | Builds `vitess/lite` without pushing it and checks `vtgate --version`. | in place |
| `build-java` | Runs `mvn verify -P release` without signing. | in place |
| `approve` | Waits for a release-team member to approve the `release` environment. | planned |
| `publish-git` | Creates the next milestone, then pushes the two commits and the two tags atomically. | planned |
| `publish-github` | Creates a draft release, uploads the packages, checks the assets, publishes the release. | planned |
| `publish-images` | Waits for the Docker image build that the tag starts and checks that every expected tag exists. | planned |
| `publish-java` | Deploys the Java client to Maven Central. Runs for every patch release. | planned |
| `chores` | Sets and closes milestones, opens or updates the changelog pull request against `main`, posts to Slack. | planned |

The release tree does not get its own CI run. It differs from the pinned commit only in version
strings, the changelog and example image tags.

## What it replaces

| `vitess-releaser` for a patch release | Workflow |
|---|---|
| Code Freeze pull request and the unfreeze commit | the pinned commit and the conditional push |
| Release pull request and back-to-dev pull request | two commits pushed by the workflow |
| Tracking issue | the workflow run |
| Changelog from the milestone | changelog from the commits on the branch |
| Release notes pull request against `main` for each release | one pull request that is updated until it is merged |
| Tags pushed and Java deployed from a release manager's machine | CI jobs |
| Manual checks of Docker Hub and the release assets | verification jobs |

## Repository settings

Needed for the dry run:

- Repository variable `RELEASE_BRANCHES`: the supported release branches, space separated, for example
  `release-23.0 release-24.0`. Without it the weekly schedule does nothing.

Needed for publishing:

- The `vitess-bot` App as a bypass actor on the release-branch rulesets (pull request, status checks,
  restrict updates) and for creating tags in `protect-release-tags`.
- A `release` environment restricted to `main` with the release team as required reviewers.
- A `maven-central` environment with the Central Portal token and a project GPG key.

## Scripts

The workflow is a thin wrapper around the scripts in `tools/release`:

- `plan.sh` and `prepare.sh` do what the jobs of the same name do. `plan.sh` only reads.
- `build-packages.sh` wraps `tools/make-release-packages.sh`.
- `lib.sh` holds the shared helpers, and `selftest.sh` tests them. The static checks run the self-test
  and `shellcheck` when the release tooling changes.

The release notes are rendered by `go/tools/release-notes` from `main` with `--pull-requests`, which
takes the list of pull requests from a file instead of a milestone.
