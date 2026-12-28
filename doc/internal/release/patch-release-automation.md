# Patch Release Automation

Patch releases (`vX.Y.Z` with `Z > 0`) are moving from `vitess-releaser` to two workflows on `main`
that serve every supported release branch: the [`Release` workflow](../../../.github/workflows/release.yml)
cuts a release from one commit and pushes it after approval, and the [`Publish` workflow](../../../.github/workflows/publish.yml)
publishes a release from its tag. RC and GA releases keep using `vitess-releaser`.

This document describes the target process and what is in place today.

## Status

| Part | State |
|---|---|
| Dry run: plan, release commits, packages, `vitess/lite` image, Java build | in place |
| Weekly scheduled dry run of every supported branch | in place |
| Release run: a dry run plus the approval gate and the push of the commits and tags | in place |
| `publish.yml`: GitHub release with the packages | in place |
| `publish.yml`: Java client on Maven Central | in place |
| `publish.yml`: Docker Hub check, milestones, release notes on `main`, Slack | not built yet |

Until the publishing half lands, patch releases still follow [How to Release](./how-to-release.md).

## Running a dry run

```
gh workflow run release.yml -f release_branch=release-23.0
```

The run pushes and publishes nothing and uses no secrets. Its summary shows:

- the version, derived from `go/vt/servenv/version.go` on the branch (`X.Y.Z-SNAPSHOT` releases `X.Y.Z`);
- the pull requests in the release;
- open issues and pull requests labelled `Release Blocker: release-X.0`, which fail the run;
- commits on the branch that did not come from a pull request, which fail the run (see below);
- the release notes;
- the release commit and the back-to-dev commit, with their hashes and diffs;
- the packages and their checksums.

The release notes start with `changelog/X.0/X.Y.Z/summary.md` when the branch has one at the planned
commit, so merge that file through a pull request before dispatching the release run.

The release commits and the release notes are attached to the run as artifacts. The packages are not:
the published ones are built again from the tag.

Pass `-f sha=<commit>` to require that the branch tip is still the commit you looked at.

The same steps run locally and read-only against the real repository:

```
RELEASE_BRANCH=release-23.0 OUT_DIR=/tmp/plan REMOTE=origin tools/release/plan.sh
```

## Rules of the process

**The commits on the branch decide what a release contains.** The changelog lists the pull requests
merged as the commits between the previous tag and the released commit. The milestone is not consulted.
A pull request with a wrong or missing milestone is still in the release notes, and the run summary lists
the differences. After a release, the workflow sets the milestone of every released pull request. A pull
request counts for a commit only if the commit is its merge commit: for commits outside the default
branch, GitHub also lists pull requests that are merely based on the commit, such as an open backport,
and it misses some merged ones, so the plan also checks the pull request named by the `(#N)` at the
end of the commit subject.

**Every commit in a release comes from a pull request.** A commit pushed to the release branch without
one would ship with no changelog entry, so the plan fails and lists it. Check the commit, then dispatch
again with `-f accept_commits=<full hash>`: the commit ships and the run summary lists it. The one
exception is the back-to-dev commit of the previous release, which the workflow pushes itself; the
plan recognises it by its parent (the previous release commit), its subject and a diff that is exactly
the version bump, and skips it. If GitHub had not yet linked a just-merged pull request to its commit,
run the plan again instead.

**A release is cut from one commit.** A run pins the tip of the release branch when it starts (or
takes a `sha` input that must be the tip), and its push only succeeds if the branch still points at
it. Patch releases have no code freeze: a pull request merged while a release run builds or waits for
approval makes the push fail without pushing anything, and the next release run releases the new tip.

**A release run is a dry run plus a gated push.** `-f release=true` runs the same jobs as a dry run and
then `verify` and `push`. What gets pushed is exactly what the run built and smoke-tested; nothing is
carried over from another run. The weekly dry runs are an early warning, not release candidates:
release branches move most weekdays. Within the run, the commits travel as a git bundle artifact, which
any job of the run could replace, so `verify` checks the bundle against the commit hashes `prepare`
reported as job outputs, and checks that outside `changelog/` each commit changes nothing but version
strings and example image tags (`version.go` and the poms are code). It renders the diff the approver
reads from that checked bundle.

**One approved push is the point of no return.** The `push` job waits for a release-team member other
than the person who dispatched the run to approve the `release` environment. The approver sees the
run's own commits and their diff. If the job is rejected, or not approved within 30 days, it
fails and nothing is pushed. When approved, it checks again that the branch still points at the
commit, that no release blocker appeared and that the tags do not exist, then pushes the release
commit, the back-to-dev commit and the tags `vX.Y.Z` and `v0.X.Z` atomically with the release App,
and dispatches `publish.yml`. Of two release runs waiting for the same release, only the first one
approved pushes.

**The release commits are made by the workflow, not through pull requests.** The release commit holds
the release notes, the changelog, the version in `version.go` and the Java poms, and the image tags in
the examples. The back-to-dev commit moves the version to the next `-SNAPSHOT`. Each commit may only
touch an allowlist of paths. The release tree does not get its own CI run: it differs from the pinned
commit only in version strings, the changelog and example image tags.

**Publishing works from the tag alone.** `publish.yml` runs on `main` with the tag as its only input.
Only the release App can create release tags, and nobody else can move or delete them, so the tag is
the authorisation and publishing needs no approval of its own. Until RC and GA releases move to the
workflow too, the maintainers can still create and change release tags by hand (see the settings below). Every step checks before it acts: a GitHub
release, an image tag or a Maven version that already exists is verified and never rewritten.
Dispatching `publish.yml` again is the way to finish or repair a release, also days later; it runs the
current code of `main`, so a bug in a publish step is fixed there first.

**Everything published is built from the tag.** The packages are built and smoke-tested again by
`publish.yml`, from the same commit the release run built them from. The Docker images come from the
release branch's tag-triggered `docker_build_images.yml`, as before, and the Java client from
`mvn deploy` on the tag. Never create the GitHub release by hand as published: that starts
`create_release.yml`.

## Jobs

`release.yml`:

| Job | What it does | State |
|---|---|---|
| `plan` | Pins the commit, derives the version, lists the pull requests since the previous tag, checks release blockers and commits without a pull request. | in place |
| `prepare` | Makes the release commit and the back-to-dev commit. | in place |
| `build-packages` | Builds the tar.gz, deb and rpm packages with `tools/make-release-packages.sh`, checksums them and checks `vtgate --version`. | in place |
| `build-image` | Builds `vitess/lite` without pushing it and checks `vtgate --version`. | in place |
| `build-java` | Runs the release profile's `deploy` without signing or uploading, and checks that the Central bundle it builds holds every artifact, so a bundle that cannot be built is found before the tag is pushed. | in place |
| `verify` | Checks the bundle against `prepare`'s commit hashes and that it changes only versions outside `changelog/`, and that the release commit is what `publish.yml` will require of the tag: `version.go` reads the version, and its changelog and release notes exist; renders the diff to approve. | in place |
| `push` | Release run: waits for approval (environment `release`), re-checks release blockers, the branch tip and the tag, pushes both tags (`vX.Y.Z`, `v0.X.Z`) and the back-to-dev commit atomically by their hashes, dispatches `publish.yml`. Re-run after a push that succeeded, it pushes nothing again and dispatches `publish.yml`. Next: create the next milestone. | in place, partly |

`publish.yml`, input `tag`:

| Job | What it does | State |
|---|---|---|
| `verify` | Checks that the tag is a patch tag `vX.0.Z` whose Go module tag `v0.X.Z` points to the same commit, on `release-X.0`, with a matching `version.go` and release notes. Fails unless dispatched from `main`. | in place |
| `github` | Builds the packages from the tag, smoke-tests them, creates or finds the draft release, uploads the packages and `SHA256SUMS`, checks the assets' digests, publishes. It becomes the latest release if, by the tags just before publishing, it is the newest patch of the highest major with a GA. A published release is never changed: its assets are checked against its own `SHA256SUMS`, and a missing or changed one stops the job, since packages built again would not match it. | in place |
| `images` | Waits for the Docker image build that the tag starts (dispatches one if the tag has none, re-runs a failed one), checks `--version` of `vitess/lite` and `vitess/vttestserver` and that every other image tag exists. | planned |
| `java` | Runs once `github` has published the release. Asks the Central Portal whether the version is published; a failed lookup stops the job. If not, checks that `MAVEN_GPG_KEY` is a subkey of the project's signing key, builds and signs the Java client from the tag, without uploading and without the Central Portal token, checks that the bundle holds every artifact and that every signature verifies against its file with that one subkey, then uploads that bundle through the Central Portal API and waits until it is published; if so, only checks; if only partly, stops. Names the signing key and the deployment in the summary. Only `vitessio/vitess` uploads: elsewhere the bundle is built, signed and checked, never uploaded. Runs for every patch release. | in place |
| `chores` | Sets and closes milestones, rebuilds the rolling changelog pull request against `main`, posts to Slack. One release at a time. | planned |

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

The dry run needs no settings. The weekly schedule runs only in `vitessio/vitess`, for the release
branches listed in `release.yml`'s `schedule` job: add `release-X.0` there once vX.0.0 is out, and remove
it at its end of life (see [How to Release](./how-to-release.md#release) and the
[End-of-Life Process](./eol-process.md)).

Needed for the dry run in a fork that rehearses the workflow:

- Repository variable `RELEASE_UPSTREAM` set to `vitessio/vitess`, so the plan looks up pull requests,
  milestones and release blockers there. The fork needs the release branch and the previous tag.

Needed for the release run and publishing:

- A release App, the GitHub App `vitess-releaser` (not the tool of that name), with only the Contents
  permission (read and write), installed on this repository only. Rulesets let an App bypass them by
  identity, not by key, and the key of `vitess-bot` is available to many workflows, including
  `pull_request_target` ones. Without the Workflows permission, a release commit that changes a
  workflow cannot be pushed.
- The release-branch patterns in rulesets of their own, separate from `main`'s
  (`require-pull-request-release`, `restrict-updates-release`), with the release App as bypass actor.
  The App is also a bypass actor of each supported branch's `require-status-checks-release-X.0` and of
  `protect-release-tags`. Add the App to a release branch's status checks ruleset with its GA release,
  and remove it at its end of life.
  The maintainers stay bypass actors of `protect-release-tags` while RC and GA releases are still
  tagged by hand with the `vitess-releaser` tool; then the App becomes its only bypass actor.
- A `release` environment restricted to `main`, holding the release App's client ID (environment variable
  `RELEASE_APP_CLIENT_ID`) and key (environment secret `RELEASE_APP_PRIVATE_KEY`), with the maintainers as
  required reviewers, "prevent self-review" on and administrator bypass off.
- Repository variable `RELEASE_BOT` set to the release App's bot account, `vitess-releaser[bot]`: the
  release commits are authored by it, and the `push` job refuses to push them with another App.
- A `maven-central` environment restricted to `main`, holding the Central Portal user token (secrets
  `CENTRAL_USERNAME` and `CENTRAL_PASSWORD`) and the project's signing key (secrets `MAVEN_GPG_KEY`,
  ASCII-armored, and `MAVEN_GPG_PASSPHRASE`). Maven signs with the key from the environment, without
  `gpg-agent`. The key is `Vitess Release <cncf-vitess-maintainers@lists.cncf.io>`, fingerprint
  `68C5 5A94 EF6A 8FE5 1730  13BA 1C51 B26E 1699 368B`, an RSA 4096 key that only certifies; the
  environment holds only its RSA 4096 signing subkey (`gpg --export-secret-subkeys SUBKEY!`), so a leaked
  secret is fixed by revoking the subkey and adding another, under the same fingerprint.
  `publish-java.sh` pins that fingerprint: it builds nothing unless `MAVEN_GPG_KEY` is a subkey of it, and
  uploads nothing unless every signature verifies with that subkey. The master key,
  its passphrase and its revocation certificate are kept offline by the maintainers. The key is RSA rather
  than Ed25519 because no post-quantum OpenPGP signature is usable yet with GnuPG, Maven and Central, and
  RSA 4096 should hold out longest against a quantum computer; replace it with an RFC 9980 key once they
  support one. Maven gets no Central Portal token and never uploads; the job uploads the checked bundle and
  waits until the deployment is published, for at most an hour. Past that the job fails, and the
  deployment may still be published: dispatch `publish.yml` again only once the
  [Central Portal](https://central.sonatype.com/publishing/deployments) shows it published or failed,
  and the job only checks it or uploads it again.

## Scripts

The workflow is a thin wrapper around the scripts in `tools/release`:

- `plan.sh`, `prepare.sh`, `verify.sh` and `push.sh` do what the `release.yml` jobs of the same name
  do. Only `push.sh` writes outside the run.
- `check-tag.sh`, `publish-github.sh` and `publish-java.sh` do what the `verify`, `github` and `java` jobs
  of `publish.yml` do.
- `build-packages.sh` wraps `tools/make-release-packages.sh`, and `build-java.sh` builds the unsigned Central
  bundle for `build-java`.
- `lib.sh` holds the shared helpers, and `selftest.sh` tests them. The static checks run the self-test
  and `shellcheck` when the release tooling changes.

The release notes are rendered by `go/tools/release-notes` from `main` with `--pull-requests`, which
takes the list of pull requests from a file instead of a milestone.
