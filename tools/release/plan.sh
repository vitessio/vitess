#!/bin/bash

# Copyright 2026 The Vitess Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Plans a patch release: pins the commit, derives the version and lists the
# pull requests merged on the branch since the previous tag. It reads from
# git and the GitHub API and writes nothing anywhere but OUT_DIR, so it is
# safe to run locally against the real repository at any time.
#
# The commits on the branch decide what a release contains. The milestone is
# only compared against them for information; the release corrects it later.
#
# Environment:
#   RELEASE_BRANCH  required, release-X.0
#   OUT_DIR         required, receives plan.json, plan.md and pull-requests.json
#   SHA             optional, must be the current tip of RELEASE_BRANCH
#   REMOTE          git remote of the vitessio/vitess repository (origin)
#   REPO            GitHub repository (vitessio/vitess)
#
# Outputs (to $GITHUB_OUTPUT under Actions, echoed otherwise): version, tag,
# go_tag, next_version, base_sha, prev_tag, latest, summary_path, and empty,
# which is true when no pull request was merged since the previous tag.

set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/release/lib.sh
source "${SELF_DIR}/lib.sh"

RELEASE_BRANCH="${RELEASE_BRANCH:?RELEASE_BRANCH is required}"
OUT_DIR="${OUT_DIR:?OUT_DIR is required}"
SHA="${SHA:-}"
REMOTE="${REMOTE:-origin}"
REPO="${REPO:-vitessio/vitess}"

mkdir -p "${OUT_DIR}"

major="$(release_branch_major "${RELEASE_BRANCH}")"

log "== resolving the base commit of ${RELEASE_BRANCH}"
tip="$(git ls-remote --heads "${REMOTE}" "refs/heads/${RELEASE_BRANCH}" | awk '{print $1}')"
if [ -z "${tip}" ]; then
  die "branch ${RELEASE_BRANCH} does not exist on ${REMOTE}"
fi
if [ -n "${SHA}" ]; then
  if [[ ! "${SHA}" =~ ^[0-9a-f]{40}$ ]]; then
    die "SHA must be a full 40 character commit hash, got '${SHA}'"
  fi
  if [ "${SHA}" != "${tip}" ]; then
    die "${RELEASE_BRANCH} moved since it was vetted: tip is ${tip}, expected ${SHA}. Re-check the branch and dispatch again with the new SHA."
  fi
fi
base_sha="${tip}"
if ! git cat-file -e "${base_sha}^{commit}" 2>/dev/null; then
  git fetch -q "${REMOTE}" "${base_sha}"
fi
log "base commit: ${base_sha}"

log "== deriving the version from version.go at ${base_sha}"
snapshot="$(git show "${base_sha}:go/vt/servenv/version.go" | sed -n 's/^const versionName = "\(.*\)"$/\1/p')"
if [[ ! "${snapshot}" =~ -SNAPSHOT$ ]]; then
  die "version.go at ${base_sha} reads '${snapshot}', expected an X.Y.Z-SNAPSHOT version: the branch is not in development mode"
fi
version="${snapshot%-SNAPSHOT}"
read -r version_major _ version_patch <<< "$(version_parse "${version}")"
if [ "${version_major}" != "${major}" ]; then
  die "version.go reads ${snapshot} but the branch is ${RELEASE_BRANCH}"
fi
if [ "${version_patch}" -eq 0 ]; then
  die "version.go reads ${snapshot}: this workflow only cuts patch releases, RC and GA releases still go through vitess-releaser"
fi
for pom in java/pom.xml java/client/pom.xml java/example/pom.xml java/grpc-client/pom.xml java/jdbc/pom.xml; do
  if ! git show "${base_sha}:${pom}" | grep -q "<version>${snapshot}</version>"; then
    die "${pom} at ${base_sha} does not carry ${snapshot}: the Java poms and version.go disagree"
  fi
done
tag="v${version}"
go_tag="v0.${major}.${version_patch}"
next_version="$(next_patch_version "${version}")"
prev_tag="v$(previous_patch_version "${version}")"
log "version ${version}, tags ${tag} and ${go_tag}, next ${next_version}-SNAPSHOT, previous ${prev_tag}"

log "== checking the tags"
existing="$(git ls-remote --tags "${REMOTE}" "refs/tags/${tag}" "refs/tags/${go_tag}" | awk '{print $2 " at " $1}')"
if [ -n "${existing}" ]; then
  die "tags already exist on ${REMOTE}: ${existing}"
fi
prev_sha="$(git ls-remote --tags "${REMOTE}" "refs/tags/${prev_tag}" | awk '{print $1}')"
if [ -z "${prev_sha}" ]; then
  die "the previous tag ${prev_tag} does not exist on ${REMOTE}"
fi
if ! git cat-file -e "${prev_sha}^{commit}" 2>/dev/null; then
  git fetch -q --no-tags "${REMOTE}" "refs/tags/${prev_tag}"
fi
if ! git merge-base --is-ancestor "${prev_sha}" "${base_sha}"; then
  die "${prev_tag} (${prev_sha}) is not an ancestor of ${base_sha}"
fi

log "== computing latest"
latest="$(is_highest_ga_major "${major}" "$(git ls-remote --tags "${REMOTE}" 'refs/tags/v*.0.0' | awk '{print $2}')")"
log "latest: ${latest}"

summary_path=""
if git cat-file -e "${base_sha}:changelog/${major}.0/${version}/summary.md" 2>/dev/null; then
  summary_path="changelog/${major}.0/${version}/summary.md"
  log "release summary: ${summary_path}"
fi

log "== listing the pull requests merged in ${prev_tag}..${base_sha}"
commits="$(git rev-list --reverse "${prev_sha}..${base_sha}")"
commit_prs="$(
  for commit in ${commits}; do
    gh api "repos/${REPO}/commits/${commit}/pulls" | commit_pull_requests "${commit}" "${RELEASE_BRANCH}"
  done | jq -cs '.'
)"
branch_prs="$(jq -c '[.[] | .pulls[]] | unique_by(.number) | sort_by(.number)' <<< "${commit_prs}")"
unlinked_commits="$(jq -c '[.[] | select(.pulls | length == 0) | .commit]' <<< "${commit_prs}")"
release_prs="$(without_release_prs "${branch_prs}")"
pr_count="$(jq -r 'length' <<< "${release_prs}")"
empty=false
if [ "${pr_count}" -eq 0 ]; then
  empty=true
fi
log "${pr_count} pull requests, $(jq -r 'length' <<< "${unlinked_commits}") commits without a pull request"

log "== looking for release blockers and pending backports"
blockers="$(gh api "repos/${REPO}/issues?state=open&labels=$(jq -rn --arg l "Release Blocker: ${RELEASE_BRANCH}" '$l | @uri')&per_page=100" --paginate \
  --jq '.[] | {number, title, pull_request: (.pull_request != null)}' | jq -cs 'sort_by(.number)')"
pending_backports="$(gh api "repos/${REPO}/pulls?state=open&base=${RELEASE_BRANCH}&per_page=100" --paginate \
  --jq '.[] | {number, title, draft}' | jq -cs 'sort_by(.number)')"

log "== comparing with milestone ${tag}"
milestone_number="$(gh api "repos/${REPO}/milestones?state=all&per_page=100" --paginate \
  --jq ".[] | select(.title == \"${tag}\") | .number")"
milestone_prs='[]'
if [ -n "${milestone_number}" ]; then
  milestone_prs="$(gh api "repos/${REPO}/issues?milestone=${milestone_number}&state=closed&per_page=100" --paginate \
    --jq '.[] | select(.pull_request != null and .pull_request.merged_at != null) | {number, title, labels: [.labels[] | {name}]}' \
    | jq -cs 'sort_by(.number)')"
fi
diff="$(pr_set_diff "$(without_release_prs "${milestone_prs}")" "${release_prs}")"

{
  echo "## Release plan for ${tag}"
  echo
  echo "| | |"
  echo "|---|---|"
  echo "| Branch | \`${RELEASE_BRANCH}\` at \`${base_sha}\` |"
  echo "| Version | ${version} (tags \`${tag}\`, \`${go_tag}\`), then ${next_version}-SNAPSHOT |"
  echo "| Previous tag | \`${prev_tag}\` |"
  echo "| Latest release | ${latest} |"
  echo "| Release summary | ${summary_path:-none} |"
  echo "| Pull requests | ${pr_count} |"
  echo
  if [ "${empty}" = "true" ]; then
    echo "**No pull request was merged on \`${RELEASE_BRANCH}\` since \`${prev_tag}\`: there is nothing to release.**"
    echo
  fi
  if [ "$(jq -r 'length' <<< "${blockers}")" -gt 0 ]; then
    echo "### Release blockers"
    echo
    echo "These open issues and pull requests carry the \`Release Blocker: ${RELEASE_BRANCH}\` label. The release does not proceed until they are closed or the label is removed."
    echo
    jq -r --arg repo "${REPO}" '.[] | "- [#\(.number)](https://github.com/\($repo)/issues/\(.number)) \(.title)"' <<< "${blockers}"
    echo
  fi
  if [ "${pr_count}" -gt 0 ]; then
    echo "### Pull requests in this release"
    echo
    echo "| PR | Title | Milestone |"
    echo "|---|---|---|"
    jq -r --arg repo "${REPO}" '.[] | "| [#\(.number)](https://github.com/\($repo)/pull/\(.number)) | \(.title) | \(.milestone) |"' <<< "${release_prs}"
    echo
  fi
  if [ "$(jq -r '.matches' <<< "${diff}")" != "true" ]; then
    echo "### Milestone ${tag} differs from the branch"
    echo
    echo "The release contains what is on the branch. After the release, the pull requests above are moved into milestone ${tag}."
    echo
    jq -r --arg repo "${REPO}" '
      (.only_in_milestone[] | "- [#\(.number)](https://github.com/\($repo)/pull/\(.number)) is in the milestone but was not merged on the branch since the previous tag"),
      (.only_on_branch[] | "- [#\(.number)](https://github.com/\($repo)/pull/\(.number)) is on the branch with milestone \(.milestone)")' <<< "${diff}"
    echo
  fi
  if [ "$(jq -r 'length' <<< "${unlinked_commits}")" -gt 0 ]; then
    echo "### Commits without a pull request"
    echo
    echo "These commits are part of the release but do not appear in the changelog."
    echo
    for commit in $(jq -r '.[]' <<< "${unlinked_commits}"); do
      echo "- \`${commit}\` $(git log -1 --format=%s "${commit}")"
    done
    echo
  fi
  if [ "$(jq -r 'length' <<< "${pending_backports}")" -gt 0 ]; then
    echo "### Open pull requests against ${RELEASE_BRANCH}"
    echo
    echo "These are not part of this release."
    echo
    jq -r --arg repo "${REPO}" '.[] | "- [#\(.number)](https://github.com/\($repo)/pull/\(.number)) \(.title)\(if .draft then " (draft)" else "" end)"' <<< "${pending_backports}"
    echo
  fi
} > "${OUT_DIR}/plan.md"
gh_step_summary "${OUT_DIR}/plan.md"
cat "${OUT_DIR}/plan.md" >&2

# The release notes tool reads this file; it has the shape of
# `gh pr list --json number,title,labels,author`.
jq -c '[.[] | {number, title, labels, author}]' <<< "${release_prs}" > "${OUT_DIR}/pull-requests.json"

jq -n \
  --arg release_branch "${RELEASE_BRANCH}" \
  --arg base_sha "${base_sha}" \
  --arg version "${version}" \
  --arg tag "${tag}" \
  --arg go_tag "${go_tag}" \
  --arg next_version "${next_version}" \
  --arg prev_tag "${prev_tag}" \
  --arg prev_sha "${prev_sha}" \
  --argjson latest "${latest}" \
  --argjson empty "${empty}" \
  --arg milestone_number "${milestone_number}" \
  --arg summary_path "${summary_path}" \
  --argjson prs "${release_prs}" \
  --argjson unlinked_commits "${unlinked_commits}" \
  --argjson blockers "${blockers}" \
  '{
    release_branch: $release_branch, base_sha: $base_sha, version: $version, tag: $tag, go_tag: $go_tag,
    next_version: $next_version, prev_tag: $prev_tag, prev_sha: $prev_sha, latest: $latest, empty: $empty,
    milestone_number: (if $milestone_number == "" then null else ($milestone_number | tonumber) end),
    summary_path: $summary_path, prs: $prs, unlinked_commits: $unlinked_commits, blockers: $blockers
  }' > "${OUT_DIR}/plan.json"

gh_output version "${version}"
gh_output tag "${tag}"
gh_output go_tag "${go_tag}"
gh_output next_version "${next_version}"
gh_output base_sha "${base_sha}"
gh_output prev_tag "${prev_tag}"
gh_output latest "${latest}"
gh_output summary_path "${summary_path}"
gh_output empty "${empty}"

if [ "$(jq -r 'length' <<< "${blockers}")" -gt 0 ]; then
  die "$(jq -r 'length' <<< "${blockers}") open release blockers for ${RELEASE_BRANCH}, see the plan above"
fi
