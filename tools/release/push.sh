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

# Pushes a prepared release: the tags vX.Y.Z and v0.X.Z (the Go module
# version) on the release commit and the release branch to the back-to-dev
# commit, in one atomic push.
#
# The commits are pushed by the hashes that the prepare job reported and the
# verify job checked, never by the names in the bundle, so a replaced bundle
# can only make the push fail. Since approval can come long after the plan,
# the script checks again that nothing blocks the release, that the branch
# has not moved and that neither tag exists. The push itself only moves the
# branch if it is still at the base commit (a lease) and only creates the
# tags, so the remote rejects it if any of that changes in the meantime.
#
# Run in a checkout of the base commit into which the bundle has been
# fetched (see .github/actions/release-checkout).
#
# Environment:
#   REPO             required, owner/name of the repository to push to
#   UPSTREAM         repository whose release blockers count; default REPO
#   RELEASE_BRANCH   required, release-X.0
#   VERSION          required, X.Y.Z
#   BASE_SHA         required, the planned base commit, the tip of the branch
#   RELEASE_SHA      required, the release commit reported by prepare
#   BACK_TO_DEV_SHA  required, the back-to-dev commit reported by prepare
#   AUTHOR           required, the account that pushes, which must have
#                    authored and committed both commits
#   PUSH_TOKEN       required unless PUSH_URL is set, a token that may push
#                    the branch and create the tag
#   PUSH_URL         where to push; default https://github.com/${REPO}.git
#   OUT_DIR          required, receives push.md
#
# Outputs: none; fails when anything is off, and then nothing is pushed.
# Run again after a push that succeeded, it pushes nothing and succeeds.

set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/release/lib.sh
source "${SELF_DIR}/lib.sh"

REPO="${REPO:?REPO is required}"
UPSTREAM="${UPSTREAM:-${REPO}}"
RELEASE_BRANCH="${RELEASE_BRANCH:?RELEASE_BRANCH is required}"
VERSION="${VERSION:?VERSION is required}"
BASE_SHA="${BASE_SHA:?BASE_SHA is required}"
RELEASE_SHA="${RELEASE_SHA:?RELEASE_SHA is required}"
BACK_TO_DEV_SHA="${BACK_TO_DEV_SHA:?BACK_TO_DEV_SHA is required}"
AUTHOR="${AUTHOR:?AUTHOR is required}"
OUT_DIR="${OUT_DIR:?OUT_DIR is required}"
if [ -z "${PUSH_URL:-}" ]; then
  : "${PUSH_TOKEN:?PUSH_TOKEN is required}"
  PUSH_URL="https://github.com/${REPO}.git"
fi

for sha in "${BASE_SHA}" "${RELEASE_SHA}" "${BACK_TO_DEV_SHA}"; do
  if [[ ! "${sha}" =~ ^[0-9a-f]{40}$ ]]; then
    die "expected a full commit hash, got '${sha}'"
  fi
done
# Assigned first, since a failure inside $(...) in a test or a here-string
# would not stop the script.
parsed="$(version_parse "${VERSION}")"
branch_major="$(release_branch_major "${RELEASE_BRANCH}")"
read -r major _ patch <<< "${parsed}"
if [[ "${VERSION}" == *-SNAPSHOT ]]; then
  die "${VERSION} is a development version"
fi
if [ "${major}" != "${branch_major}" ]; then
  die "${VERSION} is not a release of ${RELEASE_BRANCH}"
fi
tag="v${VERSION}"
go_tag="v0.${major}.${patch}"

# Git asks this helper for the credentials of PUSH_URL, so the token never
# appears on a command line or in the remote URL.
remote_git() {
  # shellcheck disable=SC2016 # expanded by the shell that git starts
  git -c credential.helper= \
    -c 'credential.helper=!f() { test "$1" = get && printf "username=x-access-token\npassword=%s\n" "${PUSH_TOKEN}"; }; f' \
    "$@"
}

# Prints the object a ref of the remote points to, or nothing.
remote_ref() {
  remote_git ls-remote "${PUSH_URL}" "$1" | awk -v ref="$1" '$2 == ref { print $1 }'
}

# Succeeds when the release branch of the remote holds the back-to-dev
# commit: it is at it, or, since patch releases have no code freeze, a pull
# request merged after the push has moved it on.
branch_holds_back_to_dev() {
  local tip="$1"
  [ "${tip}" != "${BACK_TO_DEV_SHA}" ] || return 0
  [ -n "${tip}" ] || return 1
  remote_git fetch --quiet --no-tags "${PUSH_URL}" "+refs/heads/${RELEASE_BRANCH}:refs/push-check/${RELEASE_BRANCH}"
  git merge-base --is-ancestor "${BACK_TO_DEV_SHA}" "refs/push-check/${RELEASE_BRANCH}"
}

# Writes push.md, headed by TITLE.
write_summary() {
  mkdir -p "${OUT_DIR}"
  {
    echo "## $1"
    echo
    echo "| Ref | Commit |"
    echo "|---|---|"
    echo "| \`${tag}\` | \`${RELEASE_SHA}\` |"
    echo "| \`${go_tag}\` | \`${RELEASE_SHA}\` |"
    echo "| \`${RELEASE_BRANCH}\` | \`${BACK_TO_DEV_SHA}\` |"
  } > "${OUT_DIR}/push.md"
  gh_step_summary "${OUT_DIR}/push.md"
}

log "== checking the commits"
if [ "$(git rev-parse --verify --quiet "${RELEASE_SHA}^{commit}")" != "${RELEASE_SHA}" ] \
  || [ "$(git rev-parse --verify --quiet "${BACK_TO_DEV_SHA}^{commit}")" != "${BACK_TO_DEV_SHA}" ]; then
  die "the bundle does not hold the release commit ${RELEASE_SHA} and the back-to-dev commit ${BACK_TO_DEV_SHA}"
fi
if [ "$(git rev-parse "${RELEASE_SHA}^")" != "${BASE_SHA}" ]; then
  die "the release commit ${RELEASE_SHA} does not follow the base commit ${BASE_SHA}"
fi
if [ "$(git rev-parse "${BACK_TO_DEV_SHA}^")" != "${RELEASE_SHA}" ]; then
  die "the back-to-dev commit ${BACK_TO_DEV_SHA} does not follow the release commit ${RELEASE_SHA}"
fi
for sha in "${RELEASE_SHA}" "${BACK_TO_DEV_SHA}"; do
  identity="$(git log -1 --format='%an|%cn' "${sha}")"
  if [ "${identity}" != "${AUTHOR}|${AUTHOR}" ]; then
    die "commit ${sha} is authored and committed by '${identity/|/' and '}', but ${AUTHOR} pushes it"
  fi
done

# A re-run of the push job after a push that succeeded, when the run then
# failed before it started publish.yml: both tags are on the release commit
# and the branch holds the back-to-dev commit. Nothing is pushed again, and
# the job goes on to start publishing.
if [ "$(remote_ref "refs/tags/${tag}")" = "${RELEASE_SHA}" ] && [ "$(remote_ref "refs/tags/${go_tag}")" = "${RELEASE_SHA}" ]; then
  if ! branch_holds_back_to_dev "$(remote_ref "refs/heads/${RELEASE_BRANCH}")"; then
    die "${tag} and ${go_tag} are already on ${RELEASE_SHA}, but ${RELEASE_BRANCH} in ${REPO} does not hold the back-to-dev commit ${BACK_TO_DEV_SHA}"
  fi
  write_summary "${tag} was already pushed"
  log "${tag} and ${go_tag} are already on ${RELEASE_SHA} and ${RELEASE_BRANCH} holds ${BACK_TO_DEV_SHA}: nothing to push"
  exit 0
fi

log "== checking for release blockers in ${UPSTREAM}"
blockers="$(gh api "repos/${UPSTREAM}/issues?state=open&labels=$(jq -rn --arg l "Release Blocker: ${RELEASE_BRANCH}" '$l | @uri')&per_page=100" \
  --paginate --jq '.[] | "#\(.number) \(.title)"')"
if [ -n "${blockers}" ]; then
  log "${blockers}"
  die "open issues or pull requests carry the 'Release Blocker: ${RELEASE_BRANCH}' label; nothing was pushed"
fi

log "== checking ${RELEASE_BRANCH}, ${tag} and ${go_tag} in ${REPO}"
tip="$(remote_ref "refs/heads/${RELEASE_BRANCH}")"
if [ "${tip}" != "${BASE_SHA}" ]; then
  die "${RELEASE_BRANCH} is at '${tip}', not at ${BASE_SHA} as planned; nothing was pushed, dispatch a new release run"
fi
for t in "${tag}" "${go_tag}"; do
  existing="$(remote_ref "refs/tags/${t}")"
  if [ -n "${existing}" ]; then
    die "${t} already exists and points to ${existing}; nothing was pushed"
  fi
done

log "== pushing ${tag}, ${go_tag} and ${RELEASE_BRANCH}"
remote_git push --atomic --porcelain \
  --force-with-lease="refs/heads/${RELEASE_BRANCH}:${BASE_SHA}" \
  "${PUSH_URL}" \
  "${RELEASE_SHA}:refs/tags/${tag}" \
  "${RELEASE_SHA}:refs/tags/${go_tag}" \
  "${BACK_TO_DEV_SHA}:refs/heads/${RELEASE_BRANCH}"

if [ "$(remote_ref "refs/tags/${tag}")" != "${RELEASE_SHA}" ] \
  || [ "$(remote_ref "refs/tags/${go_tag}")" != "${RELEASE_SHA}" ]; then
  die "the push succeeded, but ${REPO} does not show ${tag} and ${go_tag} at ${RELEASE_SHA}"
fi
branch_tip="$(remote_ref "refs/heads/${RELEASE_BRANCH}")"
if ! branch_holds_back_to_dev "${branch_tip}"; then
  die "the push succeeded, but ${RELEASE_BRANCH} in ${REPO} is at ${branch_tip}, which does not hold the back-to-dev commit ${BACK_TO_DEV_SHA}"
fi
if [ "${branch_tip}" != "${BACK_TO_DEV_SHA}" ]; then
  log "${RELEASE_BRANCH} has moved on to ${branch_tip} since the push, past the back-to-dev commit"
fi

write_summary "Pushed ${tag}"
log "pushed ${tag} and ${go_tag} at ${RELEASE_SHA} and ${RELEASE_BRANCH} at ${BACK_TO_DEV_SHA}"
