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

# Checks the release commits that a later job is about to push, and renders
# the diff that the release approver reads.
#
# The commits travel between the jobs of a run as a git bundle artifact,
# which any job of the run could replace. This script therefore trusts only
# the commit hashes that the prepare job reported as job outputs, which other
# jobs cannot change, and checks the commits themselves against what
# prepare.sh makes: the release commit changes nothing outside changelog/ but
# version strings and example image tags, it is a release of VERSION as
# publish.yml will require of its tag, and the back-to-dev commit is exactly
# the bump to the next SNAPSHOT.
#
# Run in a checkout of the base commit into which the bundle has been
# fetched (see .github/actions/release-checkout).
#
# Environment:
#   BASE_SHA         required, the planned base commit
#   RELEASE_SHA      required, the release commit reported by prepare
#   BACK_TO_DEV_SHA  required, the back-to-dev commit reported by prepare
#   VERSION          required, X.Y.Z
#   NEXT_VERSION     required, X.Y.(Z+1)
#   OUT_DIR          required, receives verify.md
#
# Outputs: none; fails when a check fails.

set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/release/lib.sh
source "${SELF_DIR}/lib.sh"

BASE_SHA="${BASE_SHA:?BASE_SHA is required}"
RELEASE_SHA="${RELEASE_SHA:?RELEASE_SHA is required}"
BACK_TO_DEV_SHA="${BACK_TO_DEV_SHA:?BACK_TO_DEV_SHA is required}"
VERSION="${VERSION:?VERSION is required}"
NEXT_VERSION="${NEXT_VERSION:?NEXT_VERSION is required}"
OUT_DIR="${OUT_DIR:?OUT_DIR is required}"

for sha in "${BASE_SHA}" "${RELEASE_SHA}" "${BACK_TO_DEV_SHA}"; do
  if [[ ! "${sha}" =~ ^[0-9a-f]{40}$ ]]; then
    die "expected a full commit hash, got '${sha}'"
  fi
done
version_parse "${VERSION}" >/dev/null
if [ "$(next_patch_version "${VERSION}")" != "${NEXT_VERSION}" ]; then
  die "the version after ${VERSION} is $(next_patch_version "${VERSION}"), not ${NEXT_VERSION}"
fi

log "== checking that the bundle holds the commits prepare reported"
for pair in "release ${RELEASE_SHA}" "back-to-dev ${BACK_TO_DEV_SHA}"; do
  read -r name sha <<< "${pair}"
  actual="$(git rev-parse --verify --quiet "refs/release/${name}^{commit}" || true)"
  if [ "${actual}" != "${sha}" ]; then
    die "the bundle's ${name} commit is '${actual}', but prepare reported ${sha}"
  fi
done

log "== checking the release commit"
if ! problems="$(check_release_commit "${BASE_SHA}" "${RELEASE_SHA}" "${VERSION}")"; then
  log "${problems}"
  die "the release commit is not what prepare.sh makes"
fi
# What publish.yml will require of the tag, which can no longer change once
# it is pushed.
if ! problems="$(check_release_contents "${RELEASE_SHA}" "${VERSION}")"; then
  log "${problems}"
  die "the release commit is not a release of ${VERSION}"
fi

log "== checking the back-to-dev commit"
if ! problems="$(check_back_to_dev_commit "${RELEASE_SHA}" "${BACK_TO_DEV_SHA}" "${VERSION}" "${NEXT_VERSION}")"; then
  log "${problems}"
  die "the back-to-dev commit is not what prepare.sh makes"
fi

major="$(cut -d. -f1 <<< "${VERSION}")"
notes_dir="changelog/${major}.0/${VERSION}"

mkdir -p "${OUT_DIR}"
{
  echo "## Release commits for v${VERSION}, checked"
  echo
  echo "Both commits are the ones the prepare job reported, and outside \`changelog/\` they change nothing but version strings and example image tags."
  echo
  echo "| Commit | Subject |"
  echo "|---|---|"
  git log --reverse --format="| \`%H\` | %s |" "${BASE_SHA}..${BACK_TO_DEV_SHA}"
  echo
  echo "### Release commit"
  echo
  echo '```'
  git diff --stat=120 "${BASE_SHA}" "${RELEASE_SHA}"
  echo '```'
  echo
  echo "<details><summary>Diff outside changelog/</summary>"
  echo
  echo '```diff'
  git diff "${BASE_SHA}" "${RELEASE_SHA}" -- . ':(exclude)changelog'
  echo '```'
  echo
  echo "</details>"
  echo
  echo "### Back-to-dev commit"
  echo
  echo '```diff'
  git diff "${RELEASE_SHA}" "${BACK_TO_DEV_SHA}"
  echo '```'
  echo
  echo "### Release notes"
  echo
  if git cat-file -e "${RELEASE_SHA}:${notes_dir}/summary.md" 2>/dev/null; then
    echo "_The summary comes from \`${notes_dir}/summary.md\`._"
  else
    echo "**This release has no summary:** \`${notes_dir}/summary.md\` does not exist."
  fi
  echo
  git show "${RELEASE_SHA}:${notes_dir}/release_notes.md"
  echo
  echo "<details><summary>Changelog</summary>"
  echo
  git show "${RELEASE_SHA}:${notes_dir}/changelog.md"
  echo
  echo "</details>"
} > "${OUT_DIR}/verify.md"
gh_step_summary "${OUT_DIR}/verify.md"
log "the release commits check out"
