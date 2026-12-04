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

# Checks that TAG is a patch release that publish.yml may publish, and
# derives what the publishing jobs need from it. The tag is the only input
# of publish.yml and only the release App can create release tags, so this
# is where publishing decides that it acts on a real release: a patch tag
# vX.0.Z with Z > 0, on the commit that its Go module tag v0.X.Z also points
# to, on the release-X.0 branch, whose version.go reads X.0.Z.
#
# Run in a checkout with the tags and the remote's release branches.
#
# Environment:
#   TAG     required, vX.0.Z
#   REMOTE  git remote of the repository (origin)
#
# Outputs (to $GITHUB_OUTPUT under Actions, echoed otherwise): version,
# release_branch, sha, go_tag, notes_path and latest, which is true when the
# release is to be marked as the latest GitHub release.

set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/release/lib.sh
source "${SELF_DIR}/lib.sh"

TAG="${TAG:?TAG is required}"
REMOTE="${REMOTE:-origin}"

if [[ ! "${TAG}" =~ ^v([1-9][0-9]*)\.0\.([1-9][0-9]*)$ ]]; then
  die "${TAG} is not a patch release tag vX.0.Z"
fi
major="${BASH_REMATCH[1]}"
patch="${BASH_REMATCH[2]}"
version="${major}.0.${patch}"
go_tag="v0.${major}.${patch}"
release_branch="release-${major}.0"

# The remote is the authority, not the tags this checkout happened to fetch.
# ls-remote lists an annotated tag twice: the tag object, then the commit
# it points to with ^{} appended.
tags="$(git ls-remote --tags "${REMOTE}")"
remote_commit() {
  local ref="$1"
  awk -v ref="${ref}" -v peeled="${ref}^{}" '
    $2 == ref { commit = $1 }
    $2 == peeled { peeled_commit = $1 }
    END { print (peeled_commit != "" ? peeled_commit : commit) }
  ' <<< "${tags}"
}
sha="$(remote_commit "refs/tags/${TAG}")"
if [ -z "${sha}" ]; then
  die "${TAG} does not exist in ${REMOTE}"
fi
go_sha="$(remote_commit "refs/tags/${go_tag}")"
if [ "${go_sha}" != "${sha}" ]; then
  die "${go_tag} points to '${go_sha}', not to ${sha} like ${TAG}"
fi

branch_ref="refs/check-tag/${release_branch}"
git fetch --quiet --no-tags "${REMOTE}" "+refs/heads/${release_branch}:${branch_ref}"
if ! git cat-file -e "${sha}^{commit}" 2>/dev/null; then
  git fetch --quiet --no-tags "${REMOTE}" "${sha}"
fi
if ! git merge-base --is-ancestor "${sha}" "${branch_ref}"; then
  die "${TAG} (${sha}) is not on ${release_branch}"
fi
tag_version="$(git show "${sha}:go/vt/servenv/version.go" | sed -n 's/^const versionName = "\(.*\)"$/\1/p')"
if [ "${tag_version}" != "${version}" ]; then
  die "version.go at ${TAG} reads '${tag_version}', not ${version}"
fi
notes_path="changelog/${major}.0/${version}/release_notes.md"
if ! git cat-file -e "${sha}:${notes_path}" 2>/dev/null; then
  die "${TAG} has no ${notes_path}"
fi

latest="$(is_latest_release "${version}" "$(awk '{print $2}' <<< "${tags}")")"

log "${TAG} is ${sha} on ${release_branch}; latest: ${latest}"
gh_output version "${version}"
gh_output release_branch "${release_branch}"
gh_output sha "${sha}"
gh_output go_tag "${go_tag}"
gh_output notes_path "${notes_path}"
gh_output latest "${latest}"
