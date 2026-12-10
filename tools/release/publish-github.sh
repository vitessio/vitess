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

# Publishes the GitHub release of TAG with the packages built from it.
#
# The release is made as a draft first, so nobody sees it without its
# packages, and so creating it does not start the release branches'
# create_release.yml, which reacts to releases created as published. Running
# this again is safe at every step:
#
# - no release yet: a draft is created;
# - a draft (from an earlier attempt): its name, notes and packages are
#   replaced by this run's, since nobody has seen it yet;
# - published: nothing is changed. The assets are checked against the
#   release's own SHA256SUMS; this run's packages are never uploaded to it,
#   since packages built again do not match those checksums byte for byte.
#
# Before publishing, the draft must hold exactly the packages and their
# checksums, with the digests GitHub computed matching this run's files.
#
# Environment:
#   REPO          required, owner/name
#   TAG           required, vX.Y.Z
#   NOTES_FILE    required, the release notes, from the tag
#   PACKAGES_DIR  required, the packages and SHA256SUMS that
#                 build-packages.sh wrote
#   OUT_DIR       required, receives github.md
#   GH_TOKEN      a token that may write releases

set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/release/lib.sh
source "${SELF_DIR}/lib.sh"

REPO="${REPO:?REPO is required}"
TAG="${TAG:?TAG is required}"
NOTES_FILE="${NOTES_FILE:?NOTES_FILE is required}"
PACKAGES_DIR="${PACKAGES_DIR:?PACKAGES_DIR is required}"
OUT_DIR="${OUT_DIR:?OUT_DIR is required}"

[ -f "${NOTES_FILE}" ] || die "no release notes at ${NOTES_FILE}"
[ -f "${PACKAGES_DIR}/SHA256SUMS" ] || die "no SHA256SUMS in ${PACKAGES_DIR}"

# The assets: the packages listed in SHA256SUMS, and SHA256SUMS itself.
sums="$(cat "${PACKAGES_DIR}/SHA256SUMS")"
assets="$(awk '{print $2}' <<< "${sums}"; echo SHA256SUMS)"
expected="$(
  awk '{print $2 " sha256:" $1}' <<< "${sums}"
  echo "SHA256SUMS sha256:$(sha256sum "${PACKAGES_DIR}/SHA256SUMS" | awk '{print $1}')"
)"
expected="$(sort <<< "${expected}")"

# Prints the release of TAG as JSON, or nothing. Looking a release up by its
# tag does not find drafts, so this lists them all.
find_release() {
  local found count
  found="$(gh api "repos/${REPO}/releases?per_page=100" --paginate --jq ".[] | select(.tag_name == \"${TAG}\")" | jq -cs '.')"
  count="$(jq -r 'length' <<< "${found}")"
  if [ "${count}" -gt 1 ]; then
    die "${count} releases use ${TAG} (ids $(jq -r '[.[].id] | join(", ")' <<< "${found}")); delete the extra drafts"
  fi
  jq -c '.[0] // empty' <<< "${found}"
}

# Uploads FILE to the release with ID. gh release upload looks the release
# up by its tag, which does not find drafts, so this posts to the upload
# endpoint of the release itself. curl streams the file, and reads the token
# from stdin so that it never appears on a command line.
upload_asset() {
  local id="$1" file="$2" name
  name="$(basename "${file}")"
  log "uploading ${name}"
  printf 'Authorization: Bearer %s\n' "${GH_TOKEN:?GH_TOKEN is required}" \
    | curl --fail-with-body --silent --show-error --retry 3 \
      -X POST -H @- \
      -H "Accept: application/vnd.github+json" \
      -H "Content-Type: application/octet-stream" \
      -T "${file}" \
      "https://uploads.github.com/repos/${REPO}/releases/${id}/assets?name=${name}" >/dev/null
}

# Prints "name digest" of every asset of the release with ID, sorted.
release_assets() {
  gh api "repos/${REPO}/releases/$1/assets?per_page=100" --paginate --jq '.[] | "\(.name) \(.digest)"' | sort
}

release="$(find_release)"
if [ -z "${release}" ]; then
  log "== creating a draft release for ${TAG}"
  release="$(gh api -X POST "repos/${REPO}/releases" \
    -f tag_name="${TAG}" -f name="Vitess ${TAG}" -F body=@"${NOTES_FILE}" -F draft=true)"
fi
id="$(jq -r '.id' <<< "${release}")"

if [ "$(jq -r '.draft' <<< "${release}")" = "true" ]; then
  log "== filling draft ${id}"
  # Every update of a draft names its tag again: an update without
  # tag_name moves the draft to a generated untagged-* tag, and publishing
  # it then creates that tag on the default branch.
  gh api -X PATCH "repos/${REPO}/releases/${id}" -f tag_name="${TAG}" -f name="Vitess ${TAG}" -F body=@"${NOTES_FILE}" >/dev/null
  old_assets="$(gh api "repos/${REPO}/releases/${id}/assets?per_page=100" --paginate --jq '.[] | "\(.id) \(.name)"')"
  while read -r asset_id name; do
    [ -n "${asset_id}" ] || continue
    log "removing ${name} from the draft"
    gh api -X DELETE "repos/${REPO}/releases/assets/${asset_id}"
  done <<< "${old_assets}"
  for name in ${assets}; do
    upload_asset "${id}" "${PACKAGES_DIR}/${name}"
  done
  actual="$(release_assets "${id}")"
  if [ "${actual}" != "${expected}" ]; then
    log "expected:"$'\n'"${expected}"
    log "found:"$'\n'"${actual}"
    die "the draft of ${TAG} does not hold exactly this run's packages; it stays a draft"
  fi
  draft_tag="$(gh api "repos/${REPO}/releases/${id}" --jq '.tag_name')"
  if [ "${draft_tag}" != "${TAG}" ]; then
    die "the draft ${id} is on the tag '${draft_tag}', not ${TAG}; it stays a draft"
  fi
  # Whether the release becomes the latest release is decided from the tags
  # as they are now, not when the run started: a newer patch may have been
  # released since, for example before a failed job is re-run.
  release_tags="$(gh api "repos/${REPO}/git/matching-refs/tags/v" --paginate --jq '.[].ref')"
  latest="$(is_latest_release "${TAG#v}" "${release_tags}")"
  log "== publishing ${TAG} (latest: ${latest})"
  gh api -X PATCH "repos/${REPO}/releases/${id}" -f tag_name="${TAG}" -F draft=false -f make_latest="${latest}" >/dev/null
  state="published by this run"
else
  log "== ${TAG} is already published; checking its assets against its SHA256SUMS"
  actual="$(release_assets "${id}")"
  sums_id="$(gh api "repos/${REPO}/releases/${id}/assets?per_page=100" --paginate --jq '.[] | select(.name == "SHA256SUMS") | .id')"
  [ -n "${sums_id}" ] || die "the published release of ${TAG} has no SHA256SUMS; check it by hand, nothing was uploaded"
  published_sums="$(gh api -H "Accept: application/octet-stream" "repos/${REPO}/releases/assets/${sums_id}")"
  published_expected="$(
    awk '{print $2 " sha256:" $1}' <<< "${published_sums}"
    grep '^SHA256SUMS ' <<< "${actual}"
  )"
  published_expected="$(sort <<< "${published_expected}")"
  if [ "${actual}" != "${published_expected}" ]; then
    log "the release's SHA256SUMS lists:"$'\n'"${published_expected}"
    log "found:"$'\n'"${actual}"
    die "the assets of the published release of ${TAG} do not match its SHA256SUMS; restore them by hand, nothing was uploaded"
  fi
  if [ "$(awk '{print $1}' <<< "${actual}")" != "$(awk '{print $1}' <<< "${expected}")" ]; then
    die "the published release of ${TAG} holds other packages than this run built:"$'\n'"${actual}"
  fi
  state="already published; checked"
fi

published="$(gh api "repos/${REPO}/releases/tags/${TAG}")"
if [ "$(jq -r '.draft' <<< "${published}")" != "false" ]; then
  die "${TAG} is not published"
fi
missing="$(comm -23 <(printf '%s\n' "${assets}" | sort) <(jq -r '.assets[].name' <<< "${published}" | sort))"
if [ -n "${missing}" ]; then
  die "the published release of ${TAG} lacks: ${missing}"
fi

mkdir -p "${OUT_DIR}"
{
  echo "## GitHub release ${TAG}"
  echo
  echo "[${TAG}]($(jq -r '.html_url' <<< "${published}")): ${state}."
  echo
  echo "| Asset | Digest |"
  echo "|---|---|"
  jq -r '.assets[] | "| \(.name) | `\(.digest)` |"' <<< "${published}"
} > "${OUT_DIR}/github.md"
gh_step_summary "${OUT_DIR}/github.md"
log "${TAG}: ${state}"
