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

# Points the vX.Y tags of the Docker images at the latest release of minor
# version vX.Y:
#
#   tools/docker_minor_tags.sh vX.Y [REMOTE]
#
# vitess/lite:v24.0 is vitess/lite:v24.0.7 when v24.0.7 is the highest tag
# vX.Y.Z or vX.Y.Z-rcN on REMOTE (origin, see tools/version.sh latest-release),
# and so on for every image and variant .github/workflows/docker_build_images.yml
# builds. The examples on a release branch use these tags.
#
# The images of the release must have been pushed. Registries cannot update a
# tag only if it still points where it did, so the outcome must not depend on
# which release ran this last: it works the latest release out from the tags
# instead of using the one being built, and points vX.Y at its digest, which
# a concurrent push cannot change. Running it again, or for an older release,
# changes nothing. With DRY_RUN=1 it only says what it would change.

set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
WORKFLOW="${ROOT}/.github/workflows/docker_build_images.yml"

minor="${1:-}"
remote="${2:-origin}"
[[ "${minor}" =~ ^v[1-9][0-9]*\.[0-9]+$ ]] || {
  echo "usage: $0 vX.Y [REMOTE]" >&2
  exit 2
}

release=$("${ROOT}/tools/version.sh" latest-release "${minor}" "${remote}")
echo "The latest release of ${minor} is ${release}."

# Prints the items of the matrix list KEY of JOB in the workflow, which builds
# the images: the variants are listed there only.
matrix() {
  local job="$1" key="$2" items
  items=$(awk -v job="${job}" -v key="${key}" '
    /^  [a-z_]+:$/ { current = substr($1, 1, length($1) - 1) }
    current == job && $1 == key ":" {
      sub(/^[^[]*\[/, ""); sub(/\].*$/, ""); gsub(/,/, " "); print
    }' "${WORKFLOW}")
  [[ -n "${items// /}" ]] || {
    echo "found no matrix ${key} for ${job} in ${WORKFLOW}" >&2
    return 1
  }
  echo "${items}"
}

# Prints the digest of IMAGE, or fails if it does not exist.
digest_of() {
  local digest
  digest=$(docker buildx imagetools inspect "$1" --format '{{json .Manifest.Digest}}') || return 1
  digest="${digest//\"/}"
  [[ "${digest}" =~ ^sha256:[0-9a-f]{64}$ ]] || {
    echo "unexpected digest of $1: '${digest}'" >&2
    return 1
  }
  echo "${digest}"
}

vttestserver=$(matrix build_and_push_vttestserver branch)
lite=$(matrix build_and_push_lite branch)
components=$(matrix build_and_push_components component)
debians=$(matrix build_and_push_components debian)
# The component images without a Debian suffix are built on this one.
default_debian=$(sed -n "s/.*startsWith(github.ref, 'refs\/tags\/') && matrix.debian == '\([a-z]*\)'.*/\1/p" "${WORKFLOW}")
[[ -n "${default_debian}" ]] || {
  echo "found no default Debian version of the component images in ${WORKFLOW}" >&2
  exit 1
}

# Every IMAGE:vX.Y<SUFFIX> to point at IMAGE:<release><SUFFIX>, as "IMAGE SUFFIX".
variants=()
for branch in ${vttestserver}; do
  variants+=("vitess/vttestserver -${branch}")
done
for branch in ${lite}; do
  if [[ "${branch}" == latest ]]; then
    variants+=("vitess/lite ")
  else
    variants+=("vitess/lite -${branch}")
  fi
done
for component in ${components}; do
  for debian in ${debians}; do
    variants+=("vitess/${component} -${debian}")
  done
  variants+=("vitess/${component} ")
done

# Looks up every digest before it moves the first tag: if an image of the
# release is missing (its build failed, or is still running), vX.Y stays as it
# is rather than mix two releases.
digests=()
for variant in "${variants[@]}"; do
  read -r image suffix <<<"${variant}"
  digest=$(digest_of "${image}:${release}${suffix}") || {
    echo "${image}:${release}${suffix} is missing: is the build of ${release} done? No vX.Y tag was moved." >&2
    exit 1
  }
  digests+=("${digest}")
done

for i in "${!variants[@]}"; do
  read -r image suffix <<<"${variants[i]}"
  digest=${digests[i]}
  # A tag that does not exist yet is created.
  current=$(digest_of "${image}:${minor}${suffix}" 2>/dev/null || true)
  if [[ "${current}" == "${digest}" ]]; then
    echo "${image}:${minor}${suffix} is ${release}${suffix} already"
    continue
  fi
  if [[ -n "${DRY_RUN:-}" ]]; then
    echo "would point ${image}:${minor}${suffix} at ${release}${suffix} (${digest})"
    continue
  fi
  docker buildx imagetools create --tag "${image}:${minor}${suffix}" "${image}@${digest}"
  echo "${image}:${minor}${suffix} is now ${release}${suffix} (${digest})"
done
