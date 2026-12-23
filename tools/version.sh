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

# Prints versions of Vitess from its release tags, the ones the Go binaries
# report (see tools/build_version_flags.sh) come from.
#
#   tools/version.sh maven
#     The version of the Java artifacts, for mvn -Drevision=..., in the form
#     Maven orders correctly:
#
#       at a release tag             the release: 24.0.7, 24.0.0-rc1
#       at v0.25.0-dev (branch cut)  25.0.0-SNAPSHOT
#       after v24.0.7                24.0.8-SNAPSHOT
#       after v24.0.0-rc1            24.0.0-SNAPSHOT
#       main, after v0.25.0-dev      25.0.0-SNAPSHOT
#
#     The Go binaries report the same versions (fromModuleVersion in
#     go/vt/servenv/buildinfo.go).
#
#     The version comes from, in order:
#       1. BUILD_VERSION, when it is set (24.0.7 or v24.0.7);
#       2. a tree exported with 'git archive' (a GitHub source tarball): the
#          release tag git filled into archiveRelease in go/vt/servenv/version.go;
#       3. the tags: a release tag (v24.0.7) or Go module tag (v0.24.7) on
#          HEAD is the release, else the highest Go module tag HEAD contains is
#          the one the next snapshot follows, the way Go reads them;
#       4. else branchVersion in go/vt/servenv/version.go, as X.Y.0-SNAPSHOT.
#
#     In 2 and 3 only a release of branchVersion counts, and the tags only of a
#     git repository whose root is this tree.
#
#   tools/version.sh next-release [REMOTE]
#     The release the branch works towards, X.Y.Z, for the milestone of its
#     pull requests: the one after the highest Go module tag of branchVersion's
#     major version on REMOTE (origin), whose tags it lists without fetching
#     them. 25.0.0 on main after v0.25.0-dev; 24.0.8 on release-24.0 after
#     v0.24.7; 25.0.0 on release-25.0 after v0.25.0-rc1.
#
#   tools/version.sh latest-release vX.Y [REMOTE]
#     The latest release of minor version vX.Y: the highest tag vX.Y.Z or
#     vX.Y.Z-rcN on REMOTE (origin), a release candidate until vX.Y.0 is out.
#     Its Docker images are also tagged vX.Y (tools/docker_minor_tags.sh), which
#     the examples on the release branch use from its first release candidate
#     on. Fails if vX.Y has no release.

set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)

# Release X.0.Z is tagged vX.0.Z and, for Go, v0.X.Z.
go_tag_re='^v0\.([1-9][0-9]*)\.([0-9]+)(-[0-9A-Za-z.-]+)?$'
release_re='^v?([1-9][0-9]*\.[0-9]+\.[0-9]+)(-[0-9A-Za-z.-]+)?$'
# The tag of a release or release candidate: v24.0.7, v24.0.0-rc1.
release_tag_re='^v[1-9][0-9]*\.[0-9]+\.[0-9]+(-rc[0-9]+)?$'

# Prints the Vitess version of TAG (v0.24.7 or v24.0.7 -> 24.0.7), or fails if
# it is not one.
release_of() {
  if [[ "$1" =~ ${go_tag_re} ]]; then
    echo "${BASH_REMATCH[1]}.0.${BASH_REMATCH[2]}${BASH_REMATCH[3]}"
  elif [[ "$1" =~ ${release_re} ]]; then
    echo "${BASH_REMATCH[1]}${BASH_REMATCH[2]}"
  else
    return 1
  fi
}

# Prints the Maven version of the commit TAG is on: the release, or its release
# candidate; any other pre-release (v0.25.0-dev, at the cut of a branch) is a
# snapshot of its release, since Maven sorts qualifiers it does not know after
# the release.
maven_of() {
  local v
  v=$(release_of "$1") || return 1
  if [[ "${v}" == *-* && ! "${v}" =~ -rc[0-9]+$ ]]; then
    v="${v%%-*}-SNAPSHOT"
  fi
  echo "${v}"
}

# Prints the snapshot that follows TAG: the next patch after a release, and
# the release itself after a pre-release (v0.24.0-rc1, v0.25.0-dev).
snapshot_after() {
  local v
  v=$(release_of "$1")
  if [[ "${v}" == *-* ]]; then
    echo "${v%%-*}-SNAPSHOT"
  else
    echo "${v%.*}.$((${v##*.} + 1))-SNAPSHOT"
  fi
}

# Prints branchVersion, X.Y, from go/vt/servenv/version.go.
branch_version() {
  local v
  v=$(sed -n 's/^const branchVersion = "\([0-9]*\.[0-9]*\)"$/\1/p' "${ROOT}/go/vt/servenv/version.go")
  [[ -n "${v}" ]] || { echo "found no branchVersion in go/vt/servenv/version.go" >&2; return 1; }
  echo "${v}"
}

maven_version() {
  local tag
  if [[ -n "${BUILD_VERSION:-}" ]]; then
    maven_of "${BUILD_VERSION}" || {
      echo "BUILD_VERSION must be a release such as 24.0.7, got '${BUILD_VERSION}'" >&2
      return 1
    }
    return 0
  fi

  # As in the Go binaries (resolveVersion), only a release of branchVersion
  # counts: a clone without the newest tags has older ones, of other major
  # versions.
  local branch major
  branch=$(branch_version)
  major=${branch%%.*}

  # Only a release tag counts (archiveVersion): outside a tree git exported,
  # archiveRelease holds its placeholder.
  tag=$(sed -n 's/^[[:space:]]*archiveRelease *= "\(.*\)"$/\1/p' "${ROOT}/go/vt/servenv/version.go")
  if [[ "${tag}" =~ ${release_tag_re} && "${tag}" == "v${branch}."* ]]; then
    maven_of "${tag}"
    return 0
  fi
  # Git describes this tree only when it is the root of the repository: a
  # source tarball unpacked inside another repository is not that repository's
  # commit.
  if [[ "$(git -C "${ROOT}" rev-parse --show-toplevel 2>/dev/null)" == "${ROOT}" ]]; then
    # Like the Go binaries: a release tag or Go module tag on HEAD names its
    # release; else the highest Go module tag that HEAD contains is the one the
    # next snapshot follows.
    tag=$(git -C "${ROOT}" -c versionsort.suffix=- tag --points-at HEAD --list "v0.${major}.*" --list "v${branch}.*" --sort=-v:refname |
      grep -E "${go_tag_re}|${release_tag_re}" | head -n 1 || true)
    if [[ -n "${tag}" ]]; then
      maven_of "${tag}"
      return 0
    fi
    tag=$(git -C "${ROOT}" -c versionsort.suffix=- tag --merged HEAD --list "v0.${major}.*" --sort=-v:refname |
      grep -E "${go_tag_re}" | head -n 1 || true)
    if [[ -n "${tag}" ]]; then
      snapshot_after "${tag}"
      return 0
    fi
  fi

  echo "$(branch_version).0-SNAPSHOT"
}

# Prints the tags on REMOTE that match PATTERN, highest version first, and
# fails if it cannot list them: an empty list has to mean there are none.
remote_tags() {
  local remote="$1" pattern="$2" refs
  # versionsort.suffix sorts v25.0.0-rc2 before v25.0.0.
  refs=$(git -C "${ROOT}" -c versionsort.suffix=- ls-remote --tags --refs --sort=-v:refname "${remote}" "${pattern}") || {
    echo "could not list the tags of ${remote}" >&2
    return 1
  }
  [[ -n "${refs}" ]] || return 0
  local ref
  while read -r _ ref; do
    echo "${ref#refs/tags/}"
  done <<<"${refs}"
}

next_release() {
  local remote="${1:-origin}" branch tags tag
  branch=$(branch_version)
  tags=$(remote_tags "${remote}" "refs/tags/v0.${branch%%.*}.*")
  # grep finds nothing before the first release candidate of the branch.
  tag=$(grep -E "${go_tag_re}" <<<"${tags}" | head -n 1 || true)
  if [[ -z "${tag}" ]]; then
    echo "${branch}.0"
    return 0
  fi
  local next
  next=$(snapshot_after "${tag}")
  echo "${next%-SNAPSHOT}"
}

latest_release() {
  local minor="$1" remote="${2:-origin}" tags latest
  [[ "${minor}" =~ ^v[1-9][0-9]*\.[0-9]+$ ]] || {
    echo "not a minor version such as v25.0: '${minor}'" >&2
    return 1
  }
  tags=$(remote_tags "${remote}" "refs/tags/${minor}.*")
  latest=$(grep -E "^${minor//./\\.}\.[0-9]+(-rc[0-9]+)?$" <<<"${tags}" | head -n 1 || true)
  [[ -n "${latest}" ]] || {
    echo "${minor} has no release on ${remote}" >&2
    return 1
  }
  echo "${latest}"
}

case "${1:-}" in
  maven) maven_version ;;
  next-release) next_release "${2:-}" ;;
  latest-release)
    [[ -n "${2:-}" ]] || { echo "usage: $0 latest-release vX.Y [REMOTE]" >&2; exit 2; }
    latest_release "$2" "${3:-}"
    ;;
  *)
    echo "usage: $0 maven | next-release [REMOTE] | latest-release vX.Y [REMOTE]" >&2
    exit 2
    ;;
esac
