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

# Tests tools/version.sh and the version that tools/build_version_flags.sh
# passes to the Go binaries, in a scratch repository that goes through the
# tags of a release cycle.

set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "${work:?}"' EXIT

failures=0
checks=0

# expect DESCRIPTION WANT GOT
expect() {
  checks=$((checks + 1))
  if [[ "$2" != "$3" ]]; then
    echo "FAIL: $1: want '$2', got '$3'"
    failures=$((failures + 1))
  fi
}

git_() {
  git -c user.name=check -c user.email=check@example.com -c commit.gpgsign=false -c tag.gpgsign=false \
    -c init.defaultBranch=main "$@"
}

# The version that tools/build_version_flags.sh passes to the Go binaries.
ldflags_version() {
  tools/build_version_flags.sh | sed -n "s/.*servenv.buildVersion=\([^']*\)'.*/\1/p"
}

repo="${work}/repo"
mkdir -p "${repo}/tools" "${repo}/go/vt/servenv"
cp "${ROOT}/tools/version.sh" "${ROOT}/tools/build_version_flags.sh" "${ROOT}/tools/shell_functions.inc" "${repo}/tools/"
cp "${ROOT}/go/vt/servenv/version.go" "${repo}/go/vt/servenv/"
grep 'export-subst' "${ROOT}/.gitattributes" > "${repo}/.gitattributes"
branch=$(sed -n 's/^const branchVersion = "\(.*\)"$/\1/p' "${repo}/go/vt/servenv/version.go")
major=${branch%%.*}

cd "${repo}"
git_ init -q
git_ add -A
git_ commit -qm "branch cut"
remote="${work}/remote.git"
git_ init -q --bare "${remote}"
git_ remote add origin "${remote}"
publish() { git_ push -q origin --tags 2>/dev/null; }

# mvn_at DESCRIPTION WANT
mvn_at() { expect "maven, $1" "$2" "$(tools/version.sh maven)"; }

mvn_at "no tags" "${branch}.0-SNAPSHOT"
expect "go, no tags" "" "$(ldflags_version)"
expect "next release, no tags" "${branch}.0" "$(tools/version.sh next-release)"

git_ tag "v0.${major}.0-dev"
publish
mvn_at "at the dev tag" "${major}.0.0-SNAPSHOT"
git_ commit -q --allow-empty -m change
mvn_at "after the dev tag" "${major}.0.0-SNAPSHOT"
expect "next release, after the dev tag" "${major}.0.0" "$(tools/version.sh next-release)"

git_ tag "v${major}.0.0-rc1"
git_ tag "v0.${major}.0-rc1"
publish
mvn_at "at rc1" "${major}.0.0-rc1"
expect "minor tag, rc1 before the release" "v${major}.0" "$(tools/version.sh minor-tag "v${major}.0.0-rc1")"
git_ commit -q --allow-empty -m change
mvn_at "after rc1" "${major}.0.0-SNAPSHOT"
expect "next release, after rc1" "${major}.0.0" "$(tools/version.sh next-release)"

git_ tag "v${major}.0.0"
git_ tag "v0.${major}.0"
publish
mvn_at "at the release" "${major}.0.0"
expect "minor tag, the release" "v${major}.0" "$(tools/version.sh minor-tag "v${major}.0.0")"
expect "minor tag, rc1 after the release" "" "$(tools/version.sh minor-tag "v${major}.0.0-rc1")"
touch untracked
mvn_at "at the release, with an untracked file" "${major}.0.0"
rm untracked
git_ commit -q --allow-empty -m change
mvn_at "after the release" "${major}.0.1-SNAPSHOT"
expect "next release, after the release" "${major}.0.1" "$(tools/version.sh next-release)"
expect "go, in a git checkout" "" "$(ldflags_version)"

for patch in 1 2 3 4 5 6 7 8 9 10; do
  git_ commit -q --allow-empty -m change
  git_ tag "v${major}.0.${patch}"
  git_ tag "v0.${major}.${patch}"
done
publish
git_ commit -q --allow-empty -m change
mvn_at "after .10" "${major}.0.11-SNAPSHOT"
expect "next release, after .10" "${major}.0.11" "$(tools/version.sh next-release)"
expect "minor tag, .10" "v${major}.0" "$(tools/version.sh minor-tag "v${major}.0.10")"
expect "minor tag, .9" "" "$(tools/version.sh minor-tag "v${major}.0.9")"
expect "minor tag, a Go module tag" "" "$(tools/version.sh minor-tag "v0.${major}.10")"

# A remote whose tags cannot be listed has to fail: no tags would give the first
# release of the branch, and no minor tag.
for args in "next-release" "minor-tag v${major}.0.10"; do
  checks=$((checks + 1))
  # shellcheck disable=SC2086 # args holds the subcommand and its arguments.
  if tools/version.sh ${args} "${work}/no-such-remote.git" >/dev/null 2>&1; then
    echo "FAIL: ${args} succeeded without the tags of the remote"
    failures=$((failures + 1))
  fi
done

git_ tag "v$((major + 1)).0.0"
git_ tag "v0.$((major + 1)).0"
mvn_at "only the Go module tag counts" "$((major + 1)).0.0"
git_ tag -d "v0.$((major + 1)).0" >/dev/null
mvn_at "a release tag without its Go module tag" "${major}.0.11-SNAPSHOT"

for v in "v${major}.0.3" "${major}.0.3" "v0.${major}.3"; do
  expect "maven, BUILD_VERSION=${v}" "${major}.0.3" "$(BUILD_VERSION="${v}" tools/version.sh maven)"
  expect "go, BUILD_VERSION=${v}" "${major}.0.3" "$(BUILD_VERSION="${v}" ldflags_version)"
done
expect "maven, BUILD_VERSION=v0.${major}.0-dev" "${major}.0.0-SNAPSHOT" "$(BUILD_VERSION="v0.${major}.0-dev" tools/version.sh maven)"
expect "go, BUILD_VERSION=v${major}.0.0-rc1" "${major}.0.0-rc1" "$(BUILD_VERSION="v${major}.0.0-rc1" ldflags_version)"
for v in foo "${major}.0"; do
  checks=$((checks + 2))
  if BUILD_VERSION="${v}" tools/version.sh maven >/dev/null 2>&1; then
    echo "FAIL: maven accepted BUILD_VERSION=${v}"
    failures=$((failures + 1))
  fi
  if BUILD_VERSION="${v}" tools/build_version_flags.sh >/dev/null 2>&1; then
    echo "FAIL: build_version_flags.sh accepted BUILD_VERSION=${v}"
    failures=$((failures + 1))
  fi
done

# A source tarball: git fills in the tags of the commit it exports.
git_ commit -q --allow-empty -m change
for ref in "v${major}.0.10" HEAD; do
  dir="${work}/archive-${ref}"
  mkdir -p "${dir}"
  git_ archive "${ref}" | tar -x -C "${dir}"
  cd "${dir}"
  if [[ "${ref}" == HEAD ]]; then
    expect "maven, archive of an untagged commit" "${branch}.0-SNAPSHOT" "$(tools/version.sh maven)"
    expect "go, archive of an untagged commit" "" "$(ldflags_version)"
  else
    expect "maven, archive of a release" "${major}.0.10" "$(tools/version.sh maven)"
    expect "go, archive of a release" "${major}.0.10" "$(ldflags_version)"
  fi
  cd "${repo}"
done

# make ignores the exit status of $(shell): the Makefile has to stop the build
# when the version flags fail, rather than build the binaries without them.
cd "${ROOT}"
makefile="${work}/version.mk"
# shellcheck disable=SC2016 # make expands it.
printf 'include Makefile\nversion-flags:\n\t@echo "$(build_version_flags)"\n' >"${makefile}"
checks=$((checks + 1))
if BUILD_VERSION=foo make -s -f "${makefile}" version-flags >/dev/null 2>&1; then
  echo "FAIL: make built with BUILD_VERSION=foo"
  failures=$((failures + 1))
fi
expect "make, BUILD_VERSION=v0.${major}.3" "${major}.0.3" \
  "$(BUILD_VERSION="v0.${major}.3" make -s -f "${makefile}" version-flags | sed -n "s/.*servenv.buildVersion=\([^']*\)'.*/\1/p")"

if [[ "${failures}" -ne 0 ]]; then
  echo "${failures} of ${checks} version checks failed"
  exit 1
fi
echo "all ${checks} version checks passed"
