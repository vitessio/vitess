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
grep 'export-subst' "${ROOT}/.gitattributes" > "${repo}/.gitattributes" || true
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
# A clone without the dev tag has the Go module tags of old releases (v0.10.2
# in vitessio/vitess), which are not of branchVersion.
git_ tag "v0.$((major - 15)).2"
mvn_at "only an old major version's tag" "${branch}.0-SNAPSHOT"
expect "next release, no tags" "${branch}.0" "$(tools/version.sh next-release)"
# expect_failure DESCRIPTION COMMAND...
expect_failure() {
  checks=$((checks + 1))
  if "${@:2}" >/dev/null 2>&1; then
    echo "FAIL: $1: succeeded"
    failures=$((failures + 1))
  fi
}
expect_failure "latest release, no tags" tools/version.sh latest-release "v${major}.0"

git_ tag "v0.${major}.0-dev"
publish
mvn_at "at the dev tag" "${major}.0.0-SNAPSHOT"
expect "go, at the dev tag" "" "$(ldflags_version)"
git_ commit -q --allow-empty -m change
mvn_at "after the dev tag" "${major}.0.0-SNAPSHOT"
expect "next release, after the dev tag" "${major}.0.0" "$(tools/version.sh next-release)"

git_ tag "v${major}.0.0-rc1"
git_ tag "v0.${major}.0-rc1"
publish
mvn_at "at rc1" "${major}.0.0-rc1"
expect "go, at rc1" "${major}.0.0-rc1" "$(ldflags_version)"
expect "latest release, rc1" "v${major}.0.0-rc1" "$(tools/version.sh latest-release "v${major}.0")"
git_ commit -q --allow-empty -m change
mvn_at "after rc1" "${major}.0.0-SNAPSHOT"
expect "next release, after rc1" "${major}.0.0" "$(tools/version.sh next-release)"

git_ tag "v${major}.0.0"
git_ tag "v0.${major}.0"
publish
mvn_at "at the release" "${major}.0.0"
expect "go, at the release" "${major}.0.0" "$(ldflags_version)"
expect "latest release, the release after rc1" "v${major}.0.0" "$(tools/version.sh latest-release "v${major}.0")"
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
expect "latest release, .10" "v${major}.0.10" "$(tools/version.sh latest-release "v${major}.0")"
expect_failure "latest release, not a minor version" tools/version.sh latest-release "v${major}"

# A remote whose tags cannot be listed has to fail: no tags would give the first
# release of the branch, and no latest release.
expect_failure "next release, unreachable remote" tools/version.sh next-release "${work}/no-such-remote.git"
expect_failure "latest release, unreachable remote" tools/version.sh latest-release "v${major}.0" "${work}/no-such-remote.git"

# Release candidates count until the release, in version order.
next=$((major + 2))
git_ tag "v${next}.0.0-rc9"
git_ tag "v${next}.0.0-rc10"
publish
expect "latest release, rc10 after rc9" "v${next}.0.0-rc10" "$(tools/version.sh latest-release "v${next}.0")"
git_ tag "v${next}.0.0"
publish
expect "latest release, the release after rc10" "v${next}.0.0" "$(tools/version.sh latest-release "v${next}.0")"

git_ commit -q --allow-empty -m change
git_ tag "v${major}.0.12"
git_ tag "v0.${major}.12"
mvn_at "a release on HEAD" "${major}.0.12"
git_ tag -d "v0.${major}.12" >/dev/null
mvn_at "a release tag without its Go module tag" "${major}.0.12"
expect "go, a release tag without its Go module tag" "${major}.0.12" "$(ldflags_version)"
git_ tag -d "v${major}.0.12" >/dev/null
# Only releases of branchVersion count: tags of another major version are of
# another branch, or of an older one in a clone without the newest tags.
git_ tag "v$((major + 1)).0.0"
git_ tag "v0.$((major + 1)).0"
mvn_at "a release of another major version on HEAD" "${major}.0.11-SNAPSHOT"
expect "go, a release of another major version on HEAD" "" "$(ldflags_version)"
git_ tag -d "v$((major + 1)).0.0" "v0.$((major + 1)).0" >/dev/null

for v in "v${major}.0.3" "${major}.0.3" "v0.${major}.3"; do
  expect "maven, BUILD_VERSION=${v}" "${major}.0.3" "$(BUILD_VERSION="${v}" tools/version.sh maven)"
  expect "go, BUILD_VERSION=${v}" "${major}.0.3" "$(BUILD_VERSION="${v}" ldflags_version)"
done
expect "maven, BUILD_VERSION=v0.${major}.0-dev" "${major}.0.0-SNAPSHOT" "$(BUILD_VERSION="v0.${major}.0-dev" tools/version.sh maven)"
expect "go, BUILD_VERSION=v${major}.0.0-rc1" "${major}.0.0-rc1" "$(BUILD_VERSION="v${major}.0.0-rc1" ldflags_version)"
expect "go, BUILD_VERSION=v0.${major}.0-dev" "${major}.0.0-SNAPSHOT" "$(BUILD_VERSION="v0.${major}.0-dev" ldflags_version)"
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

# A source tarball: git fills the commit and its release tag into version.go,
# which the binaries read (TestResolveVersion, TestResolveGitRev).
archived() { sed -n "s/^[[:space:]]*$1 *= \"\(.*\)\"$/\1/p" go/vt/servenv/version.go; }
# shellcheck disable=SC2016 # The placeholder, as written.
expect "go, not archived" '$Format:%(describe:tags,match=v[1-9]*)$' "$(archived archiveRelease)"
git_ commit -q --allow-empty -m change
for ref in "v${major}.0.10" HEAD; do
  dir="${work}/archive-${ref}"
  commit=$(git rev-parse "${ref}^{commit}")
  mkdir -p "${dir}"
  git_ archive "${ref}" | tar -x -C "${dir}"
  cd "${dir}"
  expect "go, commit of the archive of ${ref}" "${commit}" "$(archived archiveCommit)"
  expect "go, version flags of the archive of ${ref}" "" "$(ldflags_version)"
  if [[ "${ref}" == HEAD ]]; then
    expect "maven, archive of an untagged commit" "${branch}.0-SNAPSHOT" "$(tools/version.sh maven)"
    # Not a release tag: archiveVersion refuses it.
    expect "go, release of an untagged commit" "$(git -C "${repo}" describe --tags --match 'v[1-9]*' HEAD)" "$(archived archiveRelease)"
  else
    expect "maven, archive of a release" "${major}.0.10" "$(tools/version.sh maven)"
    expect "go, release of an archived release" "v${major}.0.10" "$(archived archiveRelease)"
  fi
  cd "${repo}"
done

# tools/docker_minor_tags.sh against a fake registry: a release image has a
# digest made from its name unless it is MISSING, and imagetools create records
# the digest a tag points at.
cd "${repo}"
mkdir -p .github/workflows "${work}/bin" "${work}/registry"
cp "${ROOT}/.github/workflows/docker_build_images.yml" .github/workflows/
cp "${ROOT}/tools/docker_minor_tags.sh" tools/
cat >"${work}/bin/docker" <<'FAKE'
#!/bin/bash
set -euo pipefail
[[ "$1 $2" == "buildx imagetools" ]] || exit 2
stored() { echo "${REGISTRY}/${1//\//_}"; }
case "$3" in
  inspect)
    if [[ -f "$(stored "$4")" ]]; then
      printf '"%s"' "$(cat "$(stored "$4")")"
    elif [[ "$4" =~ :v[0-9]+\.[0-9]+\.[0-9] && "$4" != "${MISSING:-}" ]]; then
      printf '"sha256:%s"' "$(printf '%s' "$4" | sha256sum | cut -c1-64)"
    else
      echo "ERROR: $4: not found" >&2
      exit 1
    fi
    ;;
  create)
    [[ "$4" == --tag ]] || exit 2
    printf '%s' "${6#*@}" >"$(stored "$5")"
    echo "$5" >>"${REGISTRY}.log"
    ;;
  *) exit 2 ;;
esac
FAKE
chmod +x "${work}/bin/docker"
export REGISTRY="${work}/registry"
minor_tags() { PATH="${work}/bin:${PATH}" tools/docker_minor_tags.sh "$@" >/dev/null 2>&1; }
digest() { PATH="${work}/bin:${PATH}" docker buildx imagetools inspect "$1" --format x; }
created() { [[ -f "${REGISTRY}.log" ]] && wc -l <"${REGISTRY}.log" | tr -d ' ' || echo 0; }

expect "docker minor tags, first run succeeds" 0 "$(minor_tags "v${major}.0"; echo $?)"
# 2 vttestserver, 5 lite, and 14 components on 2 Debian versions plus the default.
expect "docker minor tags, every image and variant" 49 "$(created)"
expect "docker minor tags, lite" "$(digest "vitess/lite:v${major}.0.10")" "$(digest "vitess/lite:v${major}.0")"
expect "docker minor tags, lite flavor" "$(digest "vitess/lite:v${major}.0.10-mysql84")" "$(digest "vitess/lite:v${major}.0-mysql84")"
expect "docker minor tags, component" "$(digest "vitess/vtgate:v${major}.0.10-trixie")" "$(digest "vitess/vtgate:v${major}.0-trixie")"
expect "docker minor tags, default Debian" "$(digest "vitess/vtgate:v${major}.0.10")" "$(digest "vitess/vtgate:v${major}.0")"
minor_tags "v${major}.0"
expect "docker minor tags, a second run changes nothing" 49 "$(created)"
# A newer release whose images are not all pushed (its build failed or is still
# running) is an error, not a reason to keep or pick another release.
git_ tag "v${major}.0.11"
publish
expect "docker minor tags, missing image fails" 1 \
  "$(MISSING="vitess/vtgate:v${major}.0.11-trixie" minor_tags "v${major}.0"; echo $?)"
# Every image is looked up first: none moved, not even the ones before it.
expect "docker minor tags, missing image moves no tag" 49 "$(created)"
expect "docker minor tags, missing image keeps lite" "$(digest "vitess/lite:v${major}.0.10")" "$(digest "vitess/lite:v${major}.0")"
minor_tags "v${major}.0"
expect "docker minor tags, moved to the newer release" "$(digest "vitess/vtgate:v${major}.0.11")" "$(digest "vitess/vtgate:v${major}.0")"
expect_failure "docker minor tags, not a minor version" tools/docker_minor_tags.sh "v${major}"

# The version a binary reports, which servenv works out when it starts: a small
# command that prints it, built from a copy of this tree with the flags of
# 'make build' and with a plain 'go build'. -trimpath lets the copies share Go's
# build cache.
build="${work}/build"
src="${build}/vitess"
mkdir -p "${src}"
(
  cd "${ROOT}"
  git ls-files -z -- go.mod go.sum go tools .gitattributes |
    while IFS= read -r -d '' f; do [[ -e "${f}" ]] && printf '%s\0' "${f}"; done |
    tar --null -T - -cf -
) | tar -xf - -C "${src}"
probe_main='package main

import (
	"fmt"

	"vitess.io/vitess/go/vt/servenv"
)

func main() { fmt.Println(servenv.AppVersion.String()) }
'
mkdir -p "${src}/go/cmd/versionprobe"
printf '%s' "${probe_main}" >"${src}/go/cmd/versionprobe/main.go"

# probe DIR PACKAGE [make]: prints "VERSION REVISION", as the command built in DIR
# reports them.
probe() {
  local flags=""
  if [[ "${3:-}" == make ]]; then
    flags=$(cd "$1" && tools/build_version_flags.sh) || return 1
  fi
  (cd "$1" && env -u BUILD_NUMBER go build -trimpath -ldflags "${flags}" -o "${build}/probe" "$2") || return 1
  "${build}/probe" | sed -n 's/^Version: \([^ ]*\) .*Git revision \([^ ]*\) .*/\1 \2/p'
}
# expect_binary DESCRIPTION WANT DIR [PACKAGE]: with both builds.
expect_binary() {
  local how
  for how in go make; do
    expect "binary (${how} build), $1" "$2" "$(probe "$3" "${4:-./go/cmd/versionprobe}" "${how}")"
  done
}

cd "${src}"
git_ init -q
git_ add -A
git_ commit -qm vitess
commit=$(git rev-parse HEAD)
git_ tag "v0.$((major - 15)).2"
expect_binary "only an old major version's tag" "${branch}.0-SNAPSHOT ${commit}" "${src}"
git_ tag "v${major}.0.1"
git_ tag "v0.${major}.1"
expect_binary "at a release" "${major}.0.1 ${commit}" "${src}"
git_ commit -q --allow-empty -m change
expect_binary "a commit after a release" "${major}.0.2-SNAPSHOT $(git rev-parse HEAD)" "${src}"

# A source tarball, alone, and inside another repository with tags of its own,
# of this major version so that only the repository decides.
mkdir -p "${build}/archive" "${build}/outer/vitess" "${build}/outer/untagged"
git_ archive "v${major}.0.1" | tar -x -C "${build}/archive"
git_ archive "v${major}.0.1" | tar -x -C "${build}/outer/vitess"
git_ archive HEAD | tar -x -C "${build}/outer/untagged"
expect_binary "archive of a release" "${major}.0.1 ${commit}" "${build}/archive"
cd "${build}/outer"
git_ init -q
git_ add -A
git_ commit -qm outer
git_ tag "v${major}.0.9"
git_ tag "v0.${major}.9"
expect_binary "archive of a release inside another repository" "${major}.0.1 ${commit}" "${build}/outer/vitess"
expect "maven, archive of an untagged commit inside another repository" "${branch}.0-SNAPSHOT" \
  "$(cd "${build}/outer/untagged" && tools/version.sh maven)"
expect "go, version flags of an untagged commit inside another repository" "" \
  "$(cd "${build}/outer/untagged" && ldflags_version)"

# A program in another module that imports servenv, with a tag of its own (of
# this major version, so that only the module decides): its version says nothing
# about Vitess, which it takes from a directory here.
tool="${build}/tool"
mkdir -p "${tool}"
cd "${tool}"
printf 'module example.com/tool\n\ngo %s\n\nrequire vitess.io/vitess v0.%s.1\n\nreplace vitess.io/vitess => ../vitess\n' \
  "$(sed -n 's/^go //p' "${src}/go.mod")" "${major}" >go.mod
cp "${src}/go.sum" .
printf '%s' "${probe_main}" >main.go
GOFLAGS=-mod=mod go mod tidy >/dev/null 2>&1
git_ init -q
git_ add -A
git_ commit -qm tool
git_ tag "v0.${major}.9"
expect "binary of another module" "${branch}.0-SNAPSHOT" "$(probe "${tool}" . | cut -d' ' -f1)"
cd "${ROOT}"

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
