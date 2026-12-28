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

# Self-test for the release tooling in tools/release. It exercises the pure
# helpers in lib.sh against a throwaway git repository built from the files
# of this checkout, so it needs no network access and no GitHub credentials
# beyond what Maven needs to download the versions plugin.
#
# Usage: tools/release/selftest.sh
# Set SELFTEST_SKIP_JAVA=1 to skip the Maven-backed checks where mvn is
# unavailable; the skip is reported, never silent.

set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SELF_DIR}/../.." && pwd)"

# shellcheck source=tools/release/lib.sh
source "${SELF_DIR}/lib.sh"

failures=0
checks=0

pass() {
  checks=$((checks + 1))
}

fail() {
  checks=$((checks + 1))
  failures=$((failures + 1))
  echo "FAIL: $*" >&2
}

assert_eq() {
  local expected="$1" actual="$2" what="$3"
  if [ "${expected}" = "${actual}" ]; then
    pass
  else
    fail "${what}: expected '${expected}', got '${actual}'"
  fi
}

assert_fails() {
  local what="$1"
  shift
  if ( "$@" ) >/dev/null 2>&1; then
    fail "${what}: expected failure, but it succeeded"
  else
    pass
  fi
}

# Build a fixture repository holding copies of every file the release commit
# touches, plus a synthetic examples/compose tree because main no longer
# carries one while the supported release branches still do.
make_fixture() {
  local dir="$1"
  mkdir -p "${dir}"
  (
    cd "${REPO_ROOT}"
    mkdir -p "${dir}/go/vt/servenv" "${dir}/examples/compose/vtcompose"
    cp go/vt/servenv/version.go "${dir}/go/vt/servenv/version.go"
    cp -r examples/operator "${dir}/examples/operator"
    # main's examples use latest until a release branch is cut; release
    # branches carry release tags, the only ones the release commit retags.
    sed -i -E 's#vitess/(lite|vtadmin):latest#vitess/\1:v23.0.5#g' "${dir}"/examples/operator/*.yaml
    find java -name pom.xml | while IFS= read -r pom; do
      mkdir -p "${dir}/$(dirname "${pom}")"
      cp "${pom}" "${dir}/${pom}"
    done
  )
  cat > "${dir}/examples/compose/docker-compose.yml" <<'EOF'
services:
  vtctld:
    image: vitess/lite:v23.0.5
  vtgate:
    image: "vitess/lite:v23.0.5"
  vtadmin:
    image: vitess/vtadmin:v23.0.5 # and vitess/lite:v23.0.5
EOF
  cat > "${dir}/examples/compose/vtcompose/vtcompose.go" <<'EOF'
package main

const tmpl = `
    image: vitess/lite:v23.0.5
`
EOF
  (
    cd "${dir}"
    git init -q
    git config user.name "selftest"
    git config user.email "selftest@example.com"
    git add -A
    git commit -q -m "fixture"
  )
}

# Every vitess/lite and vitess/vtadmin reference in the example files that
# the release commit is allowed to touch.
example_image_tags() {
  local dir="$1"
  local dirs=("${dir}/examples/operator")
  if [ -d "${dir}/examples/compose" ]; then
    dirs+=("${dir}/examples/compose")
  fi
  grep -rhoE 'vitess/(lite|vtadmin):[^[:space:]"'"'"'`]+' --include='*.yaml' --include='*.yml' --include='*.go' "${dirs[@]}" \
    | sed -E 's#^vitess/(lite|vtadmin):##' | sort -u
}

FIXTURE="$(mktemp -d)"
trap 'rm -rf "${FIXTURE}"' EXIT
make_fixture "${FIXTURE}"

echo "== version helpers"
assert_eq "23 0 7" "$(version_parse 23.0.7-SNAPSHOT)" "version_parse strips -SNAPSHOT"
assert_eq "23 0 7" "$(version_parse 23.0.7)" "version_parse of a release version"
assert_fails "version_parse rejects a tag" version_parse v23.0.7
assert_fails "version_parse rejects an rc" version_parse 23.0.0-rc1
assert_fails "version_parse rejects garbage" version_parse "23.0.7; rm -rf /"
assert_eq "23.0.8" "$(next_patch_version 23.0.7)" "next_patch_version"
assert_eq "23.0.6" "$(previous_patch_version 23.0.7)" "previous_patch_version"
assert_fails "previous_patch_version rejects a GA version" previous_patch_version 23.0.0
assert_eq "23" "$(release_branch_major release-23.0)" "release_branch_major"
assert_fails "release_branch_major rejects main" release_branch_major main
assert_fails "release_branch_major rejects a minor branch" release_branch_major release-23.1
# A failure inside $(...) must stop the caller, not hand it partial output.
# shellcheck disable=SC2016 # expanded by the inner shell
assert_fails "next_patch_version of garbage fails inside a command substitution" \
  bash -c 'source "$1"; v="$(next_patch_version garbage)"; echo "${v}"' _ "${SELF_DIR}/lib.sh"

echo "== latest computation"
tags=$'refs/tags/v22.0.0\nrefs/tags/v23.0.0\nrefs/tags/v24.0.0\nrefs/tags/v24.0.3\nrefs/tags/v25.0.0-rc1\nrefs/tags/v9.0.0'
assert_eq "true" "$(is_highest_ga_major 24 "${tags}")" "24 is the highest GA while 25 only has a release candidate"
assert_eq "false" "$(is_highest_ga_major 25 "${tags}")" "25 is not latest before its GA"
assert_eq "false" "$(is_highest_ga_major 23 "${tags}")" "23 is not the highest"
assert_eq "false" "$(is_highest_ga_major 9 "${tags}")" "9 is not the highest (numeric, not lexical)"
patch_tags="$(printf 'refs/tags/%s\n' v23.0.0 v23.0.9 v24.0.0 v24.0.6 'v24.0.6^{}' v24.0.7 v25.0.0-rc1)"
assert_eq "true" "$(is_latest_release 24.0.7 "${patch_tags}")" "the newest patch of the highest GA major is latest"
assert_eq "true" "$(is_latest_release 24.0.8 "${patch_tags}")" "a new patch of the highest GA major is latest"
assert_eq "false" "$(is_latest_release 24.0.6 "${patch_tags}")" "an older patch published again is not latest"
assert_eq "false" "$(is_latest_release 23.0.10 "${patch_tags}")" "a patch of an older major is not latest"
tags+=$'\nrefs/tags/v25.0.0'
assert_eq "false" "$(is_highest_ga_major 24 "${tags}")" "24 is no longer latest once 25.0.0 ships"
assert_eq "true" "$(is_highest_ga_major 25 "${tags}")" "25 is latest once 25.0.0 ships"
assert_fails "is_highest_ga_major rejects a tag list without GA tags" is_highest_ga_major 24 "refs/tags/v25.0.0-rc1"

echo "== version.go"
main_version="$(read_version_go "${FIXTURE}")"
assert_eq "$(sed -n 's/^const versionName = "\(.*\)"$/\1/p' "${REPO_ROOT}/go/vt/servenv/version.go")" "${main_version}" "read_version_go matches the checkout"
update_version_go "${FIXTURE}" 23.0.7
assert_eq "23.0.7" "$(read_version_go "${FIXTURE}")" "update_version_go rewrites the constant"
assert_eq "go/vt/servenv/version.go" "$(git -C "${FIXTURE}" diff --name-only)" "update_version_go touches only version.go"
assert_eq "1" "$(git -C "${FIXTURE}" diff --numstat | awk '{print $1}')" "update_version_go changes one line"
update_version_go "${FIXTURE}" 23.0.8-SNAPSHOT
assert_eq "23.0.8-SNAPSHOT" "$(read_version_go "${FIXTURE}")" "update_version_go accepts a SNAPSHOT version"
git -C "${FIXTURE}" checkout -q -- .

echo "== examples"
update_examples "${FIXTURE}" 23.0.7
assert_eq "v23.0.7" "$(example_image_tags "${FIXTURE}")" "every lite/vtadmin reference in the examples reads v23.0.7"
assert_eq "" "$(git -C "${FIXTURE}" diff --name-only -- examples/operator/README.md examples/operator/operator.yaml)" "README.md and operator.yaml are untouched"
assert_eq "" "$(find "${FIXTURE}/examples" -name '*.bak')" "no backup files are left behind"
assert_eq "1" "$(grep -c 'planetscale/vitess-operator:latest' "${FIXTURE}/examples/operator/operator.yaml")" "the operator image is untouched"
changed="$(git -C "${FIXTURE}" diff --name-only | sort)"
expected_changed="$( (cd "${FIXTURE}" && for f in examples/operator/*.yaml; do [ "${f}" != examples/operator/operator.yaml ] && echo "${f}"; done; echo examples/compose/docker-compose.yml; echo examples/compose/vtcompose/vtcompose.go) | sort)"
assert_eq "${expected_changed}" "${changed}" "update_examples touches exactly the example files carrying image tags"
git -C "${FIXTURE}" checkout -q -- .

# shellcheck disable=SC2016 # a literal compose variable
for tag in 'latest' '${VITESS_TAG:-latest}' 'v23.0.5-mysql80' 'mysql80'; do
  printf '    image: vitess/lite:%s\n' "${tag}" >> "${FIXTURE}/examples/compose/docker-compose.yml"
  assert_fails "an example image tagged ${tag} fails the release" update_examples "${FIXTURE}" 23.0.7
  assert_eq "" "$(git -C "${FIXTURE}" diff --name-only -- examples/operator)" "a refused retag of ${tag} changes no example"
  git -C "${FIXTURE}" checkout -q -- .
done
assert_eq "  image: vitess/lite:v23.0.7 # vitess/vtadmin:v23.0.7\"" \
  "$(retag_line '  image: vitess/lite:v23.0.5 # vitess/vtadmin:v23.0.5"' 23.0.7)" "retag_line moves every release tag on a line"
assert_eq "image: vitess/lite:latest" "$(retag_line 'image: vitess/lite:latest' 23.0.7)" "retag_line leaves other tags alone"
assert_eq "image: vitess/lite:v23.0.5-mysql80" "$(retag_line 'image: vitess/lite:v23.0.5-mysql80' 23.0.7)" "retag_line leaves a suffixed tag alone"

echo "== examples without a compose tree"
rm -r "${FIXTURE}/examples/compose"
update_examples "${FIXTURE}" 23.0.7
assert_eq "v23.0.7" "$(example_image_tags "${FIXTURE}")" "update_examples works when examples/compose is absent"
git -C "${FIXTURE}" checkout -q -- .

echo "== java"
if [ "${SELFTEST_SKIP_JAVA:-0}" = "1" ]; then
  echo "SKIP: SELFTEST_SKIP_JAVA=1, not exercising update_java and read_pom_version"
else
  assert_eq "${main_version}" "$(read_pom_version "${FIXTURE}")" "read_pom_version matches version.go on the checkout"
  update_java "${FIXTURE}" 23.0.7
  assert_eq "23.0.7" "$(read_pom_version "${FIXTURE}")" "update_java rewrites the parent version"
  for pom in java/pom.xml java/client/pom.xml java/example/pom.xml java/grpc-client/pom.xml java/jdbc/pom.xml; do
    assert_eq "1" "$(grep -c '<version>23.0.7</version>' "${FIXTURE}/${pom}")" "${pom} carries the new version exactly once"
  done
  assert_eq "$(printf '%s\n' java/client/pom.xml java/example/pom.xml java/grpc-client/pom.xml java/jdbc/pom.xml java/pom.xml)" \
    "$(git -C "${FIXTURE}" diff --name-only | sort)" "update_java touches exactly the five poms"
  assert_eq "" "$(find "${FIXTURE}/java" -name 'pom.xml.versionsBackup')" "update_java leaves no backup poms"
  git -C "${FIXTURE}" checkout -q -- .
fi

echo "== path allowlists"
assert_eq "" "$(check_release_paths changelog/23.0/23.0.7/changelog.md changelog/23.0/README.md examples/operator/101_initial_cluster.yaml examples/compose/docker-compose.yml go/vt/servenv/version.go java/pom.xml java/client/pom.xml)" "the release commit paths are allowed"
assert_eq ".github/workflows/code_freeze.yml" "$(check_release_paths go/vt/servenv/version.go .github/workflows/code_freeze.yml || true)" "a workflow file is reported"
assert_fails "check_release_paths fails on a disallowed path" check_release_paths go/vt/vtgate/vtgate.go
assert_eq "" "$(check_back_to_dev_paths go/vt/servenv/version.go java/pom.xml java/jdbc/pom.xml)" "the back-to-dev paths are allowed"
assert_fails "check_back_to_dev_paths rejects changelog changes" check_back_to_dev_paths changelog/23.0/README.md

echo "== pull request set reconciliation"
milestone='[{"number":1,"title":"a"},{"number":2,"title":"b"},{"number":4,"title":"d"}]'
branch='[{"number":2,"title":"b","milestone":"v1.0.1"},{"number":3,"title":"c","milestone":"v1.0.0"},{"number":4,"title":"d","milestone":"v1.0.1"}]'
assert_eq "1" "$(pr_set_diff "${milestone}" "${branch}" | jq -r '.only_in_milestone[].number')" "PR in the milestone but not on the branch"
assert_eq "3" "$(pr_set_diff "${milestone}" "${branch}" | jq -r '.only_on_branch[].number')" "PR on the branch but not in the milestone"
assert_eq "v1.0.0" "$(pr_set_diff "${milestone}" "${branch}" | jq -r '.only_on_branch[].milestone')" "the stray PR reports its actual milestone"
assert_eq "true" "$(pr_set_diff "${milestone}" "${milestone}" | jq -r '.matches')" "identical sets match"
assert_eq "false" "$(pr_set_diff "${milestone}" "${branch}" | jq -r '.matches')" "different sets do not match"

echo "== pull request number in a squash commit subject"
assert_eq "21651" "$(subject_pr_number "[release-24.0] ci: warm caches (#21614) (#21651)")" "the last (#N) of a backport subject"
assert_eq "" "$(subject_pr_number "Revert (#21651) and more")" "a (#N) that does not end the subject"
assert_eq "" "$(subject_pr_number "[release-24.0] Bump to v24.0.6-SNAPSHOT")" "no number"

echo "== pull requests behind a commit"
api_response='[
  {"number":7,"title":"backport","merged_at":"2026-01-01T00:00:00Z","base":{"ref":"release-23.0"},"user":{"login":"vitess-bot[bot]","type":"Bot"},"labels":[{"name":"Type: Bug","color":"x"}],"milestone":{"title":"v23.0.9"}},
  {"number":8,"title":"by hand","merged_at":"2026-01-01T00:00:00Z","base":{"ref":"release-23.0"},"user":{"login":"alice","type":"User"},"labels":[],"milestone":null},
  {"number":9,"title":"original on main","merged_at":"2026-01-01T00:00:00Z","base":{"ref":"main"},"user":{"login":"alice","type":"User"},"labels":[],"milestone":null},
  {"number":10,"title":"closed","merged_at":null,"base":{"ref":"release-23.0"},"user":{"login":"alice","type":"User"},"labels":[],"milestone":null},
  {"number":11,"title":"later backport based on this commit","merged_at":"2026-01-02T00:00:00Z","merge_commit_sha":"def456","base":{"ref":"release-23.0"},"user":{"login":"alice","type":"User"},"labels":[],"milestone":null}
]'
api_response="$(jq -c 'map(if has("merge_commit_sha") then . else .merge_commit_sha = "abc123" end)' <<< "${api_response}")"
pulls="$(commit_pull_requests abc123 release-23.0 <<< "${api_response}")"
assert_eq "abc123" "$(jq -r '.commit' <<< "${pulls}")" "the commit is recorded"
assert_eq "7 8" "$(jq -r '[.pulls[].number] | join(" ")' <<< "${pulls}")" "only pull requests merged into the branch as this commit are kept"
assert_eq "app/vitess-bot alice" "$(jq -r '[.pulls[].author.login] | join(" ")' <<< "${pulls}")" "a bot author uses the app/<slug> login"
assert_eq "v23.0.9 none" "$(jq -r '[.pulls[].milestone] | join(" ")' <<< "${pulls}")" "the milestone is recorded"
assert_eq '[{"name":"Type: Bug"}]' "$(jq -c '.pulls[0].labels' <<< "${pulls}")" "labels are reduced to their name"
assert_eq "0" "$(commit_pull_requests abc123 release-23.0 <<< '[]' | jq -r '.pulls | length')" "a commit without a pull request yields none"

echo "== pull requests of a range of commits"
LOOKUP_DIR="$(mktemp -d)"
git -C "${LOOKUP_DIR}" init -q
declare -A lookup_commit=()
for n in 21 22 23 24; do
  git -C "${LOOKUP_DIR}" -c user.name=t -c user.email=t@example.com commit -q --allow-empty -m "change ${n} (#${n})"
  lookup_commit[${n}]="$(git -C "${LOOKUP_DIR}" rev-parse HEAD)"
done
# gh api stub: commits/<sha>/pulls finds nothing, as it does for some
# release-branch commits, so each pull request comes from its subject;
# #24 is an issue, which the pulls endpoint does not find. FAIL_LOOKUP
# names a commit whose lookup fails.
gh() {
  local path="$2" n
  case "${path}" in
    */commits/*/pulls)
      [ "${path}" != "repos/o/r/commits/${FAIL_LOOKUP:-}/pulls" ] || return 1
      echo '[]'
      ;;
    */issues/24)
      echo '{"number": 24}'
      ;;
    */issues/*)
      jq -cn --argjson n "${path##*/}" '{number: $n, pull_request: {}}'
      ;;
    */pulls/24)
      return 1
      ;;
    */pulls/*)
      n="${path##*/}"
      jq -cn --argjson n "${n}" --arg sha "${lookup_commit[${n}]}" \
        '{number: $n, title: "t", merged_at: "x", merge_commit_sha: $sha, base: {ref: "release-24.0"}, labels: [], user: {login: "a", type: "User"}, milestone: null}'
      ;;
    *) return 1 ;;
  esac
}
lookup() {
  (cd "${LOOKUP_DIR}" && list_commit_pull_requests o/r release-24.0 "${lookup_commit[21]}" "${lookup_commit[22]}" "${lookup_commit[23]}" "${lookup_commit[24]}")
}
assert_eq "21 22 23 none" "$(lookup | jq -sr 'map(.pulls[0].number // "none") | join(" ")')" \
  "every commit gets the pull request named in its subject, and a subject naming an issue none"
FAIL_LOOKUP="${lookup_commit[22]}"
assert_fails "a failed lookup of a middle commit fails the listing" lookup
unset FAIL_LOOKUP
unset -f gh
rm -rf "${LOOKUP_DIR}"

echo "== back-to-dev commit recognition"
# shellcheck disable=SC2016 # the backticks are Markdown, not a command
assert_eq '[release-23.0] Bump to `v23.0.10-SNAPSHOT` after the `v23.0.9` release' \
  "$(back_to_dev_subject release-23.0 23.0.10 v23.0.9)" "back_to_dev_subject"
assert_eq '[]' "$(json_strings)" "json_strings without arguments"
assert_eq '["a","b c"]' "$(json_strings a "b c")" "json_strings keeps each argument whole"
HISTORY="$(mktemp -d)"
(
  cd "${HISTORY}"
  git init -q
  git config user.name "selftest"
  git config user.email "selftest@example.com"
  mkdir -p go/vt/servenv java/client go/vt/vtgate
  echo 'const versionName = "23.0.9"' > go/vt/servenv/version.go
  echo '<version>23.0.9</version>' > java/client/pom.xml
  echo 'package vtgate' > go/vt/vtgate/vtgate.go
  git add -A
  git commit -q -m "[release-23.0] Release of \`v23.0.9\`"
)
subject="$(back_to_dev_subject release-23.0 23.0.10 v23.0.9)"
in_history() {
  (cd "${HISTORY}" && "$@")
}
bump_in_history() {
  local message="$1" new_version="$2"
  shift 2
  (
    cd "${HISTORY}"
    sed -i "s/23\.0\.9/${new_version}/" go/vt/servenv/version.go java/client/pom.xml
    for file in "$@"; do
      echo "// $RANDOM" >> "${file}"
    done
    git add -A
    git commit -q -s -m "${message}"
    git rev-parse HEAD
  )
}
is_bump() {
  in_history is_back_to_dev_commit "$1" "${prev}" "$2" 23.0.9 23.0.10-SNAPSHOT
}
prev="$(in_history git rev-parse HEAD)"
good="$(bump_in_history "${subject}" 23.0.10-SNAPSHOT)"
if is_bump "${good}" "${subject}"; then pass; else fail "the back-to-dev commit right after the release commit is recognised"; fi
assert_fails "a back-to-dev commit of another release is not recognised" is_bump "${good}" "$(back_to_dev_subject release-23.0 23.0.9 v23.0.8)"
later="$(bump_in_history "${subject}" 23.0.10-SNAPSHOT go/vt/servenv/version.go)"
assert_fails "a commit with the subject but not right after the release commit is not recognised" is_bump "${later}" "${subject}"
in_history git reset -q --hard "${prev}"
code="$(bump_in_history "${subject}" 23.0.10-SNAPSHOT go/vt/vtgate/vtgate.go)"
assert_fails "a commit with the subject that also changes code is not recognised" is_bump "${code}" "${subject}"
in_history git reset -q --hard "${prev}"
pom="$(bump_in_history "${subject}" 23.0.10-SNAPSHOT java/client/pom.xml)"
assert_fails "a bump that also changes a pom otherwise is not recognised" is_bump "${pom}" "${subject}"
in_history git reset -q --hard "${prev}"
wrong="$(bump_in_history "${subject}" 23.0.11-SNAPSHOT)"
assert_fails "a bump to another version is not recognised" is_bump "${wrong}" "${subject}"
in_history git reset -q --hard "${prev}"
other="$(bump_in_history "fix the version" 23.0.10-SNAPSHOT)"
assert_fails "a version bump with another subject is not recognised" is_bump "${other}" "${subject}"
in_history git reset -q --hard "${prev}"
empty_commit="$(in_history git commit -q --allow-empty -m "${subject}" && in_history git rev-parse HEAD)"
assert_fails "an empty commit with the subject is not recognised" is_bump "${empty_commit}" "${subject}"
in_history git tag -a -m "v23.0.9" v23.0.9 "${prev}"
assert_eq "${prev}" "$(in_history git rev-parse "$(in_history git rev-parse v23.0.9)^{commit}")" "an annotated tag peels to the release commit"
rm -rf "${HISTORY}"

echo "== release commit checks"
REPO_DIR="$(mktemp -d)"
in_repo() {
  (cd "${REPO_DIR}" && "$@")
}
(
  cd "${REPO_DIR}"
  git init -q
  git config user.name "selftest"
  git config user.email "selftest@example.com"
  mkdir -p go/vt/servenv java/client examples/operator changelog/24.0 go/vt/vtgate
  printf 'package servenv\n\nconst versionName = "24.0.6-SNAPSHOT"\n' > go/vt/servenv/version.go
  printf '<version>24.0.6-SNAPSHOT</version>\n' > java/client/pom.xml
  printf -- '---\n  image: vitess/lite:v24.0.5\n  operator: planetscale/vitess-operator:v2.17.1\n' > examples/operator/101_initial_cluster.yaml
  printf '# Changelogs\n' > changelog/24.0/README.md
  printf 'package vtgate\n' > go/vt/vtgate/vtgate.go
  git add -A
  git commit -q -m base
)
release_base="$(in_repo git rev-parse HEAD)"
# make_release EDIT...: the release commit prepare.sh makes, plus the extra
# shell EDITs, as a new commit on the base.
make_release() {
  (
    cd "${REPO_DIR}"
    git checkout -q --detach "${release_base}"
    update_version_go . 24.0.6
    sed -i 's/24.0.6-SNAPSHOT/24.0.6/' java/client/pom.xml
    update_examples . 24.0.6
    mkdir -p changelog/24.0/24.0.6
    echo "# Changelog" > changelog/24.0/24.0.6/changelog.md
    echo "# Release notes" > changelog/24.0/24.0.6/release_notes.md
    echo "- [24.0.6](24.0.6)" >> changelog/24.0/README.md
    for edit in "$@"; do
      eval "${edit}"
    done
    git add -A
    git commit -q -m release
    git rev-parse HEAD
  )
}
good_release="$(make_release)"
if in_repo check_release_commit "${release_base}" "${good_release}" 24.0.6 >/dev/null; then pass; else fail "the release commit prepare.sh makes passes"; fi
assert_fails "a release commit for another version fails" in_repo check_release_commit "${release_base}" "${good_release}" 24.0.7
assert_fails "code added to version.go fails" in_repo check_release_commit "${release_base}" \
  "$(make_release 'echo "func init() {}" >> go/vt/servenv/version.go')" 24.0.6
assert_fails "a changed line in version.go fails" in_repo check_release_commit "${release_base}" \
  "$(make_release 'sed -i "s/package servenv/package main/" go/vt/servenv/version.go')" 24.0.6
assert_fails "another image in the examples fails" in_repo check_release_commit "${release_base}" \
  "$(make_release 'sed -i "s/v2.17.1/v2.17.2/" examples/operator/101_initial_cluster.yaml')" 24.0.6
assert_fails "a changed code file fails" in_repo check_release_commit "${release_base}" \
  "$(make_release 'echo "// x" >> go/vt/vtgate/vtgate.go')" 24.0.6
assert_fails "an extra file under changelog/ fails" in_repo check_release_commit "${release_base}" \
  "$(make_release 'echo x > changelog/24.0/24.0.6/extra.md')" 24.0.6
assert_fails "an executable release notes file fails" in_repo check_release_commit "${release_base}" \
  "$(make_release 'chmod +x changelog/24.0/24.0.6/release_notes.md')" 24.0.6
assert_fails "a deleted file fails" in_repo check_release_commit "${release_base}" \
  "$(make_release 'git rm -q go/vt/vtgate/vtgate.go')" 24.0.6
assert_fails "a release commit on another parent fails" in_repo check_release_commit "${good_release}" "${good_release}" 24.0.6
assert_fails "a deleted --- line fails" in_repo check_release_commit "${release_base}" \
  "$(make_release 'sed -i "/^---$/d" examples/operator/101_initial_cluster.yaml')" 24.0.6
assert_fails "an added ++ line fails" in_repo check_release_commit "${release_base}" \
  "$(make_release 'echo "++x" >> go/vt/servenv/version.go')" 24.0.6
assert_fails "a version line moved to another file fails" in_repo check_release_commit "${release_base}" \
  "$(make_release 'sed -i "/<version>/d" java/client/pom.xml' 'echo "<version>24.0.6</version>" >> go/vt/servenv/version.go')" 24.0.6
assert_fails "a binary change in an example fails" in_repo check_release_commit "${release_base}" \
  "$(make_release 'printf "\\0\\1" >> examples/operator/101_initial_cluster.yaml')" 24.0.6
# make_back_to_dev RELEASE [FILES]: the back-to-dev commit prepare.sh makes
# on RELEASE, bumping only the given version files (default: both).
make_back_to_dev() {
  local release="$1" files="${2:-version.go pom.xml}"
  (
    cd "${REPO_DIR}"
    git checkout -q --detach "${release}"
    [[ " ${files} " != *" version.go "* ]] || update_version_go . 24.0.7-SNAPSHOT
    [[ " ${files} " != *" pom.xml "* ]] || sed -i 's/24.0.6/24.0.7-SNAPSHOT/' java/client/pom.xml
    git add -A
    git commit -q -m back-to-dev
    git rev-parse HEAD
  )
}
good_back_to_dev="$(make_back_to_dev "${good_release}")"
if in_repo check_back_to_dev_commit "${good_release}" "${good_back_to_dev}" 24.0.6 24.0.7 >/dev/null; then pass; else fail "the back-to-dev commit prepare.sh makes passes"; fi
assert_fails "a back-to-dev commit to another version fails" in_repo check_back_to_dev_commit "${good_release}" "${good_back_to_dev}" 24.0.6 24.0.8
assert_fails "a back-to-dev commit on another parent fails" in_repo check_back_to_dev_commit "${release_base}" "${good_back_to_dev}" 24.0.6 24.0.7
assert_fails "a back-to-dev commit that leaves version.go fails" in_repo check_back_to_dev_commit "${good_release}" \
  "$(make_back_to_dev "${good_release}" pom.xml)" 24.0.6 24.0.7

echo "== release contents"
# What publish.yml requires of the tag: check_release_commit alone accepts
# a release commit without the version bump or without the release notes.
unbumped_release="$(make_release 'sed -i "s/\"24.0.6\"/\"24.0.6-SNAPSHOT\"/" go/vt/servenv/version.go')"
notes_less_release="$(make_release 'rm changelog/24.0/24.0.6/release_notes.md')"
if in_repo check_release_contents "${good_release}" 24.0.6 >/dev/null; then pass; else fail "the release commit prepare.sh makes is a release"; fi
assert_fails "a release commit that leaves version.go is not a release" in_repo check_release_contents "${unbumped_release}" 24.0.6
assert_fails "a release commit without release notes is not a release" in_repo check_release_contents "${notes_less_release}" 24.0.6
assert_fails "a release commit without a changelog is not a release" in_repo check_release_contents \
  "$(make_release 'rm changelog/24.0/24.0.6/changelog.md')" 24.0.6
assert_fails "a release commit of another version is not a release" in_repo check_release_contents "${good_release}" 24.0.7

echo "== verify"
# verify.sh against the commits that a bundle brought in as refs/release/*.
# run_verify RELEASE BACK_TO_DEV KEY=VALUE...: the bundle holds RELEASE and
# BACK_TO_DEV, which prepare reported, overridden by the assignments.
run_verify() {
  local release="$1" back_to_dev="$2"
  shift 2
  in_repo git update-ref refs/release/release "${release}"
  in_repo git update-ref refs/release/back-to-dev "${back_to_dev}"
  in_repo env BASE_SHA="${release_base}" RELEASE_SHA="${release}" BACK_TO_DEV_SHA="${back_to_dev}" VERSION=24.0.6 NEXT_VERSION=24.0.7 \
    OUT_DIR="${REPO_DIR}/.verify-out" GITHUB_STEP_SUMMARY= "$@" "${SELF_DIR}/verify.sh"
}
if run_verify "${good_release}" "${good_back_to_dev}" >/dev/null 2>&1; then pass; else fail "the commits prepare.sh makes pass verify"; fi
assert_fails "a bundle that holds another release commit than prepare reported fails verify" \
  run_verify "${good_release}" "${good_back_to_dev}" RELEASE_SHA="${notes_less_release}"
assert_fails "a release commit without release notes fails verify" \
  run_verify "${notes_less_release}" "$(make_back_to_dev "${notes_less_release}")"
assert_fails "a release commit that leaves version.go fails verify" \
  run_verify "${unbumped_release}" "$(make_back_to_dev "${unbumped_release}" pom.xml)"
in_repo git update-ref -d refs/release/release
in_repo git update-ref -d refs/release/back-to-dev

echo "== check-tag"
# check-tag.sh in an empty repository against a remote that holds the
# release branch and the tags given to tag_remote.
TAG_DIR="$(mktemp -d)"
TAG_REMOTE="${TAG_DIR}/remote.git"
# tag_remote BRANCH_TIP COMMIT [GO_COMMIT]: release-24.0 at BRANCH_TIP, and
# v24.0.6 and v0.24.6 on COMMIT, or v0.24.6 on GO_COMMIT.
tag_remote() {
  rm -rf "${TAG_REMOTE}"
  git init -q --bare "${TAG_REMOTE}"
  in_repo git push -q "${TAG_REMOTE}" "$1:refs/heads/release-24.0" "$2:refs/tags/v24.0.6" "${3:-$2}:refs/tags/v0.24.6"
}
# shellcheck disable=SC2120 # assert_fails passes the arguments
run_check_tag() {
  rm -rf "${TAG_DIR}/clone"
  git init -q "${TAG_DIR}/clone"
  (cd "${TAG_DIR}/clone" && env TAG=v24.0.6 REMOTE="file://${TAG_REMOTE}" GITHUB_OUTPUT="${TAG_DIR}/output" "$@" "${SELF_DIR}/check-tag.sh")
}
tag_remote "${good_back_to_dev}" "${good_release}"
rm -f "${TAG_DIR}/output"
if run_check_tag >/dev/null 2>&1; then pass; else fail "a pushed release passes check-tag"; fi
assert_eq "$(printf 'version=24.0.6\nrelease_branch=release-24.0\nsha=%s\ngo_tag=v0.24.6\nnotes_path=changelog/24.0/24.0.6/release_notes.md' "${good_release}")" \
  "$(cat "${TAG_DIR}/output" 2>/dev/null)" "check-tag derives what publishing needs from the tag"
assert_fails "a GA tag is not a patch release" run_check_tag TAG=v24.0.0
assert_fails "a tag of a minor version is not a patch release" run_check_tag TAG=v24.1.6
assert_fails "a tag missing from the remote fails" run_check_tag TAG=v24.0.7
git -C "${TAG_REMOTE}" tag -f -a -m v24.0.6 v24.0.6 "${good_release}" >/dev/null
rm -f "${TAG_DIR}/output"
if run_check_tag >/dev/null 2>&1; then pass; else fail "an annotated tag passes check-tag"; fi
assert_eq "sha=${good_release}" "$(grep '^sha=' "${TAG_DIR}/output" 2>/dev/null)" "an annotated tag is peeled to its commit"
tag_remote "${good_back_to_dev}" "${good_release}" "${good_back_to_dev}"
assert_fails "a Go module tag on another commit fails" run_check_tag
tag_remote "${release_base}" "${good_release}"
assert_fails "a tag that is not on the release branch fails" run_check_tag
tag_remote "${unbumped_release}" "${unbumped_release}"
assert_fails "a tag whose version.go reads another version fails" run_check_tag
tag_remote "${notes_less_release}" "${notes_less_release}"
assert_fails "a tag without release notes fails" run_check_tag
rm -rf "${TAG_DIR}"

echo "== GitHub release"
# publish-github.sh against stubs of gh and curl that keep the repository's
# releases in a JSON file and log every request that changes them.
GH_DIR="$(mktemp -d)"
mkdir -p "${GH_DIR}/bin" "${GH_DIR}/packages"
cat > "${GH_DIR}/bin/gh" <<'EOF'
#!/usr/bin/env python3
import json, os, subprocess, sys
state_dir = os.environ["GH_STUB_DIR"]
state_file = os.path.join(state_dir, "state.json")
state = json.load(open(state_file))
args = sys.argv[2:]  # after "api"
method, jq, fields, headers, path = "GET", None, {}, [], None
i = 0
while i < len(args):
    a = args[i]
    if a == "-X": method = args[i + 1]; i += 2
    elif a == "--jq": jq = args[i + 1]; i += 2
    elif a == "-H": headers.append(args[i + 1]); i += 2
    elif a == "--paginate": i += 1
    elif a in ("-f", "-F"):
        k, v = args[i + 1].split("=", 1)
        if a == "-F" and v.startswith("@"): v = open(v[1:]).read()
        elif a == "-F" and v in ("true", "false"): v = v == "true"
        fields[k] = v; i += 2
    else: path = a; i += 1
path = path.split("?")[0]
parts = path.split("/")[3:]  # after repos/OWNER/NAME
if method != "GET":
    with open(os.path.join(state_dir, "mutations"), "a") as log:
        log.write(f"{method} {path} {json.dumps(fields, sort_keys=True)}\n")
def release(rid):
    for r in state["releases"]:
        if r["id"] == rid: return r
    sys.exit("gh: Not Found (HTTP 404)")
def view(r):
    return dict(r, assets=[{k: a[k] for k in ("id", "name", "digest")} for a in state["assets"] if a["release"] == r["id"]])
out = None
if parts == ["releases"] and method == "GET":
    out = [view(r) for r in state["releases"]]
elif parts == ["releases"] and method == "POST":
    state["next_id"] += 1
    r = {"id": state["next_id"], "tag_name": fields["tag_name"], "name": fields.get("name"), "body": fields.get("body"),
         "draft": fields.get("draft", False), "html_url": f"https://github.com/r/releases/{state['next_id']}"}
    state["releases"].append(r); out = view(r)
elif parts[:2] == ["releases", "tags"]:
    rs = [r for r in state["releases"] if r["tag_name"] == parts[2] and not r["draft"]]
    if not rs: sys.exit("gh: Not Found (HTTP 404)")
    out = view(rs[0])
elif parts[:2] == ["releases", "assets"]:
    aid = int(parts[2])
    if method == "DELETE":
        state["assets"] = [a for a in state["assets"] if a["id"] != aid]; out = ""
    else:
        sys.stdout.write(open(os.path.join(state_dir, "content", str(aid))).read()); sys.exit(0)
elif len(parts) == 3 and parts[0] == "releases" and parts[2] == "assets":
    out = view(release(int(parts[1])))["assets"]
elif len(parts) == 2 and parts[0] == "releases":
    r = release(int(parts[1]))
    if method == "PATCH":
        if "tag_name" not in fields: r["tag_name"] = "untagged-0123"
        r.update(fields)
    out = view(r)
elif parts[:3] == ["git", "matching-refs", "tags"]:
    out = [{"ref": t} for t in state["tags"] if t.startswith("refs/tags/" + parts[3])]
else:
    sys.exit(f"gh stub: unexpected {method} {path}")
json.dump(state, open(state_file, "w"))
if out == "": sys.exit(0)
if jq:
    sys.stdout.write(subprocess.run(["jq", "-r", jq], input=json.dumps(out), capture_output=True, text=True, check=True).stdout)
else:
    json.dump(out, sys.stdout)
EOF
cat > "${GH_DIR}/bin/curl" <<'EOF'
#!/usr/bin/env python3
import hashlib, json, os, shutil, sys
state_dir = os.environ["GH_STUB_DIR"]
state_file = os.path.join(state_dir, "state.json")
state = json.load(open(state_file))
sys.stdin.read()
args = sys.argv[1:]
upload = args[args.index("-T") + 1]
url = args[-1]
rid = int(url.split("/releases/")[1].split("/")[0])
name = url.split("name=")[1]
data = open(upload, "rb").read()
digest = "sha256:" + hashlib.sha256(data).hexdigest()
if name == os.environ.get("GH_STUB_CORRUPT"): digest = "sha256:" + "0" * 64
state["next_id"] += 1
state["assets"].append({"id": state["next_id"], "release": rid, "name": name, "digest": digest})
os.makedirs(os.path.join(state_dir, "content"), exist_ok=True)
shutil.copy(upload, os.path.join(state_dir, "content", str(state["next_id"])))
with open(os.path.join(state_dir, "mutations"), "a") as log:
    log.write(f"UPLOAD {rid} {name}\n")
json.dump(state, open(state_file, "w"))
print("{}")
EOF
chmod +x "${GH_DIR}/bin/gh" "${GH_DIR}/bin/curl"
for package in vitess-24.0.6-abc.tar.gz vitess_24.0.6-1_amd64.deb vitess-24.0.6-1.x86_64.rpm; do
  echo "${package}" > "${GH_DIR}/packages/${package}"
done
(cd "${GH_DIR}/packages" && sha256sum vitess* > SHA256SUMS)
echo "# Release of Vitess v24.0.6" > "${GH_DIR}/notes.md"
# gh_state TAGS: no releases, and the remote tags TAGS (space separated).
gh_state() {
  jq -n --arg tags "$1" '{next_id: 100, releases: [], assets: [], tags: ($tags | split(" ") | map("refs/tags/" + .))}' > "${GH_DIR}/state.json"
  rm -rf "${GH_DIR}/mutations" "${GH_DIR}/content"
}
# shellcheck disable=SC2120 # assert_fails passes the arguments
run_github() {
  env PATH="${GH_DIR}/bin:${PATH}" GH_STUB_DIR="${GH_DIR}" GH_TOKEN=token REPO=vitessio/vitess TAG=v24.0.6 \
    NOTES_FILE="${GH_DIR}/notes.md" PACKAGES_DIR="${GH_DIR}/packages" OUT_DIR="${GH_DIR}/out" GITHUB_STEP_SUMMARY= \
    "$@" "${SELF_DIR}/publish-github.sh"
}
gh_release() {
  jq -c '.releases[] | select(.tag_name == "v24.0.6") | {draft, make_latest}' "${GH_DIR}/state.json"
}
gh_assets() {
  jq -r '.assets[].name' "${GH_DIR}/state.json" | sort | tr '\n' ' '
}
all_assets="SHA256SUMS vitess-24.0.6-1.x86_64.rpm vitess-24.0.6-abc.tar.gz vitess_24.0.6-1_amd64.deb "
gh_state "v23.0.0 v23.0.9 v24.0.0 v24.0.5 v24.0.6"
if run_github >/dev/null 2>&1; then pass; else fail "a new release is published"; fi
assert_eq '{"draft":false,"make_latest":"true"}' "$(gh_release)" "the newest patch of the newest major becomes the latest release"
assert_eq "${all_assets}" "$(gh_assets)" "the release holds the packages and SHA256SUMS"
assert_eq "POST" "$(head -n 1 "${GH_DIR}/mutations" | cut -d' ' -f1)" "the release is created first"
assert_eq "true" "$(head -n 1 "${GH_DIR}/mutations" | cut -d' ' -f3- | jq '.draft')" "the release is created as a draft"
gh_state "v24.0.0 v24.0.6 v24.0.7"
run_github >/dev/null 2>&1 || true
assert_eq '{"draft":false,"make_latest":"false"}' "$(gh_release)" "a patch older than a released one does not become the latest release"
gh_state "v24.0.0 v24.0.6 v25.0.0"
run_github >/dev/null 2>&1 || true
assert_eq '{"draft":false,"make_latest":"false"}' "$(gh_release)" "a patch of an older major does not become the latest release"
# A draft left by an earlier attempt, with a stale package.
gh_state "v24.0.0 v24.0.6"
jq '.releases = [{id: 1, tag_name: "v24.0.6", name: "old", body: "old", draft: true, html_url: "u"}]
  | .assets = [{id: 2, release: 1, name: "vitess-old.tar.gz", digest: "sha256:00"}]' "${GH_DIR}/state.json" > "${GH_DIR}/state.new"
mv "${GH_DIR}/state.new" "${GH_DIR}/state.json"
if run_github >/dev/null 2>&1; then pass; else fail "a draft left by an earlier attempt is finished"; fi
assert_eq "${all_assets}" "$(gh_assets)" "the draft holds exactly this run's packages once published"
assert_eq '{"draft":false,"make_latest":"true"}' "$(gh_release)" "the finished draft is published"
assert_eq "1" "$(jq '.releases | length' "${GH_DIR}/state.json")" "finishing a draft creates no other release"
gh_state "v24.0.0 v24.0.6"
assert_fails "an upload whose digest differs fails" run_github GH_STUB_CORRUPT=vitess_24.0.6-1_amd64.deb
assert_eq '{"draft":true,"make_latest":null}' "$(gh_release)" "a release whose upload differs stays a draft"
# A published release: run again, and with its assets tampered with.
gh_state "v24.0.0 v24.0.6"
run_github >/dev/null 2>&1 || true
rm -f "${GH_DIR}/mutations"
if run_github >/dev/null 2>&1; then pass; else fail "a published release is checked"; fi
assert_eq "" "$(cat "${GH_DIR}/mutations" 2>/dev/null)" "checking a published release changes nothing"
assert_eq "[v24.0.6](https://github.com/r/releases/101): already published; checked." "$(sed -n 3p "${GH_DIR}/out/github.md")" \
  "the summary says the release was only checked"
jq '(.assets[] | select(.name == "vitess-24.0.6-1.x86_64.rpm") | .digest) = "sha256:1111"' "${GH_DIR}/state.json" > "${GH_DIR}/state.new"
mv "${GH_DIR}/state.new" "${GH_DIR}/state.json"
assert_fails "a published release whose asset differs from its SHA256SUMS fails" run_github
assert_eq "" "$(cat "${GH_DIR}/mutations" 2>/dev/null)" "a changed asset of a published release is not replaced"
jq '.assets |= map(select(.name != "SHA256SUMS"))' "${GH_DIR}/state.json" > "${GH_DIR}/state.new"
mv "${GH_DIR}/state.new" "${GH_DIR}/state.json"
assert_fails "a published release without SHA256SUMS fails" run_github
assert_eq "" "$(cat "${GH_DIR}/mutations" 2>/dev/null)" "a published release without SHA256SUMS gets none"
gh_state "v24.0.0 v24.0.6"
run_github >/dev/null 2>&1 || true
mv "${GH_DIR}/packages/vitess-24.0.6-1.x86_64.rpm" "${GH_DIR}/vitess-24.0.6-2.x86_64.rpm"
(cd "${GH_DIR}/packages" && cp "${GH_DIR}/vitess-24.0.6-2.x86_64.rpm" . && sha256sum vitess* > SHA256SUMS)
rm -f "${GH_DIR}/mutations"
assert_fails "a published release with other packages than this run built fails" run_github
assert_eq "" "$(cat "${GH_DIR}/mutations" 2>/dev/null)" "other packages are not added to a published release"
gh_state "v24.0.0 v24.0.6"
jq '.releases = [{id: 1, tag_name: "v24.0.6", draft: true}, {id: 2, tag_name: "v24.0.6", draft: true}]' "${GH_DIR}/state.json" > "${GH_DIR}/state.new"
mv "${GH_DIR}/state.new" "${GH_DIR}/state.json"
assert_fails "two releases of the tag fail" run_github
assert_eq "" "$(cat "${GH_DIR}/mutations" 2>/dev/null)" "two releases of the tag are left alone"
rm -rf "${GH_DIR}"

echo "== push"
# The remote holds only the base commit; push.sh runs in a shallow clone of
# it into which the release commits were fetched, as in the push job.
PUSH_DIR="$(mktemp -d)"
REMOTE="${PUSH_DIR}/remote.git"
CLONE="${PUSH_DIR}/clone"
git init -q --bare "${REMOTE}"
in_repo git push -q "${REMOTE}" "${release_base}:refs/heads/release-24.0"
git clone -q --depth 1 --branch release-24.0 "file://${REMOTE}" "${CLONE}"
git -C "${CLONE}" fetch -q "${REPO_DIR}" "${good_back_to_dev}"
mkdir "${PUSH_DIR}/bin"
cat > "${PUSH_DIR}/bin/gh" <<'EOF'
#!/bin/bash
printf '%s' "${GH_STUB_BLOCKERS:-}"
EOF
chmod +x "${PUSH_DIR}/bin/gh"
# run_push KEY=VALUE...: runs push.sh with the good inputs, overridden by
# the given assignments.
run_push() {
  (
    cd "${CLONE}"
    env PATH="${PUSH_DIR}/bin:${PATH}" REPO=vitessio/vitess RELEASE_BRANCH=release-24.0 VERSION=24.0.6 \
      BASE_SHA="${release_base}" RELEASE_SHA="${good_release}" BACK_TO_DEV_SHA="${good_back_to_dev}" \
      AUTHOR=selftest PUSH_URL="file://${REMOTE}" OUT_DIR="${PUSH_DIR}/out" GITHUB_STEP_SUMMARY= "$@" "${SELF_DIR}/push.sh"
  )
}
remote_refs() {
  git -C "${REMOTE}" for-each-ref --format='%(refname) %(objectname)'
}
untouched="refs/heads/release-24.0 ${release_base}"
assert_fails "an open release blocker stops the push" run_push "GH_STUB_BLOCKERS=#1 blocker"
assert_fails "a version of another major stops the push" run_push VERSION=23.0.6
assert_fails "a development version stops the push" run_push VERSION=24.0.6-SNAPSHOT
assert_fails "a back-to-dev commit that does not follow the release commit stops the push" \
  run_push BACK_TO_DEV_SHA="${good_release}"
assert_fails "a commit missing from the clone stops the push" run_push RELEASE_SHA="$(printf '%040d' 0)"
assert_fails "commits authored by another account stop the push" run_push AUTHOR=someone-else
assert_eq "${untouched}" "$(remote_refs)" "a refused push changes nothing"
moved="$(in_repo git commit-tree -p "${release_base}" -m moved "${release_base}^{tree}")"
in_repo git push -q -f "${REMOTE}" "${moved}:refs/heads/release-24.0"
assert_fails "a moved release branch stops the push" run_push
assert_eq "refs/heads/release-24.0 ${moved}" "$(remote_refs)" "the moved branch keeps its commit and gets no tag"
in_repo git push -q -f "${REMOTE}" "${release_base}:refs/heads/release-24.0"
git -C "${REMOTE}" tag v24.0.6 "${release_base}"
assert_fails "an existing tag stops the push" run_push
git -C "${REMOTE}" tag -d v24.0.6 >/dev/null
git -C "${REMOTE}" tag v0.24.6 "${release_base}"
assert_fails "an existing Go module tag stops the push" run_push
git -C "${REMOTE}" tag -d v0.24.6 >/dev/null
# The update hook runs for each ref and rejects only the tags, so without an
# atomic push the branch would still move.
cat > "${REMOTE}/hooks/update" <<'EOF'
#!/bin/sh
case "$1" in refs/tags/*) exit 1 ;; esac
EOF
chmod +x "${REMOTE}/hooks/update"
assert_fails "a rejected tag stops the push" run_push
assert_eq "${untouched}" "$(remote_refs)" "the push is atomic: the branch does not move when the tag is rejected"
rm "${REMOTE}/hooks/update"
if run_push GH_STUB_BLOCKERS= >/dev/null 2>&1; then pass; else fail "the push succeeds from a shallow clone"; fi
assert_eq "$(printf 'refs/heads/release-24.0 %s\nrefs/tags/v0.24.6 %s\nrefs/tags/v24.0.6 %s' "${good_back_to_dev}" "${good_release}" "${good_release}")" \
  "$(remote_refs)" "the push creates both tags on the release commit and moves the branch to the back-to-dev commit"
# A re-run of the push job after this push succeeds without pushing again:
# the remote now refuses every push.
cat > "${REMOTE}/hooks/pre-receive" <<'HOOK'
#!/bin/sh
exit 1
HOOK
chmod +x "${REMOTE}/hooks/pre-receive"
if run_push GH_STUB_BLOCKERS= >/dev/null 2>&1; then pass; else fail "a re-run after the push succeeds without pushing"; fi
assert_eq "## v24.0.6 was already pushed" "$(head -n 1 "${PUSH_DIR}/out/push.md")" "a re-run after the push says it was already pushed"
rm "${REMOTE}/hooks/pre-receive"
in_repo git push -q -f "${REMOTE}" "$(in_repo git commit-tree -p "${good_back_to_dev}" -m merged "${good_back_to_dev}^{tree}"):refs/heads/release-24.0"
if run_push GH_STUB_BLOCKERS= >/dev/null 2>&1; then pass; else fail "a re-run after the push succeeds once the branch has moved on"; fi
in_repo git push -q -f "${REMOTE}" "${release_base}:refs/heads/release-24.0"
assert_fails "a re-run after the push fails when the branch lost the back-to-dev commit" run_push GH_STUB_BLOCKERS=
# A pull request merged right after the push: the remote moves the branch
# on as soon as it has received it.
git -C "${REMOTE}" tag -d v24.0.6 v0.24.6 >/dev/null
git -C "${REMOTE}" update-ref refs/heads/release-24.0 "${release_base}"
cat > "${REMOTE}/hooks/post-receive" <<'EOF'
#!/bin/sh
while read -r _ new ref; do
  if [ "${ref}" = refs/heads/release-24.0 ]; then
    next="$(GIT_AUTHOR_NAME=m GIT_AUTHOR_EMAIL=m@example.com GIT_COMMITTER_NAME=m GIT_COMMITTER_EMAIL=m@example.com \
      git commit-tree -p "${new}" -m "merged right after the release" "${new}^{tree}")"
    git update-ref refs/heads/release-24.0 "${next}"
  fi
done
EOF
chmod +x "${REMOTE}/hooks/post-receive"
if run_push GH_STUB_BLOCKERS= >/dev/null 2>&1; then pass; else fail "a pull request merged right after the push does not fail it"; fi
assert_eq "${good_back_to_dev}" "$(git -C "${REMOTE}" rev-parse release-24.0^)" "the branch moved on past the back-to-dev commit"
# The branch set back right after the push no longer holds the back-to-dev
# commit.
git -C "${REMOTE}" tag -d v24.0.6 v0.24.6 >/dev/null
git -C "${REMOTE}" update-ref refs/heads/release-24.0 "${release_base}"
cat > "${REMOTE}/hooks/post-receive" <<EOF
#!/bin/sh
git update-ref refs/heads/release-24.0 "${release_base}"
EOF
assert_fails "a branch without the back-to-dev commit after the push fails" run_push GH_STUB_BLOCKERS=
rm "${REMOTE}/hooks/post-receive"
rm -rf "${PUSH_DIR}" "${REPO_DIR}"

echo "== java publishing"
# publish-java.sh runs in a copy of the fixture's java/ at version 24.0.6,
# against stubs: mvn records its arguments and writes a signed bundle like
# the release profile's, and curl plays the Central Portal, answering from
# a directory of published artifacts and publishing what is uploaded.
JAVA_DIR="$(mktemp -d)"
mkdir -p "${JAVA_DIR}/bin" "${JAVA_DIR}/published"
# Two throwaway project keys shaped like the real one: a primary key that
# only certifies, with a signing subkey. The first is the project's key; the
# stub signs with its subkey, or with the second's for one file.
mkdir -m 700 "${JAVA_DIR}/gnupg"
java_gpg() {
  gpg --homedir "${JAVA_DIR}/gnupg" --batch --pinentry-mode loopback --passphrase '' "$@"
}
java_primaries=()
java_subkeys=()
for n in 1 2; do
  java_gpg --quick-gen-key "Selftest ${n} <selftest${n}@example.invalid>" ed25519 cert never 2>/dev/null
  primary="$(java_gpg --with-colons --list-keys "selftest${n}@example.invalid" 2>/dev/null | awk -F: '$1 == "fpr" { print $10; exit }')"
  java_gpg --quick-add-key "${primary}" ed25519 sign never 2>/dev/null
  java_primaries+=("${primary}")
  java_subkeys+=("$(java_gpg --with-colons --list-keys "${primary}" 2>/dev/null | awk -F: '$1 == "sub" { sub_key = 1; next } sub_key && $1 == "fpr" { print $10; exit }')")
done
java_key="${java_subkeys[0]}"
# What MAVEN_GPG_KEY holds: the signing subkey without the primary's secret.
java_export() {
  java_gpg --armor --export-secret-subkeys "$1!" 2>/dev/null
}
cp -r "${FIXTURE}/java" "${JAVA_DIR}/java"
java_version="$(read_pom_version "${JAVA_DIR}")"
find "${JAVA_DIR}/java" -name pom.xml -exec sed -i "s/${java_version}/24.0.6/g" {} +
cat > "${JAVA_DIR}/bin/curl" <<'EOF'
#!/bin/bash
printf '%s\n' "$@" >> "${JAVA_STUB_DIR}/curl-args"
cat >> "${JAVA_STUB_DIR}/curl-stdin"
url="${*: -1}"
case "${url}" in
  */api/v1/publisher/published\?*)
    name="$(sed -E 's/.*[?&]name=([^&]*).*/\1/' <<< "${url}")"
    [ "${name}" != "${JAVA_STUB_CURL_FAIL:-}" ] || exit 22
    if [ -e "${JAVA_STUB_DIR}/published/${name}" ]; then echo '{"published":true}'; else echo '{"published":false}'; fi
    ;;
  */api/v1/publisher/upload\?*)
    for arg in "$@"; do
      case "${arg}" in bundle=@*) file="${arg#bundle=@}"; cp "${file%%;*}" "${JAVA_STUB_DIR}/uploaded.zip" ;; esac
    done
    echo "28570f16-da32-4c14-bd2e-c1acc0782365"
    ;;
  */api/v1/publisher/status\?id=28570f16-da32-4c14-bd2e-c1acc0782365)
    state="${JAVA_STUB_CENTRAL_STATE:-PUBLISHED}"
    if [ "${state}" != "PUBLISHED" ]; then
      jq -cn --arg s "${state}" '{deploymentState: $s, errors: {"pkg:maven/io.vitess/vitess-client@24.0.6": ["invalid"]}}'
      exit 0
    fi
    purls="$(unzip -Z1 "${JAVA_STUB_DIR}/uploaded.zip" | sed -nE 's#^io/vitess/([^/]+)/([^/]+)/[^/]+\.pom$#pkg:maven/io.vitess/\1@\2#p')"
    for artifact in $(sed -E 's#.*/([^@]+)@.*#\1#' <<< "${purls}"); do touch "${JAVA_STUB_DIR}/published/${artifact}"; done
    jq -cn --arg p "${purls}" '{deploymentState: "PUBLISHED", purls: ($p | split("\n"))}'
    ;;
  *) exit 22 ;;
esac
EOF
cat > "${JAVA_DIR}/bin/mvn" <<'EOF'
#!/bin/bash
printf '%s\n' "$@" > "${JAVA_STUB_DIR}/mvn-args"
env > "${JAVA_STUB_DIR}/mvn-env"
[ -z "${JAVA_STUB_MVN_FAIL:-}" ] || exit 1
signed=true
case " $* " in *" -Dgpg.skip "*) signed=false ;; esac
staging="$(mktemp -d)"
for artifact in vitess-parent vitess-client vitess-example vitess-grpc-client vitess-jdbc; do
  [ "${artifact}" = "${JAVA_STUB_MVN_SKIP:-}" ] && continue
  dir="${staging}/io/vitess/${artifact}/24.0.6"
  mkdir -p "${dir}"
  for file in "${artifact}-24.0.6.pom" "${artifact}-24.0.6.jar"; do
    echo "${file}" > "${dir}/${file}"
    echo x > "${dir}/${file}.md5"
    key="${JAVA_STUB_KEY}"
    [ "${file}" = "${JAVA_STUB_MVN_OTHER_KEY:-}" ] && key="${JAVA_STUB_OTHER_KEY}"
    if [ "${signed}" = false ]; then
      :
    elif [ "${file}" = "${JAVA_STUB_MVN_NOT_SIGNATURE:-}" ]; then
      echo x > "${dir}/${file}.asc"
    elif [ "${file}" != "${JAVA_STUB_MVN_UNSIGNED:-}" ]; then
      gpg --homedir "${JAVA_STUB_DIR}/gnupg" --batch --local-user "${key}!" --armor --detach-sign -o "${dir}/${file}.asc" "${dir}/${file}"
    fi
  done
  # A signature of the POM in place of the jar's, and a jar changed after
  # it was signed.
  jar="${dir}/${artifact}-24.0.6.jar"
  [ "${signed}" = true ] || continue
  [ "${artifact}-24.0.6.jar" != "${JAVA_STUB_MVN_SWAPPED:-}" ] || cp "${dir}/${artifact}-24.0.6.pom.asc" "${jar}.asc"
  [ "${artifact}-24.0.6.jar" != "${JAVA_STUB_MVN_CHANGED:-}" ] || echo y >> "${jar}"
done
mkdir -p java/target/central-publishing
(cd "${staging}" && zip -qr - io) > java/target/central-publishing/central-bundle.zip
EOF
chmod +x "${JAVA_DIR}/bin/curl" "${JAVA_DIR}/bin/mvn"
# run_java KEY=VALUE...: runs publish-java.sh with stub credentials and
# nothing published, overridden by the given assignments.
run_java() {
  (
    cd "${JAVA_DIR}"
    env PATH="${JAVA_DIR}/bin:${PATH}" JAVA_STUB_DIR="${JAVA_DIR}" VERSION=24.0.6 DEPLOY=true \
      JAVA_STUB_KEY="${java_key}" JAVA_STUB_OTHER_KEY="${java_subkeys[1]}" CENTRAL_POLL_SECONDS=0 \
      RELEASE_KEY="${java_primaries[0]}" MAVEN_GPG_KEY="$(java_export "${java_key}")" \
      OUT_DIR="${JAVA_DIR}/out" CENTRAL_USERNAME=user CENTRAL_PASSWORD=secret GITHUB_REPOSITORY= GITHUB_STEP_SUMMARY= \
      "$@" "${SELF_DIR}/publish-java.sh"
  )
}
reset_java() {
  rm -f "${JAVA_DIR}/published/"* "${JAVA_DIR}/mvn-args" "${JAVA_DIR}/uploaded.zip" "${JAVA_DIR}/curl-args" "${JAVA_DIR}/curl-stdin"
  rm -rf "${JAVA_DIR}/java/target"
}
uploaded() {
  [ -e "${JAVA_DIR}/uploaded.zip" ] && echo true || echo false
}
if run_java >/dev/null 2>&1; then pass; else fail "an unpublished version is published"; fi
assert_eq "-DskipUpload=true" "$(grep -x -- -DskipUpload=true "${JAVA_DIR}/mvn-args")" "Maven never uploads"
if cmp -s "${JAVA_DIR}/java/target/central-publishing/central-bundle.zip" "${JAVA_DIR}/uploaded.zip"; then pass; else fail "the checked bundle is the one uploaded"; fi
assert_eq "5" "$(find "${JAVA_DIR}/published" -type f | wc -l)" "the uploaded bundle is published"
assert_eq "" "$(grep -F secret "${JAVA_DIR}/mvn-args")" "Maven gets no token on its command line"
assert_eq "" "$(grep -E '^CENTRAL_(USERNAME|PASSWORD)=|secret' "${JAVA_DIR}/mvn-env")" "Maven gets no token in its environment"
assert_eq "" "$(grep -F -e secret -e "$(printf 'user:secret' | base64 -w0)" "${JAVA_DIR}/curl-args")" "the token is not on curl's command line"
assert_eq "published by this run, deployment 28570f16-da32-4c14-bd2e-c1acc0782365." "$(sed -n 3p "${JAVA_DIR}/out/java.md")" "the summary names the deployment"
rm -f "${JAVA_DIR}/mvn-args" "${JAVA_DIR}/uploaded.zip"
if run_java >/dev/null 2>&1; then pass; else fail "a published version is checked"; fi
assert_eq "false" "$([ -e "${JAVA_DIR}/mvn-args" ] && echo true || echo false)" "a published version is not built again"
assert_eq "false" "$(uploaded)" "a published version is not uploaded again"
assert_fails "a fork never uploads" run_java GITHUB_REPOSITORY=someone/vitess
assert_fails "a development version is refused" run_java VERSION=24.0.6-SNAPSHOT
assert_fails "a POM at another version is refused" run_java VERSION=24.0.7
reset_java
touch "${JAVA_DIR}/published/vitess-jdbc"
assert_fails "a partly published version stops" run_java
assert_eq "false" "$([ -e "${JAVA_DIR}/mvn-args" ] && echo true || echo false)" "a partly published version is not built"
reset_java
assert_fails "a failed Central Portal lookup stops" run_java JAVA_STUB_CURL_FAIL=vitess-client
assert_eq "false" "$([ -e "${JAVA_DIR}/mvn-args" ] && echo true || echo false)" "a failed Central Portal lookup builds nothing"
reset_java
assert_fails "a bundle that fails the checks stops" run_java JAVA_STUB_MVN_UNSIGNED=vitess-jdbc-24.0.6.jar
assert_eq "false" "$(uploaded)" "a bundle that fails the checks is not uploaded"
reset_java
assert_fails "a deployment the Central Portal fails fails" run_java JAVA_STUB_CENTRAL_STATE=FAILED
reset_java
assert_fails "a deployment not published in time fails" run_java JAVA_STUB_CENTRAL_STATE=PUBLISHING CENTRAL_WAIT_SECONDS=0
reset_java
if run_java DEPLOY=false >/dev/null 2>&1; then pass; else fail "a dry run builds the bundle"; fi
assert_eq "false" "$(uploaded)" "a dry run does not upload"
assert_eq "" "$(ls "${JAVA_DIR}/published")" "a dry run publishes nothing"
assert_eq "Signed by the key \`${java_key}\`, a subkey of the project's signing key \`${java_primaries[0]}\`." \
  "$(grep '^Signed by' "${JAVA_DIR}/out/java.md")" "the summary names the signing key"
reset_java
assert_fails "a file signed by another key is refused" run_java DEPLOY=false JAVA_STUB_MVN_OTHER_KEY=vitess-jdbc-24.0.6.jar
reset_java
assert_fails "a signature of another file is refused" run_java DEPLOY=false JAVA_STUB_MVN_SWAPPED=vitess-jdbc-24.0.6.jar
reset_java
assert_fails "a file changed after signing is refused" run_java DEPLOY=false JAVA_STUB_MVN_CHANGED=vitess-jdbc-24.0.6.jar
reset_java
assert_fails "a signing key of another project stops before the build" run_java \
  MAVEN_GPG_KEY="$(java_export "${java_subkeys[1]}")" JAVA_STUB_KEY="${java_subkeys[1]}"
assert_eq "false" "$([ -e "${JAVA_DIR}/mvn-args" ] && echo true || echo false)" "a signing key of another project builds nothing"
assert_eq "false" "$(uploaded)" "a signing key of another project uploads nothing"
reset_java
assert_fails "a missing signing key stops before the build" run_java MAVEN_GPG_KEY=
assert_eq "false" "$([ -e "${JAVA_DIR}/mvn-args" ] && echo true || echo false)" "a missing signing key builds nothing"
reset_java
assert_fails "a signature file that is not a signature is refused" run_java DEPLOY=false JAVA_STUB_MVN_NOT_SIGNATURE=vitess-client-24.0.6.pom
reset_java
assert_fails "a bundle with an unsigned file is refused" run_java DEPLOY=false JAVA_STUB_MVN_UNSIGNED=vitess-jdbc-24.0.6.jar
reset_java
assert_fails "a bundle without an artifact is refused" run_java DEPLOY=false JAVA_STUB_MVN_SKIP=vitess-example
reset_java
assert_fails "a failed Maven build fails" run_java JAVA_STUB_MVN_FAIL=1
# build-java.sh, the dry run's build: the same bundle, unsigned.
run_build_java() {
  (
    cd "${JAVA_DIR}"
    env PATH="${JAVA_DIR}/bin:${PATH}" JAVA_STUB_DIR="${JAVA_DIR}" VERSION=24.0.6 "$@" "${SELF_DIR}/build-java.sh"
  )
}
reset_java
if run_build_java VERSION=24.0.6 >/dev/null 2>&1; then pass; else fail "the dry run builds the bundle"; fi
assert_eq "-Dgpg.skip -DskipUpload=true deploy" "$(grep -x -e -Dgpg.skip -e -DskipUpload=true -e deploy "${JAVA_DIR}/mvn-args" | tr '\n' ' ' | sed 's/ $//')" \
  "the dry run builds the bundle with the release profile's deploy, without signing or uploading"
assert_eq "" "$(unzip -Z1 "${JAVA_DIR}/java/target/central-publishing/central-bundle.zip" | grep '\.asc$')" "the dry run signs nothing"
reset_java
assert_fails "a bundle without an artifact fails the dry run" run_build_java JAVA_STUB_MVN_SKIP=vitess-example
reset_java
assert_fails "a POM at another version fails the dry run" run_build_java VERSION=24.0.7
assert_eq "false" "$([ -e "${JAVA_DIR}/mvn-args" ] && echo true || echo false)" "a POM at another version builds nothing"
reset_java
assert_fails "a failed Maven build fails the dry run" run_build_java JAVA_STUB_MVN_FAIL=1
gpgconf --homedir "${JAVA_DIR}/gnupg" --kill gpg-agent 2>/dev/null || true
rm -rf "${JAVA_DIR:?}"

echo "== changelog pull request numbers"
changelog="$(mktemp)"
cat > "${changelog}" <<'EOF'
# Changelog of Vitess v23.0.7
### Bug fixes
#### Query Serving
 * fix one [#20949](https://github.com/vitessio/vitess/pull/20949)
 * fix two [#20989](https://github.com/vitessio/vitess/pull/20989)
EOF
assert_eq "$(printf '20949\n20989')" "$(changelog_pr_numbers "${changelog}")" "changelog_pr_numbers lists the linked PRs"
printf '# Changelog of Vitess v23.0.7\n' > "${changelog}"
assert_eq "" "$(changelog_pr_numbers "${changelog}")" "a changelog without pull requests lists none"
rm -f "${changelog}"

echo
echo "${checks} checks, ${failures} failures"
if [ "${failures}" -ne 0 ]; then
  exit 1
fi
