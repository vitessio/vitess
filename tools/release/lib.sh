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

# Shared helpers for the patch release automation driven by
# .github/workflows/release.yml and publish.yml. They read their arguments,
# the files and commits they are pointed at and, for the pull requests of
# commits, the GitHub API; nothing in this file writes to GitHub or pushes
# anything. tools/release/selftest.sh covers it.

set -euo pipefail
# Without this, a command that fails inside $(...) does not stop the script
# unless it is the last one, so a loop or a nested substitution would
# silently produce partial output.
shopt -s inherit_errexit

# Pinned so that `mvn versions:set` resolves the same plugin on every run
# instead of whatever the latest release happens to be that day.
VERSIONS_MAVEN_PLUGIN="org.codehaus.mojo:versions-maven-plugin:2.18.0"

log() {
  printf '%s\n' "$*" >&2
}

die() {
  log "error: $*"
  exit 1
}

# Appends key=value to $GITHUB_OUTPUT when running under Actions and echoes
# it otherwise, so the scripts can be run and inspected locally.
gh_output() {
  local key="$1" value="$2"
  if [ -n "${GITHUB_OUTPUT:-}" ]; then
    printf '%s=%s\n' "${key}" "${value}" >> "${GITHUB_OUTPUT}"
  fi
  log "output: ${key}=${value}"
}

# Appends a markdown file to the step summary when running under Actions.
gh_step_summary() {
  local file="$1"
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    cat "${file}" >> "${GITHUB_STEP_SUMMARY}"
  fi
}

# Prints "MAJOR MINOR PATCH" for X.Y.Z or X.Y.Z-SNAPSHOT; anything else,
# including tags with a leading v and release candidates, is rejected.
version_parse() {
  local version="$1"
  if [[ ! "${version}" =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)(-SNAPSHOT)?$ ]]; then
    die "invalid version '${version}': expected X.Y.Z or X.Y.Z-SNAPSHOT"
  fi
  printf '%s %s %s\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}"
}

next_patch_version() {
  local parsed major minor patch
  parsed="$(version_parse "$1")"
  read -r major minor patch <<< "${parsed}"
  printf '%s.%s.%s\n' "${major}" "${minor}" "$((patch + 1))"
}

previous_patch_version() {
  local parsed major minor patch
  parsed="$(version_parse "$1")"
  read -r major minor patch <<< "${parsed}"
  if [ "${patch}" -eq 0 ]; then
    die "version $1 has no previous patch: it is a GA version"
  fi
  printf '%s.%s.%s\n' "${major}" "${minor}" "$((patch - 1))"
}

# Prints true when vVERSION is to be marked as the latest GitHub release,
# given the remote tags as for is_highest_ga_major: its major is the highest
# with a GA, and no later patch of that major exists, as when an older
# release is published again.
is_latest_release() {
  local version="$1" tags="$2" parsed major patch highest later
  parsed="$(version_parse "${version}")"
  read -r major _ patch <<< "${parsed}"
  highest="$(is_highest_ga_major "${major}" "${tags}")"
  if [ "${highest}" != "true" ]; then
    printf 'false\n'
    return
  fi
  later="$(printf '%s\n' "${tags}" | sed -nE "s#^refs/tags/v${major}\.0\.([0-9]+)\$#\\1#p" | awk -v p="${patch}" '$1 > p' | head -1)"
  if [ -n "${later}" ]; then
    printf 'false\n'
  else
    printf 'true\n'
  fi
}

# Prints the major version of a release-X.0 branch name.
release_branch_major() {
  local branch="$1"
  if [[ ! "${branch}" =~ ^release-([0-9]+)\.0$ ]]; then
    die "invalid release branch '${branch}': expected release-X.0"
  fi
  printf '%s\n' "${BASH_REMATCH[1]}"
}

# Prints true when MAJOR is the highest major that has a GA tag vN.0.0,
# given the remote tags (one refs/tags/... per line, as printed by
# git ls-remote --tags). A release branch that only has release candidates
# so far does not count: until its GA ships, patches of the previous major
# are still the latest release.
is_highest_ga_major() {
  local major="$1" tags="$2" highest
  highest="$(printf '%s\n' "${tags}" | sed -nE 's#^refs/tags/v([0-9]+)\.0\.0$#\1#p' | sort -n | tail -1)"
  if [ -z "${highest}" ]; then
    die "no vN.0.0 tags found among the remote tags"
  fi
  if [ "${major}" -eq "${highest}" ]; then
    printf 'true\n'
  else
    printf 'false\n'
  fi
}

read_version_go() {
  local dir="$1" version
  version="$(sed -n 's/^const versionName = "\(.*\)"$/\1/p' "${dir}/go/vt/servenv/version.go")"
  if [ -z "${version}" ]; then
    die "could not find versionName in ${dir}/go/vt/servenv/version.go"
  fi
  printf '%s\n' "${version}"
}

# Rewrites only the versionName constant, leaving the header untouched so
# the diff is one line, as it is in every release commit so far.
update_version_go() {
  local dir="$1" version="$2"
  local file="${dir}/go/vt/servenv/version.go"
  version_parse "${version}" >/dev/null
  sed -i -E "s/^const versionName = \".*\"$/const versionName = \"${version}\"/" "${file}"
  if [ "$(read_version_go "${dir}")" != "${version}" ]; then
    die "failed to update ${file} to ${version}"
  fi
}

# Prints the version of io.vitess:vitess-parent, the first <version> after
# its <artifactId> in java/pom.xml.
read_pom_version() {
  local dir="$1" version
  version="$(sed -n '/<artifactId>vitess-parent<\/artifactId>/,/<version>/ s#.*<version>\(.*\)</version>.*#\1#p' "${dir}/java/pom.xml")"
  if [ -z "${version}" ]; then
    die "could not find the vitess-parent version in ${dir}/java/pom.xml"
  fi
  printf '%s\n' "${version}"
}

update_java() {
  local dir="$1" version="$2"
  version_parse "${version}" >/dev/null
  if ! command -v mvn >/dev/null; then
    die "mvn is required to update the Java poms"
  fi
  mvn -B -q -f "${dir}/java/pom.xml" "${VERSIONS_MAVEN_PLUGIN}:set" \
    -DnewVersion="${version}" -DgenerateBackupPoms=false
  if [ "$(read_pom_version "${dir}")" != "${version}" ]; then
    die "failed to update the Java poms to ${version}"
  fi
}

# Prints "groupId artifactId version" of the parent POM in DIR/java and of
# each of its modules: the artifacts that the release profile deploys.
java_artifacts() {
  python3 -I - "$1/java" <<'EOF'
import os, sys, xml.etree.ElementTree as ET
ns = {"m": "http://maven.apache.org/POM/4.0.0"}
def read(path):
    root = ET.parse(path).getroot()
    group = root.findtext("m:groupId", namespaces=ns) or root.findtext("m:parent/m:groupId", namespaces=ns)
    version = root.findtext("m:version", namespaces=ns) or root.findtext("m:parent/m:version", namespaces=ns)
    return root, f"{group} {root.findtext('m:artifactId', namespaces=ns)} {version}"
top = sys.argv[1]
root, line = read(os.path.join(top, "pom.xml"))
print(line)
for module in root.findall("m:modules/m:module", namespaces=ns):
    print(read(os.path.join(top, module.text, "pom.xml"))[1])
EOF
}

# Fails unless there are ARTIFACTS, as java_artifacts prints them, and every
# one is at VERSION.
check_java_artifact_versions() {
  local artifacts="$1" version="$2" artifact artifact_version
  [ -n "${artifacts}" ] || die "found no Java artifacts"
  while read -r _ artifact artifact_version; do
    if [ "${artifact_version}" != "${version}" ]; then
      die "${artifact} is at version ${artifact_version}, not ${version}"
    fi
  done <<< "${artifacts}"
}

# Prints the path of the Central bundle that the release profile wrote under
# java/target, and fails if there is none.
find_java_bundle() {
  local bundle
  bundle="$(find java/target -name '*.zip' -path '*central-publishing*' | head -n 1)"
  [ -n "${bundle}" ] || die "the release profile wrote no bundle"
  printf '%s\n' "${bundle}"
}

# Fails unless the Central bundle BUNDLE holds the POM of each of ARTIFACTS,
# as java_artifacts prints them.
check_bundle_poms() {
  local bundle="$1" artifacts="$2" listing group artifact version path
  listing="$(unzip -Z1 "${bundle}")"
  while read -r group artifact version; do
    path="${group//.//}/${artifact}/${version}/${artifact}-${version}.pom"
    grep -qxF "${path}" <<< "${listing}" || die "the bundle lacks ${path}"
  done <<< "${artifacts}"
}

# Lists the example files whose image tags follow the release: the operator
# manifests and, on branches that still carry it, the compose example.
example_files() {
  local dir="$1"
  find "${dir}/examples/operator" -maxdepth 1 -name '*.yaml'
  if [ -d "${dir}/examples/compose" ]; then
    find "${dir}/examples/compose" -type f \( -name '*.yml' -o -name '*.yaml' -o -name '*.go' \)
  fi
}

# An image reference of vitess/lite or vitess/vtadmin. Its tag ends at
# whitespace, a quote or a backtick.
IMAGE_REF_PATTERN='vitess/(lite|vtadmin):[^[:space:]"'"'"'`]*'
# The reference with a release tag vX.Y.Z, followed by its end; the only form
# that the release commit retags.
RELEASE_IMAGE_REF_PATTERN='vitess/(lite|vtadmin):v[0-9]+\.[0-9]+\.[0-9]+(["'"'"'`[:space:]]|$)'

# Prints every vitess/lite and vitess/vtadmin image reference in FILE whose
# tag is not a release tag vX.Y.Z, one per line.
non_release_image_refs() {
  local file="$1" refs
  refs="$(grep -oE "${IMAGE_REF_PATTERN}" "${file}" || [ "$?" -eq 1 ])"
  [ -n "${refs}" ] || return 0
  grep -vxE 'vitess/(lite|vtadmin):v[0-9]+\.[0-9]+\.[0-9]+' <<< "${refs}" || [ "$?" -eq 1 ]
}

# Points every vitess/lite and vitess/vtadmin image reference in the
# examples at vVERSION. Only release tags are rewritten, and any other tag in
# those files, such as latest or a variable, fails the release instead of
# being replaced by a fixed version.
update_examples() {
  local dir="$1" version="$2" file files others bad=0
  version_parse "${version}" >/dev/null
  files="$(example_files "${dir}")"
  while IFS= read -r file; do
    [ -n "${file}" ] || continue
    others="$(non_release_image_refs "${file}")"
    if [ -n "${others}" ]; then
      log "${file#"${dir}"/} refers to images without a release tag: $(tr '\n' ' ' <<< "${others}")"
      bad=1
    fi
  done <<< "${files}"
  [ "${bad}" -eq 0 ] || die "the examples may only refer to vitess/lite and vitess/vtadmin by a release tag vX.Y.Z"
  while IFS= read -r file; do
    [ -n "${file}" ] || continue
    sed -i -E "s#${RELEASE_IMAGE_REF_PATTERN}#vitess/\\1:v${version}\\2#g" "${file}"
  done <<< "${files}"
}

# Prints every path that the release commit must not touch and fails if
# there is one. The allowlist is the file set of every release commit so
# far, minus the code_freeze.yml flip that the automation no longer does.
check_release_paths() {
  local path bad=0
  for path in "$@"; do
    case "${path}" in
      changelog/*|examples/operator/*|examples/compose/*|go/vt/servenv/version.go|java/pom.xml|java/*/pom.xml) ;;
      *)
        printf '%s\n' "${path}"
        bad=1
        ;;
    esac
  done
  return "${bad}"
}

# Same for the back-to-dev commit, which only bumps versions.
check_back_to_dev_paths() {
  local path bad=0
  for path in "$@"; do
    case "${path}" in
      go/vt/servenv/version.go|java/pom.xml|java/*/pom.xml) ;;
      *)
        printf '%s\n' "${path}"
        bad=1
        ;;
    esac
  done
  return "${bad}"
}

# Prints the subject of the back-to-dev commit that prepare.sh writes on
# BRANCH after releasing TAG, which moves the branch to NEXT_VERSION-SNAPSHOT.
# plan.sh recognises that commit by it in the next release.
back_to_dev_subject() {
  local branch="$1" next_version="$2" tag="$3"
  # shellcheck disable=SC2016 # the backticks are Markdown, not a command
  printf '[%s] Bump to `v%s-SNAPSHOT` after the `%s` release\n' "${branch}" "${next_version}" "${tag}"
}

# Succeeds when COMMIT is the back-to-dev commit of the previous release:
# its only parent is PREV_SHA, the previous release commit; its subject is
# SUBJECT; and its diff is exactly the version bump from OLD_VERSION to
# NEW_VERSION in the version files and nothing else. The workflow pushes
# that commit directly, so it has no pull request; the poms it touches are
# code, so a matching subject and file list are not enough.
is_back_to_dev_commit() {
  local commit="$1" prev_sha="$2" subject="$3" old_version="$4" new_version="$5" paths
  [ "$(git rev-list --parents -n 1 "${commit}")" = "${commit} ${prev_sha}" ] || return 1
  [ "$(git log -1 --format=%s "${commit}")" = "${subject}" ] || return 1
  paths="$(git diff-tree --no-commit-id --name-only -r "${commit}")"
  [ -n "${paths}" ] || return 1
  # shellcheck disable=SC2086 # paths never contain whitespace here
  check_back_to_dev_paths ${paths} >/dev/null || return 1
  is_version_bump "${prev_sha}" "${commit}" "${old_version}" "${new_version}"
}

# Succeeds when every line that changes between FROM and TO is a line of
# FROM with OLD_VERSION replaced by NEW_VERSION, and the files keep their
# modes: the diff is a version bump and nothing else.
is_version_bump() {
  local from="$1" to="$2" old_version="$3" new_version="$4" i
  local -a removed=() added=()
  only_regular_file_changes "${from}" "${to}" || return 1
  diff_lines removed added "${from}" "${to}" || return 1
  [ "${#removed[@]}" -gt 0 ] || return 1
  for i in "${!removed[@]}"; do
    [[ "${removed[i]}" == *"${old_version}"* ]] || return 1
    [ "${removed[i]//"${old_version}"/"${new_version}"}" = "${added[i]}" ] || return 1
  done
}

# Succeeds when the commit range FROM..TO adds, deletes or renames no file,
# changes no mode and leaves every changed file a regular file, except for
# the regular files it may create, given as ALLOWED_NEW... paths.
only_regular_file_changes() {
  local from="$1" to="$2"
  shift 2
  local raw line path
  raw="$(git diff --raw --no-renames --no-abbrev "${from}" "${to}")" || return 1
  while IFS= read -r line; do
    [ -n "${line}" ] || continue
    # :<old mode> <new mode> <old sha> <new sha> <status>\t<path>
    path="${line#*$'\t'}"
    case "${line}" in
      ":100644 100644 "*" M"$'\t'*) ;;
      ":000000 100644 "*" A"$'\t'*)
        [[ " $* " == *" ${path} "* ]] || return 1
        ;;
      *) return 1 ;;
    esac
  done <<< "${raw}"
}

# Reads the removed and added lines of `git diff -U0 FROM TO -- PATHS...`
# into the arrays named REMOVED and ADDED, in order, so that REMOVED[i] is
# the line that ADDED[i] replaces. Fails, leaving the arrays incomplete,
# when the diff cannot be computed or a hunk removes and adds different
# numbers of lines, because then lines are not replaced in place.
#
# File headers are only read up to the first hunk of each file, so a
# changed line that starts with -- or ++ is still compared. Binary files
# are compared as text.
diff_lines() {
  local -n removed_lines="$1" added_lines="$2"
  local from="$3" to="$4" diff line in_header=1 hunk_removed=0 hunk_added=0
  shift 4
  removed_lines=()
  added_lines=()
  diff="$(git diff -U0 --text --no-color --no-ext-diff --no-renames "${from}" "${to}" -- "$@")" || return 1
  while IFS= read -r line; do
    if [[ "${line}" == "diff --git "* ]]; then
      [ "${hunk_removed}" -eq "${hunk_added}" ] || return 1
      in_header=1
      continue
    fi
    if [[ "${line}" == "@@ "* ]]; then
      [ "${hunk_removed}" -eq "${hunk_added}" ] || return 1
      in_header=0
      hunk_removed=0
      hunk_added=0
      continue
    fi
    [ "${in_header}" -eq 0 ] || continue
    case "${line}" in
      -*)
        removed_lines+=("${line#-}")
        hunk_removed=$((hunk_removed + 1))
        ;;
      +*)
        added_lines+=("${line#+}")
        hunk_added=$((hunk_added + 1))
        ;;
      # "\ No newline at end of file" belongs to the line before it; a
      # change of only the final newline leaves that line equal to itself,
      # which the callers reject.
      \\*) ;;
      *) return 1 ;;
    esac
  done <<< "${diff}"
  [ "${hunk_removed}" -eq "${hunk_added}" ]
}

# Prints LINE with every vitess/lite and vitess/vtadmin release tag pointing
# at vVERSION, the way update_examples rewrites it.
retag_line() {
  local line="$1" version="$2"
  sed -E "s#${RELEASE_IMAGE_REF_PATTERN}#vitess/\\1:v${version}\\2#g" <<< "${line}"
}

# Checks that RELEASE is the release commit of VERSION on top of BASE, as
# prepare.sh makes it: its only parent is BASE; it creates the changelog and
# release notes of VERSION and changes the changelog index of its major; and
# every other changed line is a line of BASE with X.Y.Z-SNAPSHOT replaced by
# X.Y.Z (version.go, the poms) or with its image tags moved to vX.Y.Z (the
# examples). Prints what is wrong and fails otherwise. version.go, the poms
# and the compose example are code, so the paths alone prove nothing.
check_release_commit() {
  local base="$1" release="$2" version="$3" major notes_dir paths path i bad=0
  local -a removed=() added=()
  major="${version%%.*}"
  notes_dir="changelog/${major}.0/${version}"
  if [ "$(git rev-list --parents -n 1 "${release}")" != "${release} ${base}" ]; then
    printf 'the release commit %s is not a child of %s\n' "${release}" "${base}"
    return 1
  fi
  if ! only_regular_file_changes "${base}" "${release}" "${notes_dir}/changelog.md" "${notes_dir}/release_notes.md"; then
    printf 'the release commit deletes or renames a file, changes a mode, or creates a file other than the release notes\n'
    bad=1
  fi
  if ! paths="$(git diff --name-only --no-renames "${base}" "${release}")"; then
    printf 'cannot list the files that the release commit changes\n'
    return 1
  fi
  while IFS= read -r path; do
    [ -n "${path}" ] || continue
    case "${path}" in
      "${notes_dir}/changelog.md"|"${notes_dir}/release_notes.md"|"changelog/${major}.0/README.md") ;;
      go/vt/servenv/version.go|java/pom.xml|java/*/pom.xml|examples/operator/*|examples/compose/*) ;;
      *)
        printf 'the release commit changes %s\n' "${path}"
        bad=1
        ;;
    esac
  done <<< "${paths}"
  if ! diff_lines removed added "${base}" "${release}" . ':(exclude)changelog'; then
    printf 'outside changelog/, the release commit adds, removes or moves lines instead of changing them in place\n'
    return 1
  fi
  for i in "${!removed[@]}"; do
    if [ "${removed[i]//"${version}-SNAPSHOT"/"${version}"}" = "${added[i]}" ] && [ "${removed[i]}" != "${added[i]}" ]; then
      continue
    fi
    if [ "$(retag_line "${removed[i]}" "${version}")" = "${added[i]}" ] && [ "${removed[i]}" != "${added[i]}" ]; then
      continue
    fi
    printf 'the release commit changes a line beyond the version and image tags: %s\n' "${added[i]}"
    bad=1
  done
  return "${bad}"
}

# Prints the version that version.go reads at COMMIT; fails if it has none.
commit_version_go() {
  git show "$1:go/vt/servenv/version.go" | sed -n 's/^const versionName = "\(.*\)"$/\1/p'
}

# Prints what COMMIT lacks to be the release VERSION, and fails if it lacks
# anything: version.go must read VERSION, and the changelog and the release
# notes of VERSION must exist. check-tag.sh requires this of a tag before
# publishing it, so verify.sh requires it before the tag is pushed.
check_release_contents() {
  local commit="$1" version="$2" major notes_dir actual file bad=0
  major="${version%%.*}"
  notes_dir="changelog/${major}.0/${version}"
  actual="$(commit_version_go "${commit}" 2>/dev/null)" || actual=""
  if [ "${actual}" != "${version}" ]; then
    printf "version.go reads '%s', not %s\n" "${actual}" "${version}"
    bad=1
  fi
  for file in changelog.md release_notes.md; do
    if ! git cat-file -e "${commit}:${notes_dir}/${file}" 2>/dev/null; then
      printf 'there is no %s\n' "${notes_dir}/${file}"
      bad=1
    fi
  done
  return "${bad}"
}

# Checks that BACK_TO_DEV is the back-to-dev commit on top of the release
# commit RELEASE of VERSION: its only parent is RELEASE and it is exactly the
# bump to NEXT_VERSION-SNAPSHOT in the version files. Prints what is wrong
# and fails otherwise.
check_back_to_dev_commit() {
  local release="$1" back_to_dev="$2" version="$3" next_version="$4" paths
  if [ "$(git rev-list --parents -n 1 "${back_to_dev}")" != "${back_to_dev} ${release}" ]; then
    printf 'the back-to-dev commit %s is not a child of the release commit %s\n' "${back_to_dev}" "${release}"
    return 1
  fi
  if ! paths="$(git diff --name-only --no-renames "${release}" "${back_to_dev}")"; then
    printf 'cannot list the files that the back-to-dev commit changes\n'
    return 1
  fi
  # shellcheck disable=SC2086 # paths never contain whitespace here
  if [ -z "${paths}" ] || ! check_back_to_dev_paths ${paths} >/dev/null; then
    printf 'the back-to-dev commit changes files other than the version files\n'
    return 1
  fi
  if ! is_version_bump "${release}" "${back_to_dev}" "${version}" "${next_version}-SNAPSHOT"; then
    printf 'the back-to-dev commit is not exactly the bump from %s to %s-SNAPSHOT\n' "${version}" "${next_version}"
    return 1
  fi
  if [ "$(commit_version_go "${back_to_dev}" 2>/dev/null || true)" != "${next_version}-SNAPSHOT" ]; then
    printf 'version.go does not read %s-SNAPSHOT after the back-to-dev commit\n' "${next_version}"
    return 1
  fi
}

# Prints its arguments as a compact JSON array of strings.
json_strings() {
  jq -cn '$ARGS.positional' --args "$@"
}

# Prints N when SUBJECT ends with the "(#N)" that a squash merge appends,
# and nothing otherwise.
subject_pr_number() {
  if [[ "$1" =~ \(#([0-9]+)\)$ ]]; then
    printf '%s\n' "${BASH_REMATCH[1]}"
  fi
}

# Reads a JSON array of pull requests on stdin, as GET
# /repos/{repo}/commits/{sha}/pulls returns them, and prints one JSON object:
# the commit and the pull requests that were merged into BRANCH as that
# commit. Outside the default branch the endpoint also returns pull requests
# whose head merely contains the commit, such as a backport branched off it,
# and it can miss the merged one, so plan.sh adds the pull request named in
# the commit subject; merges are squash merges, so the merge commit must be
# the commit itself. The author uses the login format of
# `gh pr list`, where an App is app/<slug>.
commit_pull_requests() {
  local commit="$1" branch="$2"
  jq -c --arg commit "${commit}" --arg branch "${branch}" '{
    commit: $commit,
    pulls: [
      .[] | select(.merged_at != null and .base.ref == $branch and .merge_commit_sha == $commit) | {
        number,
        title,
        labels: [.labels[] | {name}],
        author: {login: (if .user.type == "Bot" then "app/" + (.user.login | sub("\\[bot\\]$"; "")) else .user.login end)},
        milestone: (.milestone.title // "none")
      }
    ]
  }'
}

# Prints pull request NUMBER of REPO as JSON, or nothing when NUMBER is an
# issue: a commit pushed without a pull request can name one in its subject,
# and it must reach the check for such commits. The issues endpoint answers
# for both; any other failure fails.
subject_pull_request() {
  local repo="$1" number="$2" issue
  issue="$(gh api "repos/${repo}/issues/${number}")" || return 1
  if [ "$(jq -r 'has("pull_request")' <<< "${issue}")" != "true" ]; then
    return 0
  fi
  gh api "repos/${repo}/pulls/${number}"
}

# Prints one line per commit of COMMITS..., in order, as commit_pull_requests
# does: the pull requests of REPO merged into BRANCH as that commit. Fails
# when any lookup fails, so no commit goes missing from the plan.
list_commit_pull_requests() {
  local repo="$1" branch="$2" commit pulls subject number pull
  shift 2
  for commit in "$@"; do
    pulls="$(gh api "repos/${repo}/commits/${commit}/pulls")" || return 1
    subject="$(git log -1 --format=%s "${commit}")" || return 1
    number="$(subject_pr_number "${subject}")"
    if [ -n "${number}" ] && [ "$(jq --argjson n "${number}" 'any(.[]; .number == $n)' <<< "${pulls}")" = "false" ]; then
      pull="$(subject_pull_request "${repo}" "${number}")" || return 1
      if [ -n "${pull}" ]; then
        pulls="$(jq -c --argjson pull "${pull}" '. + [$pull]' <<< "${pulls}")" || return 1
      fi
    fi
    commit_pull_requests "${commit}" "${branch}" <<< "${pulls}" || return 1
  done
}

# Compares the pull requests recorded in the milestone with the ones found
# behind the commits on the branch. Both are JSON arrays of objects with a
# number; the branch side carries the milestone each PR actually has.
pr_set_diff() {
  local milestone="$1" branch="$2"
  jq -cn --argjson m "${milestone}" --argjson b "${branch}" '
    ($m | map(.number)) as $mn
    | ($b | map(.number)) as $bn
    | {
        only_in_milestone: [$m[] | select(.number as $n | $bn | index($n) | not)] | sort_by(.number),
        only_on_branch: [$b[] | select(.number as $n | $mn | index($n) | not)] | sort_by(.number)
      }
    | .matches = ((.only_in_milestone | length) == 0 and (.only_on_branch | length) == 0)'
}

# Prints the pull request numbers linked from a generated changelog.md,
# sorted and unique.
changelog_pr_numbers() {
  { grep -oE '\[#[0-9]+\]\(https://github.com/[^/]+/[^/]+/pull/[0-9]+\)' "$1" || [ "$?" -eq 1 ]; } \
    | sed -E 's#.*/pull/([0-9]+)\)#\1#' | sort -n -u
}
