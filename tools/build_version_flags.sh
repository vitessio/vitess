#!/bin/bash

# Copyright 2019 The Vitess Authors.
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

DIR=$( cd "$( dirname "${BASH_SOURCE[0]:-$0}" )" && pwd )
source "$DIR"/shell_functions.inc
ROOT=$( cd "$DIR/.." && pwd -P )

# Git describes this tree only when it is the root of the repository: a source
# tarball unpacked inside another repository is not that repository's commit.
if [[ "$(git -C "$ROOT" rev-parse --show-toplevel 2>/dev/null)" == "$ROOT" ]]; then
  VITESS_GIT=1
fi

# Normal builds run directly against the git repo, where the Go toolchain stamps
# the revision, commit time, and dirty state into the binary automatically (read
# back via runtime/debug.ReadBuildInfo). When packaging (for example with rpms) a
# tar ball might be used, which prevents the git metadata from being available.
# Should this be the case then allow environment variables to be used to source
# the revision and branch instead. A GitHub source tarball needs neither for the
# revision: git archive filled it into go/vt/servenv/version.go.
if [[ -n "${VITESS_GIT:-}" ]]; then
  DEFAULT_BUILD_GIT_REV=$(git -C "$ROOT" rev-parse HEAD 2>/dev/null)
  DEFAULT_BUILD_GIT_BRANCH=$(git -C "$ROOT" rev-parse --abbrev-ref HEAD 2>/dev/null)
fi

# BUILD_VERSION is the version the binaries report. It comes from one of four
# places, see resolveVersion in go/vt/servenv/buildinfo.go:
#
#   1. BUILD_VERSION, when it is set: builds without git, or without the tags,
#      such as a shallow checkout in CI or a docker build, pass it in.
#   2. A release tag on the commit, v24.0.7 or v24.0.0-rc1, such as in a clone
#      of that tag alone, which lacks the Go module tag v0.24.7 of item 4. Only
#      a release of branchVersion counts, as in items 3 and 4.
#   3. A tree exported with 'git archive' (a GitHub source tarball): git fills
#      the commit and its release tag into go/vt/servenv/version.go, which the
#      binaries read.
#   4. The Go module tags. Rather than running 'git describe', we leave this to
#      the Go toolchain, which stamps the module version of the commit into the
#      binary from the Go module tags (v0.24.7 for release v24.0.7): a plain
#      'go build' then reports the same version as 'make build'. servenv reads
#      it back.
if [[ -z "${BUILD_VERSION}" && -n "${VITESS_GIT:-}" ]]; then
  branch=$(sed -n 's/^const branchVersion = "\([0-9]*\.[0-9]*\)"$/\1/p' "$ROOT/go/vt/servenv/version.go")
  # versionsort.suffix sorts v25.0.0-rc2 before v25.0.0.
  BUILD_VERSION=$(git -C "$ROOT" -c versionsort.suffix=- tag --points-at HEAD --list "v${branch:-none}.*" --sort=-v:refname 2>/dev/null |
    grep -E '^v[1-9][0-9]*\.[0-9]+\.[0-9]+(-rc[0-9]+)?$' | head -n 1)
fi
if [[ -n "${BUILD_VERSION}" ]]; then
  # The binaries report the version the Java artifacts get: v24.0.7 and v0.24.7
  # give 24.0.7, a release candidate stays one, and any other pre-release, such
  # as v0.25.0-dev, gives 25.0.0-SNAPSHOT, as the Go module version does.
  BUILD_VERSION=$(BUILD_VERSION="${BUILD_VERSION}" "$DIR"/version.sh maven) || exit 1
fi

# Only inject a build time when BUILD_TIME is explicitly set. Normal builds leave
# it unset and source the commit time from VCS metadata instead; injecting a value
# that changes on every build would thrash the linker's build cache. Package/tarball
# builds that lack VCS metadata can set BUILD_TIME to retain build-time metadata.
BUILD_TIME_FLAG=""
if [ -n "${BUILD_TIME}" ]; then
  BUILD_TIME_FLAG="-X 'vitess.io/vitess/go/vt/servenv.buildTimeOverride=${BUILD_TIME}'"
fi

echo "\
  -X 'vitess.io/vitess/go/vt/servenv.buildHost=$(hostname)' \
  -X 'vitess.io/vitess/go/vt/servenv.buildUser=$(whoami)' \
  -X 'vitess.io/vitess/go/vt/servenv.buildGitRev=${BUILD_GIT_REV:-$DEFAULT_BUILD_GIT_REV}' \
  -X 'vitess.io/vitess/go/vt/servenv.buildGitBranch=${BUILD_GIT_BRANCH:-$DEFAULT_BUILD_GIT_BRANCH}' \
  -X 'vitess.io/vitess/go/vt/servenv.buildVersion=${BUILD_VERSION}' \
  ${BUILD_TIME_FLAG} \
  -X 'vitess.io/vitess/go/vt/servenv.buildNumberStr=${BUILD_NUMBER}' \
  -X 'vitess.io/vitess/go/vt/servenv.buildSystem=${BUILD_SYSTEM}' \
"
