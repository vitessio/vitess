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

# Builds the Java client of a release commit the way publish-java.sh will
# build it from the tag, but without signing: the release profile's jars,
# sources, javadoc and Central bundle. It then checks that the bundle holds
# every artifact. Once the tag is pushed its POMs can no longer change, so a
# bundle that cannot be built would keep that version off Maven Central for
# good; the dry run finds out before the push. Run from the release commit's
# checkout.
#
# Environment:
#   VERSION  required, X.Y.Z
#   MVN      the Maven command (mvn)

set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/release/lib.sh
source "${SELF_DIR}/lib.sh"

VERSION="${VERSION:?VERSION is required}"
MVN="${MVN:-mvn}"

artifacts="$(java_artifacts .)"
check_java_artifact_versions "${artifacts}" "${VERSION}"

settings="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/maven-settings.xml"
echo '<settings/>' > "${settings}"
"${MVN}" -B -f java/pom.xml -s "${settings}" -P release -DskipTests -Dgpg.skip -DskipUpload=true clean deploy

bundle="$(find_java_bundle)"
check_bundle_poms "${bundle}" "${artifacts}"
log "the bundle ${bundle} holds every artifact of ${VERSION}:"
log "$(cut -d' ' -f2 <<< "${artifacts}")"
