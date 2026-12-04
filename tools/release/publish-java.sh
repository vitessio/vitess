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

# Publishes the Java client of a release to Maven Central, from a clean
# checkout of the release tag. Run from that checkout.
#
# The release profile of java/pom.xml signs the artifacts, bundles them and
# uploads the bundle to the Central Portal, which validates it and then
# publishes it. A published version can never be changed or deleted, so this
# asks the Central Portal first, and running it again is safe:
#
# - every artifact published: nothing is built or uploaded, only checked;
# - none published: the artifacts are built, signed and uploaded, and this
#   waits until the Central Portal has published them;
# - some published: it stops, since only a person can tell what happened.
#
# With DEPLOY=false (anywhere but vitessio/vitess), the bundle is built and
# signed but never uploaded, whatever the Central Portal holds: a fork can
# rehearse everything but the upload with the real key.
#
# Environment:
#   VERSION               required, X.Y.Z
#   DEPLOY                required, true or false: whether to upload
#   OUT_DIR               required, receives java.md
#   CENTRAL_USERNAME      required, Central Portal user token name
#   CENTRAL_PASSWORD      required, Central Portal user token password
#   MAVEN_GPG_KEY         required unless every artifact is published and
#                         DEPLOY=true, the ASCII-armored signing key
#   MAVEN_GPG_PASSPHRASE  the signing key's passphrase
#   CENTRAL_URL           the Central Portal (https://central.sonatype.com)
#   MVN                   the Maven command (mvn)

set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/release/lib.sh
source "${SELF_DIR}/lib.sh"

VERSION="${VERSION:?VERSION is required}"
DEPLOY="${DEPLOY:?DEPLOY is required}"
OUT_DIR="${OUT_DIR:?OUT_DIR is required}"
CENTRAL_USERNAME="${CENTRAL_USERNAME:?CENTRAL_USERNAME is required}"
CENTRAL_PASSWORD="${CENTRAL_PASSWORD:?CENTRAL_PASSWORD is required}"
CENTRAL_URL="${CENTRAL_URL:-https://central.sonatype.com}"
MVN="${MVN:-mvn}"

case "${DEPLOY}" in
  true|false) ;;
  *) die "DEPLOY must be true or false, got '${DEPLOY}'" ;;
esac
# A published version is permanent: under Actions, only vitessio/vitess
# uploads, whatever the workflow passed.
if [ "${DEPLOY}" = "true" ] && [ -n "${GITHUB_REPOSITORY:-}" ] && [ "${GITHUB_REPOSITORY}" != "vitessio/vitess" ]; then
  die "${GITHUB_REPOSITORY} is not vitessio/vitess, which alone uploads to Maven Central"
fi
if [[ "${VERSION}" == *-SNAPSHOT ]]; then
  die "${VERSION} is a development version"
fi

# Prints "groupId artifactId version" of the parent POM and of each of its
# modules, the artifacts that the release profile deploys.
java_artifacts() {
  python3 -I - java <<'EOF'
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

# Prints true or false: whether the Central Portal has published
# GROUP:ARTIFACT:VERSION. The token goes to curl on stdin, never on a
# command line.
central_published() {
  local group="$1" artifact="$2" version="$3" token response
  token="$(printf '%s:%s' "${CENTRAL_USERNAME}" "${CENTRAL_PASSWORD}" | base64 -w0)"
  response="$(printf 'Authorization: Bearer %s\n' "${token}" \
    | curl --fail-with-body --silent --show-error --retry 3 -H @- \
      "${CENTRAL_URL}/api/v1/publisher/published?namespace=${group}&name=${artifact}&version=${version}")" \
    || die "could not ask the Central Portal about ${group}:${artifact}:${version}: ${response:-no response}"
  jq -er '.published | if type == "boolean" then tostring else error("not a boolean") end' <<< "${response}" \
    || die "unexpected answer from the Central Portal about ${group}:${artifact}:${version}: ${response}"
}

# Prints the artifacts that the Central Portal has published, one per line.
published_artifacts() {
  local group artifact version
  while read -r group artifact version; do
    if [ "$(central_published "${group}" "${artifact}" "${version}")" = "true" ]; then
      echo "${group}:${artifact}:${version}"
    fi
  done <<< "${artifacts}"
}

# Builds, signs and bundles the artifacts with the release profile, and
# uploads the bundle unless DEPLOY=false.
run_release_profile() {
  local settings="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/central-settings.xml" args
  # The token stays in the environment; Maven reads it from there.
  cat > "${settings}" <<'EOF'
<settings>
  <servers>
    <server>
      <id>central</id>
      <username>${env.CENTRAL_USERNAME}</username>
      <password>${env.CENTRAL_PASSWORD}</password>
    </server>
  </servers>
</settings>
EOF
  args=(-B -f java/pom.xml -s "${settings}" -P release -DskipTests
    # Signs with the key in MAVEN_GPG_KEY, without gpg or gpg-agent.
    -Dgpg.signer=bc
    "-DdeploymentName=Vitess v${VERSION}")
  if [ "${DEPLOY}" = "true" ]; then
    # Publishing usually takes minutes; past the limit the job fails, and
    # the deployment may still be published (see the step summary).
    args+=(-DwaitUntil=PUBLISHED -DwaitMaxTime=3600)
  else
    args+=(-DskipUpload=true)
  fi
  "${MVN}" "${args[@]}" clean deploy
}

# Checks that the bundle holds every artifact's POM and that every file in
# it is signed, all by one key, and sets signer to that key.
check_bundle() {
  local bundle listing group artifact version path file
  bundle="$(find java/target -name '*.zip' -path '*central-publishing*' | head -n 1)"
  [ -n "${bundle}" ] || die "the release profile wrote no bundle"
  listing="$(unzip -Z1 "${bundle}")"
  while read -r group artifact version; do
    path="${group//.//}/${artifact}/${version}/${artifact}-${version}.pom"
    grep -qxF "${path}" <<< "${listing}" || die "the bundle lacks ${path}"
  done <<< "${artifacts}"
  while IFS= read -r file; do
    case "${file}" in
      */|*.asc|*.md5|*.sha1|*.sha256|*.sha512) continue ;;
    esac
    grep -qxF "${file}.asc" <<< "${listing}" || die "the bundle has no signature for ${file}"
  done <<< "${listing}"
  signer="$(bundle_signer "${bundle}" "${listing}")"
  log "the bundle ${bundle} holds every artifact, signed by ${signer}"
}

# Prints the fingerprint of the key that made every signature in BUNDLE, or
# its key ID if the signatures name no fingerprint. All signatures must come
# from one key: the release's signing subkey.
bundle_signer() {
  local bundle="$1" listing="$2" home file packets issuer issuers=""
  home="$(mktemp -d)"
  while IFS= read -r file; do
    case "${file}" in
      *.asc) ;;
      *) continue ;;
    esac
    packets="$(unzip -p "${bundle}" "${file}" | gpg --homedir "${home}" --batch --list-packets 2>/dev/null)" || true
    issuer="$(grep -oE 'issuer fpr v[0-9]+ [0-9A-F]+' <<< "${packets}" | head -n 1 | awk '{print $NF}')" || true
    if [ -z "${issuer}" ]; then
      issuer="$(grep -oE '^:signature packet: .*keyid [0-9A-F]+' <<< "${packets}" | head -n 1 | awk '{print $NF}')" || true
    fi
    [ -n "${issuer}" ] || { rm -rf "${home:?}"; die "${file} in the bundle is not a signature"; }
    issuers+="${issuer}"$'\n'
  done <<< "${listing}"
  rm -rf "${home:?}"
  issuers="$(sort -u <<< "${issuers%$'\n'}")"
  if [ "$(wc -l <<< "${issuers}")" -ne 1 ]; then
    die "the bundle is signed by more than one key:"$'\n'"${issuers}"
  fi
  echo "${issuers}"
}

artifacts="$(java_artifacts)"
[ -n "${artifacts}" ] || die "found no Java artifacts"
while read -r _ artifact version; do
  if [ "${version}" != "${VERSION}" ]; then
    die "${artifact} is at version ${version}, not ${VERSION}"
  fi
done <<< "${artifacts}"
total="$(wc -l <<< "${artifacts}")"

log "== asking the Central Portal about ${total} artifacts of ${VERSION}"
published="$(published_artifacts)"
count=0
if [ -n "${published}" ]; then
  count="$(wc -l <<< "${published}")"
fi
log "published: ${count} of ${total}"
if [ "${count}" -ne 0 ] && [ "${count}" -ne "${total}" ]; then
  die "only some of the artifacts of ${VERSION} are published:"$'\n'"${published}"$'\n'"check the Central Portal; nothing was uploaded"
fi

if [ "${DEPLOY}" = "true" ] && [ "${count}" -eq "${total}" ]; then
  state="already published; checked"
elif [ "${DEPLOY}" = "true" ]; then
  log "== building, signing and uploading ${VERSION}"
  run_release_profile
  check_bundle
  published="$(published_artifacts)"
  if [ "$(grep -c . <<< "${published}")" -ne "${total}" ]; then
    die "the Central Portal reported the deployment published, but not every artifact is"
  fi
  state="published by this run"
else
  log "== building and signing ${VERSION}, without uploading"
  run_release_profile
  check_bundle
  if [ "${count}" -eq "${total}" ]; then
    state="already published; this run built and signed the bundle but uploads only from vitessio/vitess"
  else
    state="not published; this run built and signed the bundle but uploads only from vitessio/vitess"
  fi
fi

mkdir -p "${OUT_DIR}"
{
  echo "## Maven Central ${VERSION}"
  echo
  echo "${state}."
  if [ -n "${signer:-}" ]; then
    echo
    echo "Signed by the key \`${signer}\`."
  fi
  echo
  echo "| Artifact | Version |"
  echo "|---|---|"
  while read -r group artifact version; do
    echo "| [\`${group}:${artifact}\`](https://central.sonatype.com/artifact/${group}/${artifact}/${version}) | ${version} |"
  done <<< "${artifacts}"
} > "${OUT_DIR}/java.md"
gh_step_summary "${OUT_DIR}/java.md"
log "Maven Central ${VERSION}: ${state}"
