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
# The release profile of java/pom.xml builds and signs the artifacts and
# bundles them; Maven never uploads. This checks the bundle, uploads that
# exact bundle to the Central Portal, which validates it and then publishes
# it, and waits until it has. A published version can never be changed or
# deleted, so this asks the Central Portal first, and running it again is
# safe:
#
# - every artifact published: nothing is built or uploaded, only checked;
# - none published: the bundle is built, checked, uploaded and waited for;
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
#   RELEASE_KEY           fingerprint of the project's signing key
#                         (68C55A94EF6A8FE5173013BA1C51B26E1699368B); only
#                         the self-test sets another
#   CENTRAL_URL           the Central Portal (https://central.sonatype.com)
#   CENTRAL_WAIT_SECONDS  how long to wait for publishing (3600)
#   CENTRAL_POLL_SECONDS  how often to ask meanwhile (30)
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
CENTRAL_WAIT_SECONDS="${CENTRAL_WAIT_SECONDS:-3600}"
CENTRAL_POLL_SECONDS="${CENTRAL_POLL_SECONDS:-30}"
MVN="${MVN:-mvn}"
# Vitess Release <cncf-vitess-maintainers@lists.cncf.io>, which only
# certifies: MAVEN_GPG_KEY holds one of its signing subkeys, so a new
# subkey needs no change here.
RELEASE_KEY="${RELEASE_KEY:-68C55A94EF6A8FE5173013BA1C51B26E1699368B}"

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

# A throwaway keyring holding the public half of MAVEN_GPG_KEY, removed on
# exit with the gpg-agent that importing it started.
keyring=""
cleanup() {
  if [ -n "${keyring}" ]; then
    gpgconf --homedir "${keyring}" --kill gpg-agent 2>/dev/null || true
    rm -rf "${keyring:?}"
  fi
}
trap cleanup EXIT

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

# Prints the header that authorizes requests to the Central Portal. It goes
# to curl on stdin (-H @-), never on a command line.
central_auth_header() {
  printf 'Authorization: Bearer %s\n' "$(printf '%s:%s' "${CENTRAL_USERNAME}" "${CENTRAL_PASSWORD}" | base64 -w0)"
}

# Prints true or false: whether the Central Portal has published
# GROUP:ARTIFACT:VERSION.
central_published() {
  local group="$1" artifact="$2" version="$3" response
  response="$(central_auth_header \
    | curl --fail-with-body --silent --show-error --retry 3 -H @- \
      "${CENTRAL_URL}/api/v1/publisher/published?namespace=${group}&name=${artifact}&version=${version}")" \
    || die "could not ask the Central Portal about ${group}:${artifact}:${version}: ${response:-no response}"
  jq -er '.published | if type == "boolean" then tostring else error("not a boolean") end' <<< "${response}" \
    || die "unexpected answer from the Central Portal about ${group}:${artifact}:${version}: ${response}"
}

# Prints the artifacts that the Central Portal has published, one per line.
# A failed lookup fails, rather than count as not published: the answer
# decides whether to upload.
published_artifacts() {
  local group artifact version published
  while read -r group artifact version; do
    published="$(central_published "${group}" "${artifact}" "${version}")"
    if [ "${published}" = "true" ]; then
      echo "${group}:${artifact}:${version}"
    fi
  done <<< "${artifacts}"
}

# Imports MAVEN_GPG_KEY into the keyring and checks that it is a key of
# RELEASE_KEY, before anything is built and signed with it.
import_signing_key() {
  local primaries
  [ -n "${MAVEN_GPG_KEY:-}" ] || die "MAVEN_GPG_KEY is required to sign the bundle"
  keyring="$(mktemp -d)"
  gpg --homedir "${keyring}" --batch --quiet --import <<< "${MAVEN_GPG_KEY}" 2>/dev/null \
    || die "MAVEN_GPG_KEY is not an OpenPGP key"
  primaries="$(gpg --homedir "${keyring}" --batch --with-colons --list-keys \
    | awk -F: '$1 == "pub" { primary = 1; next } primary && $1 == "fpr" { print $10; primary = 0 }')"
  if [ "${primaries}" != "${RELEASE_KEY}" ]; then
    die "MAVEN_GPG_KEY holds the key '${primaries//$'\n'/ }', not a subkey of the project's signing key ${RELEASE_KEY}; nothing was built"
  fi
}

# Builds, signs and bundles the artifacts with the release profile. Maven
# never uploads, so it runs without the Central Portal token: neither on its
# command line, nor in its settings, nor in its environment, where every
# plugin of the build could read it.
build_bundle() {
  local settings="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/maven-settings.xml"
  echo '<settings/>' > "${settings}"
  # -Dgpg.signer=bc signs with the key in MAVEN_GPG_KEY, without gpg or
  # gpg-agent.
  env -u CENTRAL_USERNAME -u CENTRAL_PASSWORD \
    "${MVN}" -B -f java/pom.xml -s "${settings}" -P release -DskipTests -Dgpg.signer=bc -DskipUpload=true clean deploy
}

# Checks that the bundle holds every artifact's POM and that every file in
# it is signed, all by one subkey of the project's signing key. Sets bundle
# to its path and signer to that subkey.
check_bundle() {
  local listing group artifact version path file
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

# Prints the fingerprint of the subkey that made every signature in BUNDLE.
# Each signature must verify against its file with a subkey of RELEASE_KEY
# from the keyring, and all must come from the same subkey.
bundle_signer() {
  local bundle="$1" listing="$2" dir file status key keys=""
  dir="$(mktemp -d)"
  while IFS= read -r file; do
    case "${file}" in
      *.asc) ;;
      *) continue ;;
    esac
    unzip -p "${bundle}" "${file}" > "${dir}/signature"
    unzip -p "${bundle}" "${file%.asc}" > "${dir}/file"
    status="$(gpg --homedir "${keyring}" --batch --status-fd 1 --verify "${dir}/signature" "${dir}/file" 2>/dev/null)" || status=""
    key="$(awk -v primary="${RELEASE_KEY}" '$1 == "[GNUPG:]" && $2 == "VALIDSIG" && $NF == primary { print $3 }' <<< "${status}")"
    if ! grep -q '^\[GNUPG:\] GOODSIG ' <<< "${status}" || [ -z "${key}" ]; then
      rm -rf "${dir:?}"
      die "${file} in the bundle is not a valid signature of ${file%.asc} by the project's signing key ${RELEASE_KEY}"
    fi
    keys+="${key}"$'\n'
  done <<< "${listing}"
  rm -rf "${dir:?}"
  keys="$(sort -u <<< "${keys%$'\n'}")"
  if [ "$(wc -l <<< "${keys}")" -ne 1 ]; then
    die "the bundle is signed by more than one subkey:"$'\n'"${keys}"
  fi
  echo "${keys}"
}

# Uploads the checked bundle to the Central Portal, which publishes it once
# it has validated it, and waits until it has. Sets deployment to the
# deployment's ID. The upload is not retried: a retry could make a second
# deployment of the version.
upload_bundle() {
  local name response state purls group artifact version deadline
  name="$(jq -rn --arg n "Vitess v${VERSION}" '$n | @uri')"
  deployment="$(central_auth_header \
    | curl --fail-with-body --silent --show-error -H @- \
      --form "bundle=@${bundle};type=application/octet-stream" \
      "${CENTRAL_URL}/api/v1/publisher/upload?name=${name}&publishingType=AUTOMATIC")" \
    || die "the Central Portal refused the bundle: ${deployment:-no response}"
  [[ "${deployment}" =~ ^[0-9A-Za-z-]+$ ]] || die "unexpected answer from the Central Portal to the upload: ${deployment}"
  log "== deployment ${deployment} uploaded; waiting until the Central Portal has published it"
  deadline=$((SECONDS + CENTRAL_WAIT_SECONDS))
  while :; do
    response="$(central_auth_header \
      | curl --fail-with-body --silent --show-error --retry 3 -X POST -H @- \
        "${CENTRAL_URL}/api/v1/publisher/status?id=${deployment}")" \
      || die "could not ask the Central Portal about deployment ${deployment}: ${response:-no response}"
    state="$(jq -r '.deploymentState // empty' <<< "${response}")" \
      || die "unexpected answer from the Central Portal about deployment ${deployment}: ${response}"
    log "deployment ${deployment}: ${state}"
    case "${state}" in
      PUBLISHED) break ;;
      FAILED) die "the Central Portal did not publish deployment ${deployment}: $(jq -c '.errors' <<< "${response}")"$'\n'"nothing was published; once the cause is fixed, dispatch publish.yml again" ;;
      PENDING|VALIDATING|VALIDATED|PUBLISHING) ;;
      *) die "unexpected state of deployment ${deployment}: ${response}" ;;
    esac
    if [ "${SECONDS}" -ge "${deadline}" ]; then
      die "deployment ${deployment} is still ${state} after ${CENTRAL_WAIT_SECONDS}s; once the Central Portal shows it published or failed, dispatch publish.yml again"
    fi
    sleep "${CENTRAL_POLL_SECONDS}"
  done
  purls="$(jq -r '.purls[]?' <<< "${response}")"
  while read -r group artifact version; do
    grep -qxF "pkg:maven/${group}/${artifact}@${version}" <<< "${purls}" \
      || die "the Central Portal published deployment ${deployment} without ${group}:${artifact}:${version}"
  done <<< "${artifacts}"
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
  log "== building and signing ${VERSION}"
  import_signing_key
  build_bundle
  check_bundle
  log "== uploading ${bundle}"
  upload_bundle
  state="published by this run, deployment ${deployment}"
else
  log "== building and signing ${VERSION}, without uploading"
  import_signing_key
  build_bundle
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
    echo "Signed by the key \`${signer}\`, a subkey of the project's signing key \`${RELEASE_KEY}\`."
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
