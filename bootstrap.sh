#!/bin/bash
# shellcheck disable=SC2164

# Copyright 2019 The Vitess Authors. test pr as requested by authur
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

### This file is executed by 'make tools'. You do not need to execute it directly.

source ./dev.env

# Outline of this file.
# 0. Initialization and helper methods.
# 1. Installation of dependencies.

BUILD_JAVA=${BUILD_JAVA:-1}
BUILD_CONSUL=${BUILD_CONSUL:-1}
BUILD_PROTOC=${BUILD_PROTOC:-1}
# Maven is off by default: the bootstrap image runs bootstrap.sh and must not
# contain it (CVE-2024-47554). docker/test/run.sh turns it on in the test
# containers.
BUILD_MAVEN=${BUILD_MAVEN:-0}

VITESS_RESOURCES_DOWNLOAD_BASE_URL="https://github.com/vitessio/vitess-resources/releases/download"
VITESS_RESOURCES_RELEASE="v5.0"
VITESS_RESOURCES_DOWNLOAD_URL="${VITESS_RESOURCES_DOWNLOAD_BASE_URL}/${VITESS_RESOURCES_RELEASE}"
#
# 0. Initialization and helper methods.
#

[[ "$(dirname "$0")" = "." ]] || fail "bootstrap.sh must be run from its current directory"

# install_dep is a helper function to generalize the download and installation of dependencies.
#
# If the installation is successful, it puts the installed version string into
# the $dist/.installed_version file. If the version has not changed, bootstrap
# will skip future installations.
install_dep() {
	if [[ $# != 4 ]]; then
		fail "install_dep function requires exactly 4 parameters (and not $#). Parameters: $*"
	fi
	local name="$1"
	local version="$2"
	local dist="$3"
	local install_func="$4"

	version_file="$dist/.installed_version"
	if [[ -f "$version_file" && "$(cat "$version_file")" == "$version" ]]; then
		echo "skipping $name install. remove $dist to force re-install."
		return
	fi

	echo "<<< Installing $name $version >>>"

	# shellcheck disable=SC2064
	trap "fail '$name build failed'; exit 1" ERR

	# Cleanup any existing data and re-create the directory.
	rm -rf "$dist"
	mkdir -p "$dist"

	# Change $CWD to $dist before calling "install_func".
	pushd "$dist" >/dev/null
	# -E (same as "set -o errtrace") makes sure that "install_func" inherits the
	# trap. If here's an error, the trap will be called which will exit this
	# script.
	set -E
	$install_func "$version" "$dist"
	set +E
	popd >/dev/null

	trap - ERR

	echo "$version" >"$version_file"
}

#
# 1. Installation of dependencies.
#

# We should not use the arch command, since it is not reliably
# available on macOS or some linuxes:
# https://www.gnu.org/software/coreutils/manual/html_node/arch-invocation.html
get_arch() {
	uname -m
}

# Downloads are kept here, outside the directories that install_dep wipes,
# so that they survive a re-install and can be cached (CI does).
DOWNLOAD_CACHE="$VTROOT/dist/download-cache"

# checksum_matches reports whether a file exists and has the expected checksum.
#
# Usage: checksum_matches <256|512> <file> <expected_checksum>
checksum_matches() {
	local bits="$1"
	local file="$2"
	local expected="$3"

	[[ -f "$file" ]] || return 1
	if command -v "sha${bits}sum" &>/dev/null; then
		echo "$expected  $file" | "sha${bits}sum" -c - &>/dev/null
	elif command -v shasum &>/dev/null; then
		echo "$expected  $file" | shasum -a "$bits" -c - &>/dev/null
	else
		fail "Neither sha${bits}sum nor shasum found. Cannot verify checksum."
	fi
}

# download_verified makes sure that $DOWNLOAD_CACHE/<file> exists and has the
# expected checksum. A cached file is used only if its checksum matches;
# otherwise it is downloaded again from the first URL that works. Only a
# download that passes the checksum is moved into the cache, with a rename that
# replaces the cached file atomically. The cached file is never deleted first:
# the docker test containers share the cache, and another one may have just
# published it and be about to extract it.
#
# Usage: download_verified <file> <256|512> <expected_checksum> <url>...
download_verified() {
	local file="$1"
	local bits="$2"
	local expected="$3"
	shift 3

	local cached="$DOWNLOAD_CACHE/$file"
	if checksum_matches "$bits" "$cached" "$expected"; then
		echo "OK: using cached $cached"
		return
	fi

	mkdir -p "$DOWNLOAD_CACHE"
	# A unique name, as the docker test containers share the cache.
	local partial
	partial="$(mktemp "$cached.XXXXXX")"
	local url
	for url in "$@"; do
		# Tries must be bounded: wget-retry retries a 404 forever by default and
		# the next URL would never be tried.
		if "${VTROOT}/tools/wget-retry" -q -t 3 -O "$partial" "$url"; then
			if checksum_matches "$bits" "$partial" "$expected"; then
				# mktemp makes the file private, but the docker builds and test
				# containers read it as another user.
				chmod 644 "$partial"
				mv "$partial" "$cached"
				echo "OK: SHA${bits} checksum verified for $cached"
				return
			fi
			rm -f "$partial"
			fail "SHA${bits} checksum verification failed for $file downloaded from $url"
		fi
	done
	rm -f "$partial"
	fail "Could not download $file"
}

# Install protoc.
install_protoc() {
	local version="$1"
	local dist="$2"

	case $(uname) in
	Linux) local platform=linux ;;
	Darwin) local platform=osx ;;
	*)
		echo "ERROR: unsupported platform for protoc"
		exit 1
		;;
	esac

	case $(get_arch) in
	aarch64) local target=aarch_64 ;;
	x86_64) local target=x86_64 ;;
	arm64) case "$platform" in
		osx) local target=aarch_64 ;;
		*)
			echo "ERROR: unsupported architecture for protoc"
			exit 1
			;;
		esac ;;
	*)
		echo "ERROR: unsupported architecture for protoc"
		exit 1
		;;
	esac

	# SHA256 checksums for protoc v21.3 from official releases.
	local sha256
	case "${platform}-${target}" in
	linux-x86_64) sha256="214b670884972d09a1ccf7b7b4c65a12bdd73d55ebea6b5207b5eb2333ae32ec" ;;
	linux-aarch_64) sha256="e22ad6908e197ac326a02ddabc49046846b64d051f3bef16f5d3afd50ffdec18" ;;
	osx-x86_64) sha256="b988e06fed5279865445978efd97ec92990ca24b0fe16c04aafe85d6cee71eeb" ;;
	osx-aarch_64) sha256="3f1b2a59ba111e3227adf47e5513b3ea9133d9621dc5df70cd1ffed6dc756877" ;;
	*)
		echo "ERROR: no checksum for protoc $platform-$target"
		exit 1
		;;
	esac

	local file="protoc-${version}-${platform}-${target}.zip"

	# This is how we'd download from the Vitess resources mirror:
	# "${VITESS_RESOURCES_DOWNLOAD_URL}/${file}"
	download_verified "$file" 256 "$sha256" "https://github.com/protocolbuffers/protobuf/releases/download/v${version}/${file}"
	unzip "$DOWNLOAD_CACHE/$file"

	ln -snf "$dist/bin/protoc" "$VTROOT/bin/protoc"
}

# Install Zookeeper.
install_zookeeper() {
	local version="$1"
	local dist="$2"
	local zk="zookeeper-$version"
	local file="apache-${zk}-bin.tar.gz"

	# SHA512 checksum for Zookeeper 3.9.7 from Apache archives.
	local sha512="69ce6bf0b6df9a9ecdf080bdc15758eef97ef176a88f1408214f2327fe6e5349fedf738031977e6fc2f52cb636b45779653389a6bfda75be9c82dd3e72f24f25"

	# dlcdn.apache.org only serves current releases; fall back to archive.apache.org for older versions.
	download_verified "$file" 512 "$sha512" \
		"https://dlcdn.apache.org/zookeeper/${zk}/${file}" \
		"https://archive.apache.org/dist/zookeeper/${zk}/${file}"
	tar -xzf "$DOWNLOAD_CACHE/$file"
	mkdir -p "$dist"/lib
	cp "$dist/apache-$zk-bin/lib/"*.jar "$dist/lib/"
	rm -rf "$dist/apache-$zk-bin"
}

# Install Maven.
install_maven() {
	local version="$1"
	local file="apache-maven-${version}-bin.tar.gz"

	# SHA512 checksum for Maven 3.9.16 from Apache downloads.
	local sha512="831a8591fe20c8243b1dbe7d71e3244f31d1665b0804b2e825e38cbbe5ce0cafb8338851f90780735568773e0a6cd07bbec107cda0b896b008b861075358b6f6"

	# Maven Central keeps every Maven release, unlike dlcdn.apache.org, and
	# archive.apache.org keeps timing out from the CI runners.
	download_verified "$file" 512 "$sha512" \
		"https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/${version}/${file}"
	tar -xzf "$DOWNLOAD_CACHE/$file" --strip-components=1
}

# Download and install etcd, link etcd binary into our root.
install_etcd() {
	local version="$1"
	local dist="$2"

	case $(uname) in
	Linux)
		local platform=linux
		local ext=tar.gz
		;;
	Darwin)
		local platform=darwin
		local ext=zip
		;;
	*)
		echo "ERROR: unsupported platform for etcd"
		exit 1
		;;
	esac

	case $(get_arch) in
	aarch64) local target=arm64 ;;
	x86_64) local target=amd64 ;;
	arm64) local target=arm64 ;;
	*)
		echo "ERROR: unsupported architecture for etcd"
		exit 1
		;;
	esac

	# SHA256 checksums for etcd v3.6.7 from official releases.
	local sha256
	case "${platform}-${target}" in
	linux-amd64) sha256="cf8af880c5a01ee5363cefa14a3e0cb7e5308dcf4ed17a6973099c9a7aee5a9a" ;;
	linux-arm64) sha256="ef5fc443cf7cc5b82738f3c28363704896551900af90a6d622cae740b5644270" ;;
	darwin-amd64) sha256="a9fe546f109b99733d1c797ff2598946b7ad155899e8458215da458f1d822ad5" ;;
	darwin-arm64) sha256="7a2d708e4f8aab9ba800676d2cfd4455367f5b67f9a012fad167f4b2b94524d7" ;;
	*)
		echo "ERROR: no checksum for etcd $platform-$target"
		exit 1
		;;
	esac

	local file="etcd-${version}-${platform}-${target}.${ext}"

	# This is how we'd download from the Vitess resources mirror:
	# "${VITESS_RESOURCES_DOWNLOAD_URL}/${file}"
	download_verified "$file" 256 "$sha256" "https://github.com/etcd-io/etcd/releases/download/$version/$file"
	if [ "$ext" = "tar.gz" ]; then
		tar xzf "$DOWNLOAD_CACHE/$file"
	else
		unzip "$DOWNLOAD_CACHE/$file"
	fi
	ln -snf "$dist/etcd-${version}-${platform}-${target}/etcd" "$VTROOT/bin/etcd"
	ln -snf "$dist/etcd-${version}-${platform}-${target}/etcdctl" "$VTROOT/bin/etcdctl"
}

# Download and install consul, link consul binary into our root.
install_consul() {
	local version="$1"
	local dist="$2"

	case $(uname) in
	Linux) local platform=linux ;;
	Darwin) local platform=darwin ;;
	*)
		echo "ERROR: unsupported platform for consul"
		exit 1
		;;
	esac

	case $(get_arch) in
	aarch64) local target=arm64 ;;
	x86_64) local target=amd64 ;;
	arm64) local target=arm64 ;;
	*)
		echo "ERROR: unsupported architecture for consul"
		exit 1
		;;
	esac

	# SHA256 checksums for consul 2.0.1 from Vitess resources mirror.
	# Note: darwin checksums differ from official HashiCorp releases.
	local sha256
	case "${platform}_${target}" in
	linux_amd64) sha256="f8189736b05e3fe42d27dd83dfbd3a6d7e44b5669b2e51684362e9c1639babe0" ;;
	linux_arm64) sha256="06a88f29c408f02a4c6388dccf30c059b8d8ce3778576701603fbb4dfc03b365" ;;
	darwin_amd64) sha256="e5c1cf801dcd2f50cb0fec43feda03e74527fa4e28ee04890bfe3eb2ca0faaa1" ;;
	darwin_arm64) sha256="ab6f2baa756b7ade58b335ec98312ff8235bc3d6d520de9c7ec95bd9c8a13485" ;;
	*)
		echo "ERROR: no checksum for consul ${platform}_${target}"
		exit 1
		;;
	esac

	local file="consul_${version}_${platform}_${target}.zip"

	# This is how we'd download directly from source:
	# download_url=https://releases.hashicorp.com/consul
	# wget "${download_url}/${version}/${file}"
	download_verified "$file" 256 "$sha256" "${VITESS_RESOURCES_DOWNLOAD_URL}/${file}"
	unzip "$DOWNLOAD_CACHE/$file"
	ln -snf "$dist/consul" "$VTROOT/bin/consul"
}

install_all() {
	echo "##local system details..."
	echo "##platform: $(uname) target:$(get_arch) OS: $OSTYPE"
	# protoc
	if [ "$BUILD_PROTOC" == 1 ]; then
		install_dep "protoc" "$PROTOC_VER" "$VTROOT/dist/vt-protoc-$PROTOC_VER" install_protoc
	fi

	# zk
	if [ "$BUILD_JAVA" == 1 ]; then
		install_dep "Zookeeper" "$ZK_VER" "$VTROOT/dist/vt-zookeeper-$ZK_VER" install_zookeeper
	fi

	# etcd
	install_dep "etcd" "$ETCD_VER" "$VTROOT/dist/etcd" install_etcd

	# consul
	if [ "$BUILD_CONSUL" == 1 ]; then
		install_dep "Consul" "$CONSUL_VER" "$VTROOT/dist/consul" install_consul
	fi

	# Maven, on the PATH of the bootstrap image as dist/maven/bin.
	if [ "$BUILD_MAVEN" == 1 ]; then
		install_dep "Maven" "$MAVEN_VER" "$VTROOT/dist/maven" install_maven
	fi

	echo
	echo "bootstrap finished - run 'make build' to compile"
}

install_all
