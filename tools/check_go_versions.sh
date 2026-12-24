#!/usr/bin/env bash
#
# Validate that the go versions in go.mod, CI test workflows
# and docker/bootstrap/Dockerfile are compatible.
#
# This is called from the Static Code Checks CI workflow.

set -e

# go.mod
GO_MOD_VERSION="$(awk '/^go [0-9].[0-9]+/{print $(NF-0)}' go.mod)"
if [ -z "${GO_MOD_VERSION}" ]; then
	echo "cannot find go version in go.mod"
	exit 1
fi

# docker/bootstrap/Dockerfile
BOOTSTRAP_GO_VERSION="$(sed -nE 's/.*golang:([0-9]+\.[0-9]+(\.[0-9]+|rc[0-9]+)).*/\1/p' docker/bootstrap/Dockerfile)"
if [[ "${BOOTSTRAP_GO_VERSION}" != "${GO_MOD_VERSION}" ]]; then
	echo "expected golang docker version in docker/bootstrap/Dockerfile to be equal to go.mod: '${BOOTSTRAP_GO_VERSION}' != '${GO_MOD_VERSION}'"
	exit 1
fi
