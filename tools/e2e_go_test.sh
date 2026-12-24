#!/usr/bin/env bash

source build.env

echo "running tests for $PACKAGES"

if [[ -z "$PACKAGES" ]]; then
	echo "ERROR: PACKAGES is empty"
	exit 1
fi

GOTESTSUM_ARGS=(
	--format github-actions
	--rerun-fails=3
	--rerun-fails-max-failures=10
	--rerun-fails-run-root-test
	--format-hide-empty-pkg
	--hide-summary=skipped
	--post-run-command "bash tools/assert_tests_ran.sh"
)

if [[ -n "$JUNIT_OUTPUT" ]]; then
	GOTESTSUM_ARGS+=("--junitfile" "$JUNIT_OUTPUT")
fi

# Record every attempt's output so assert_tests_ran.sh can print failed
# TestMain attempts whose output the console format drops once a rerun
# passes (gotestsum passes the path to the post-run command as
# GOTESTSUM_JSONFILE).
JSON_OUTPUT="$(mktemp)"
trap 'rm -f "$JSON_OUTPUT"' EXIT
GOTESTSUM_ARGS+=("--jsonfile" "$JSON_OUTPUT")

# Compile the tests with the same CGO_ENABLED=0 and -trimpath that "make build"
# uses for the binaries. Both are part of Go's build cache key, so the tests
# then reuse the packages "make build" already compiled instead of compiling
# the whole dependency graph a second time.
#
# The test packages must come before "$@" on the go test command line: "$@"
# can contain test-binary flags such as --topo-flavor or -keep-data, which
# go test only forwards to the test binary when they appear after the package
# list. In --packages mode gotestsum appends the packages last, so any
# test-binary flag made go test silently test the empty current directory
# instead ("EMPTY Package ., DONE 0 tests") while still exiting 0.
# On a rerun of a failed test, gotestsum appends "-test.run=^TestFoo$ <package>"
# to this command; go test applies the -test.run flag (the last occurrence wins)
# and hands the trailing package string to the test binary, which ignores it.
# When TestMain fails, there is no failed test name, so gotestsum appends
# "-test.run=^$ <package>". Dropping that empty filter and running just that
# package turns it into a real retry instead of starting the cluster again only
# to run zero tests.
export PACKAGES
CGO_ENABLED=0 go run -trimpath -modfile=tools/gotestsum/go.mod gotest.tools/gotestsum "${GOTESTSUM_ARGS[@]}" --raw-command -- bash -c '
	if [[ $# -ge 2 && "${@:$#-1:1}" == "-test.run=^\$" ]]; then
		pkg="${@:$#:1}"
		set -- "${@:1:$#-2}"
		exec go test -trimpath -json -v -count=1 "$pkg" "$@"
	fi
	# shellcheck disable=SC2086
	exec go test -trimpath -json -v -count=1 $PACKAGES "$@"
' _ "$@"
