#!/usr/bin/env bash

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

# gotestsum --post-run-command hook: a test run that executed zero tests is
# never a pass. go test exits 0 when flag ordering or a -run regex leaves it
# with nothing to run, so without this guard such a shard stays silently green.
# TESTS_TOTAL is set by gotestsum and counts skipped tests too, so a shard
# whose tests all t.Skip does not trip this.
if [[ "${TESTS_TOTAL:-0}" -eq 0 ]]; then
	echo "ERROR: gotestsum ran 0 tests for $PACKAGES: flag ordering or -run filtering may have broken package selection, or TestMain failed"
	# When gotestsum reported no failures, the console format did not print
	# any package output, so dump every attempt's output from the JSON log.
	if [[ "${TESTS_FAILED:-0}" -eq 0 && -r "${GOTESTSUM_JSONFILE:-}" ]]; then
		echo "Output of every attempt, from $GOTESTSUM_JSONFILE:"
		if command -v jq >/dev/null; then
			jq -rj 'select(.Action == "output") | .Output' "$GOTESTSUM_JSONFILE"
		else
			grep '"Action":"output"' "$GOTESTSUM_JSONFILE"
		fi
	fi
	exit 1
fi

# When TestMain fails and a rerun subsequently passes (or fails in an
# individual test), gotestsum drops the failed TestMain attempt's output from
# both the live github-actions output and the final summary. Print any such
# dropped attempt from the JSON log so startup failures remain visible.
if [[ -r "${GOTESTSUM_JSONFILE:-}" ]] && command -v jq >/dev/null; then
	jq -rs '
		reduce .[] as $e ({};
			($e.Package // "") as $pkg |
			if $pkg == "" then .
			elif ($e.Test // "") != "" then
				if $e.Action == "fail" then
					.[$pkg].test_failed = true |
					.[$pkg].any_test_failed = true
				else . end
			elif $e.Action == "output" then
				.[$pkg].buf += ($e.Output // "")
			elif $e.Action == "fail" then
				(if (.[$pkg].test_failed // false) | not then
					.[$pkg].dropped += [(.[$pkg].buf // "")]
				else . end) |
				.[$pkg].buf = "" |
				.[$pkg].test_failed = false |
				.[$pkg].last = "fail"
			elif $e.Action == "pass" or $e.Action == "skip" then
				.[$pkg].buf = "" |
				.[$pkg].test_failed = false |
				.[$pkg].last = $e.Action
			else . end
		) |
		to_entries[] |
		select((.value.last != "fail" or (.value.any_test_failed // false)) and ((.value.dropped // []) | length) > 0) |
		.key as $pkg |
		.value.dropped[] |
		"::group::Failed TestMain attempt output for \($pkg)\n" + (if endswith("\n") then . else . + "\n" end) + "::endgroup::"
	' "$GOTESTSUM_JSONFILE"
fi
