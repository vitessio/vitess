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

# Prints "true" if the author of a pull request may open pull requests, and
# "false" otherwise. Bots, members of the organization and people with write
# access may always do so, anyone else has to be listed in .github/VOUCHED.td.
# Run from the root of the repository.
#
# Environment:
#   GH_TOKEN            Token that can read the repository.
#   REPO                Repository in "owner/repo" format.
#   AUTHOR              Username of the author.
#   AUTHOR_TYPE         Type of the author's account, such as "User" or "Bot".
#   AUTHOR_ASSOCIATION  The author_association of the pull request.

set -euo pipefail

: "${REPO:?}" "${AUTHOR:?}" "${AUTHOR_TYPE:?}" "${AUTHOR_ASSOCIATION:?}"

if [[ $AUTHOR_TYPE == "Bot" || $AUTHOR_ASSOCIATION == "OWNER" || $AUTHOR_ASSOCIATION == "MEMBER" ]]; then
  echo true
  exit
fi

# An entry is a username, optionally prefixed with "github:" and followed by a
# space and a comment. GitHub usernames are not case sensitive.
if awk -v author="$AUTHOR" '
    { entry = tolower($1); sub(/^github:/, "", entry) }
    entry == tolower(author) { found = 1 }
    END { exit !found }
  ' .github/VOUCHED.td; then
  echo true
  exit
fi

permission=$(gh api "repos/${REPO}/collaborators/${AUTHOR}/permission" --jq .permission)
if [[ $permission == "admin" || $permission == "write" ]]; then
  echo true
else
  echo false
fi
