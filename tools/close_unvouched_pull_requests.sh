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

# Closes the open pull requests of authors who are not vouched for. Run by
# .github/workflows/close_unvouched_pull_requests.yml from the root of the
# repository, with `vouch` (https://github.com/mitchellh/vouch) on the PATH.
#
# Environment:
#   GITHUB_TOKEN  Token that can comment on and close pull requests.
#   REPO          Repository in "owner/repo" format.
#   OPENED_SINCE  Leave pull requests opened before this ISO 8601 date alone.
#   DRY_RUN       Only print what would be closed, unless this is "false".

set -euo pipefail

: "${GITHUB_TOKEN:?}" "${REPO:?}" "${OPENED_SINCE:?}"
dry_run=${DRY_RUN:-true}
vouched_file=.github/VOUCHED.td

# Skip bots and members of the organization. Also skip pull requests that
# someone other than the author has reopened: that takes write access, so it is
# a maintainer's decision to accept the pull request.
#
# shellcheck disable=SC2016 # $q and $endCursor are GraphQL variables.
pull_requests=$(gh api graphql --paginate \
  -f q="repo:${REPO} is:pr is:open created:>=${OPENED_SINCE}" \
  -f query='
    query($q: String!, $endCursor: String) {
      search(type: ISSUE, first: 100, after: $endCursor, query: $q) {
        pageInfo { hasNextPage endCursor }
        nodes {
          ... on PullRequest {
            number
            authorAssociation
            author { __typename login }
            timelineItems(itemTypes: [REOPENED_EVENT], last: 50) {
              nodes { ... on ReopenedEvent { actor { login } } }
            }
          }
        }
      }
    }' \
  --jq '.data.search.nodes[]
    | select(.author.__typename == "User")
    | select(.authorAssociation | IN("OWNER", "MEMBER") | not)
    | .author.login as $author
    | select(any(.timelineItems.nodes[]; .actor.login != $author) | not)
    | "\(.number) \($author)"')

failed=0
while read -r number author; do
  [[ -n $number ]] || continue

  # `gh-check-pr` treats the author as unvouched when it fails to download the
  # list or to look up their permission, and would then close the pull request.
  # So do both checks here first, and leave the pull request alone on an error.
  status=$(vouch check "$author" --default-platform github --vouched-file "$vouched_file") || true
  case $status in
    "$author is vouched")
      echo "#$number: $status"
      continue
      ;;
    "$author is unknown" | "$author is denounced") ;;
    *)
      echo "::error::#$number: could not look up $author: $status"
      failed=1
      continue
      ;;
  esac

  if ! permission=$(gh api "repos/${REPO}/collaborators/${author}/permission" --jq .permission); then
    echo "::error::#$number: could not look up the permission of $author"
    failed=1
    continue
  fi
  if [[ $permission == "admin" || $permission == "write" ]]; then
    echo "#$number: $author has $permission access"
    continue
  fi

  echo "#$number: $status"
  if ! vouch gh-check-pr "$number" \
    --repo "$REPO" \
    --vouched-file "$vouched_file" \
    --template-file .github/unvouched_pull_request.md \
    --auto-close=true \
    --dry-run="$dry_run"; then
    echo "::error::#$number: could not check or close the pull request"
    failed=1
  fi
done <<<"$pull_requests"

exit "$failed"
