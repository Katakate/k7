#!/usr/bin/env bash
# A Signed-off-by trailer certifies the Developer Certificate of Origin only
# when the email is in MAINTAINERS.md or is a GitHub no-reply address.
# A no-reply address containing [bot] does not. Merge commits are not a
# certification. On a push to the base branch they are rejected: the project
# lands work by squash, and the squash commit carries the person's trailer.
set -euo pipefail

event=${EVENT_NAME:?EVENT_NAME is required}
sha=${SHA:?SHA is required}

if [[ "$event" == "pull_request" ]]; then
  base=${BASE_SHA:?BASE_SHA is required}
  head=${HEAD_SHA:?HEAD_SHA is required}
  range="${base}..${head}"
else
  before=${BEFORE:-}
  if [[ -z "$before" || "$before" =~ ^0+$ ]]; then
    range="$sha"
  else
    range="${before}..${sha}"
  fi
fi

if ! git cat-file -e "${sha}^{commit}" >/dev/null 2>&1; then
  echo "::error::commit ${sha} is not in this checkout" >&2
  exit 1
fi

maintainers_file=${MAINTAINERS_FILE:-$(git rev-parse --show-toplevel)/MAINTAINERS.md}
if [[ ! -f "$maintainers_file" ]]; then
  echo "::error::MAINTAINERS.md is missing (${maintainers_file})" >&2
  exit 1
fi

mapfile -t maintainers < <(awk -F'|' '
  NF < 5 { next }
  {
    email = $4
    gsub(/^[ \t]+|[ \t]+$/, "", email)
    if (email ~ /^[^ @]+@[^ @]+$/) print tolower(email)
  }
' "$maintainers_file")
if [[ ${#maintainers[@]} -eq 0 ]]; then
  echo "::error::MAINTAINERS.md lists no maintainer email" >&2
  exit 1
fi

format='^Signed-off-by: .+ <([^[:space:]>]+@[^[:space:]>]+)>[[:space:]]*$'

is_github_person() {
  local email=$1 localpart
  [[ "$email" == *@users.noreply.github.com ]] || return 1
  # Bot accounts use this host too, with [bot] in the local part.
  [[ "$email" == *'[bot]'* ]] && return 1
  localpart=${email%%@*}
  [[ "$localpart" =~ ^([0-9]+\+)?[a-z0-9]([a-z0-9-]*[a-z0-9])?$ ]]
}

is_maintainer() {
  local email=$1 listed
  for listed in "${maintainers[@]}"; do
    [[ "$listed" == "$email" ]] && return 0
  done
  return 1
}

certifies() {
  local email=$1
  is_maintainer "$email" && return 0
  is_github_person "$email"
}

# Print certifying emails found in the text, one per line.
certifying_emails() {
  local text=$1 line email
  while IFS= read -r line; do
    [[ "$line" =~ $format ]] || continue
    email=${BASH_REMATCH[1],,}
    if certifies "$email"; then
      printf '%s\n' "$email"
    fi
  done <<<"$text"
}

has_trailer() {
  local text=$1 line
  while IFS= read -r line; do
    [[ "$line" =~ $format ]] && return 0
  done <<<"$text"
  return 1
}

missing=0
count=0
certified=0

# A single SHA names one commit. A..B names the commits reachable from B
# and not from A. git rev-list on a bare SHA would walk every ancestor.
list_new() {
  local which=$1
  if [[ "$range" == *..* ]]; then
    git rev-list "--${which}" "$range"
    return
  fi
  if git rev-parse --verify -q "${range}^2" >/dev/null; then
    [[ "$which" == "merges" ]] && printf '%s\n' "$range"
  else
    [[ "$which" == "no-merges" ]] && printf '%s\n' "$range"
  fi
}

if [[ "$event" != "pull_request" ]]; then
  while IFS= read -r merge; do
    [[ -z "$merge" ]] && continue
    echo "::error::commit ${merge} is a merge commit. Squash is the only merge method, and the squash commit must carry a person's Signed-off-by." >&2
    missing=1
  done < <(list_new merges)
fi

while IFS= read -r commit; do
  [[ -z "$commit" ]] && continue
  count=$((count + 1))
  body=$(git log -1 --format=%B "$commit")
  if ! has_trailer "$body"; then
    echo "::error::commit ${commit} lacks a Signed-off-by trailer" >&2
    missing=1
    continue
  fi
  found=$(certifying_emails "$body" || true)
  if [[ -n "$found" ]]; then
    certified=1
    echo "ok ${commit} (${found//$'\n'/, })"
  elif [[ "$event" == "pull_request" ]]; then
    echo "not a certification ${commit}"
  else
    echo "::error::commit ${commit} is not signed off by a maintainer or a GitHub user." >&2
    missing=1
  fi
done < <(list_new no-merges)

if [[ "$event" == "pull_request" && "$certified" -eq 0 ]]; then
  body_hit=$(certifying_emails "${PR_BODY:-}" || true)
  if [[ -n "$body_hit" ]]; then
    certified=1
    echo "ok pull request description (${body_hit//$'\n'/, })"
  fi
fi

if [[ "$count" -eq 0 && "$missing" -eq 0 ]]; then
  echo "no non-merge commits in ${range}"
fi

if [[ "$event" == "pull_request" && "$certified" -eq 0 ]]; then
  echo "::error::no Signed-off-by from a maintainer or a GitHub user." >&2
  missing=1
fi

exit "$missing"
