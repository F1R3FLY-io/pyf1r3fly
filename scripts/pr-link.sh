#!/usr/bin/env bash
#
# Print the link that opens a pull request for a pushed branch.
#
# Usage: scripts/pr-link.sh <remote-url> <remote-ref>
#
# GitHub records this repository as a fork of rchain/pyrchain. The link that
# GitHub prints after a push therefore selects rchain/pyrchain as the base.
# This link selects F1R3FLY-io/pyf1r3fly and the correct base branch:
# main for promote/* and hotfix/* branches, dev for all other branches.
#
# Prints nothing for a ref that is not a branch, for dev, main and master,
# and for a remote that is not on GitHub. The pre-push hook calls it.

set -euo pipefail

upstream="F1R3FLY-io/pyf1r3fly"
url="${1:-}"
ref="${2:-}"

branch="${ref#refs/heads/}"
if [ -z "$branch" ] || [ "$branch" = "$ref" ]; then
    exit 0
fi
case "$branch" in
    dev | main | master) exit 0 ;;
esac

slug=$(printf '%s\n' "$url" |
    sed -nE 's#^(git@github\.com:|ssh://git@github\.com/|https://github\.com/)([^/]+/[^/]+)$#\2#p')
slug="${slug%.git}"
if [ -z "$slug" ]; then
    exit 0
fi

case "$branch" in
    promote/* | hotfix/*) base=main ;;
    *) base=dev ;;
esac

head="$branch"
if [ "$(printf '%s' "$slug" | tr '[:upper:]' '[:lower:]')" != "$(printf '%s' "$upstream" | tr '[:upper:]' '[:lower:]')" ]; then
    # A push to a fork: compare across repositories.
    head="${slug%%/*}:$branch"
fi

printf 'https://github.com/%s/compare/%s...%s?expand=1\n' "$upstream" "$base" "$head"
