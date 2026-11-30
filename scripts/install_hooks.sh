#!/bin/sh
# Point this clone (and all its worktrees) at the versioned hooks in .githooks.
set -eu

REPO_ROOT=$(git rev-parse --show-toplevel)
cd "$REPO_ROOT"

for hook in .githooks/pre-commit .githooks/pre-merge-commit .githooks/pre-push; do
    if [ ! -x "$hook" ]; then
        echo "install_hooks: $hook is missing or not executable" >&2
        exit 1
    fi
done

git config core.hooksPath .githooks
echo "install_hooks: core.hooksPath=$(git config core.hooksPath)"
