#!/usr/bin/env bash
#
# setup-hooks.sh - Install git hooks for this repository
#
# Two installation methods are supported:
#   1. core.hooksPath (recommended) - points git directly at .githooks/
#   2. copy - copies hooks to .git/hooks/ (traditional approach)
#
# The hooks (through scripts/check-changes.sh) run the project's dev tools
# (pytest, mypy, ruff or isort, pyyaml) and shellcheck. They take the Python tools
# from the Python they resolve: the active virtualenv, then .venv/, then
# venv/, then python3. After installing, this script checks that Python and,
# when tools are missing, creates venv/ and installs the dev extras into it,
# so that the hooks verify rather than skip. Pass --no-venv to only report.
# It also points gh at this repository (gh repo set-default), because GitHub
# records this repository as a fork of rchain/pyrchain and offers the parent
# as the pull request base. A default repository already set is kept.
#
# Usage:
#   ./scripts/setup-hooks.sh            # Uses core.hooksPath (default)
#   ./scripts/setup-hooks.sh --copy     # Copies to .git/hooks/
#   ./scripts/setup-hooks.sh --no-venv  # Install hooks; report missing tools only
#   ./scripts/setup-hooks.sh --status   # Show current hook configuration
#   ./scripts/setup-hooks.sh --remove   # Remove hook configuration
#

set -euo pipefail

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[0;33m'
CYAN='\033[0;36m'
NC='\033[0m'

# Get repository root
REPO_ROOT="$(git rev-parse --show-toplevel)"
HOOKS_SOURCE="$REPO_ROOT/.githooks"
HOOKS_TARGET="$(git rev-parse --git-path hooks)"
VENV_DIR="$REPO_ROOT/venv"
# GitHub records this repository as a fork of rchain/pyrchain, so gh (and the
# web UI) offer the parent as the pull request base. Pin gh to this repository.
GH_REPO="F1R3FLY-io/pyf1r3fly"

# The Python the hooks resolve, in the hooks' own order.
hook_python() {
    if [[ -n "${VIRTUAL_ENV:-}" && -x "$VIRTUAL_ENV/bin/python" ]]; then
        echo "$VIRTUAL_ENV/bin/python"
    elif [[ -x "$REPO_ROOT/.venv/bin/python" ]]; then
        echo "$REPO_ROOT/.venv/bin/python"
    elif [[ -x "$REPO_ROOT/venv/bin/python" ]]; then
        echo "$REPO_ROOT/venv/bin/python"
    else
        echo "python3"
    fi
}

# Modules the hooks import. The pre-commit hook uses ruff when pyproject.toml
# configures it, and isort otherwise.
required_modules() {
    if grep -q '^\[tool\.ruff' "$REPO_ROOT/pyproject.toml" 2>/dev/null; then
        echo "pytest mypy ruff yaml"
    else
        echo "pytest mypy isort yaml"
    fi
}

missing_modules() {
    local py="$1" module missing=""
    for module in $(required_modules); do
        "$py" -c "import $module" >/dev/null 2>&1 || missing+="$module "
    done
    echo "${missing% }"
}

show_tools() {
    local py missing
    py="$(hook_python)"
    missing="$(missing_modules "$py")"
    echo "Hook Python: $py"
    if [[ -z "$missing" ]]; then
        echo -e "Tools: ${GREEN}all present${NC} ($(required_modules))"
    else
        echo -e "Tools: ${YELLOW}missing $missing${NC} (the hooks skip those checks)"
    fi
    shellcheck_note
}

# The shell linter is a system package, not a pip package: report it only.
shellcheck_note() {
    if ! command -v shellcheck >/dev/null 2>&1; then
        echo -e "${YELLOW}shellcheck is not on PATH${NC}; the hooks skip shell script linting (brew or apt install shellcheck)"
    fi
}

# Make sure the hooks' Python has their tools. Creates or completes venv/;
# never installs into an active virtualenv or a system Python.
ensure_tools() {
    local no_venv="$1" py missing
    py="$(hook_python)"
    missing="$(missing_modules "$py")"
    echo ""
    if [[ -z "$missing" ]]; then
        echo -e "${GREEN}Hook tools present${NC} in $py ($(required_modules))"
        shellcheck_note
        return 0
    fi
    shellcheck_note
    echo -e "${YELLOW}The hooks' Python ($py) is missing: $missing${NC}"
    if [[ "$no_venv" == "1" ]]; then
        echo "Install them with: pip install -e '.[dev]' (in the environment the hooks use)"
        return 0
    fi
    if [[ -n "${VIRTUAL_ENV:-}" && "$py" == "$VIRTUAL_ENV/bin/python" ]]; then
        echo "A virtualenv is active, so this script does not change it. Install with:"
        echo "  pip install -e '.[dev]'"
        return 0
    fi
    if [[ "$py" == "python3" ]]; then
        echo -e "${CYAN}Creating venv/ (gitignored) for the hooks...${NC}"
        python3 -m venv "$VENV_DIR"
        py="$VENV_DIR/bin/python"
    fi
    echo -e "${CYAN}Installing the dev extras into $(dirname "$(dirname "$py")")/...${NC}"
    "$py" -m pip install --quiet -e "${REPO_ROOT}[dev]"
    missing="$(missing_modules "$py")"
    if [[ -n "$missing" ]]; then
        echo -e "${RED}Still missing after install: $missing${NC}"
        return 1
    fi
    echo -e "${GREEN}Hook tools installed${NC} in $py"
}

# Make gh target this repository instead of the fork parent. Keeps a default
# repository that a developer already chose; never fails the install.
set_gh_default() {
    local current
    echo ""
    if ! command -v gh >/dev/null 2>&1; then
        echo -e "${YELLOW}gh is not installed${NC}; open pull requests against $GH_REPO by hand"
        return 0
    fi
    current=$(gh repo set-default --view 2>/dev/null || true)
    if [[ "$current" == "$GH_REPO" ]]; then
        echo -e "${GREEN}gh default repository${NC}: $GH_REPO"
    elif [[ -n "$current" ]]; then
        echo -e "${YELLOW}gh default repository is $current${NC}; this script does not change it"
        echo "  To target this repository: gh repo set-default $GH_REPO"
    elif gh repo set-default "$GH_REPO" >/dev/null 2>&1; then
        echo -e "${GREEN}gh default repository set${NC}: $GH_REPO (pull requests no longer default to rchain/pyrchain)"
    else
        echo -e "${YELLOW}Could not set the gh default repository${NC} (is gh authenticated?)"
        echo "  Run: gh repo set-default $GH_REPO"
    fi
}

show_status() {
    echo -e "${CYAN}Git Hooks Status${NC}"
    echo "================"

    local hooks_path
    hooks_path=$(git config --local core.hooksPath 2>/dev/null || echo "")

    if [[ -n "$hooks_path" ]]; then
        echo -e "core.hooksPath: ${GREEN}$hooks_path${NC}"
        echo "Method: core.hooksPath (git-native)"
    elif [[ -f "$HOOKS_TARGET/pre-push" || -f "$HOOKS_TARGET/pre-commit" ]]; then
        echo -e "Hooks installed: ${GREEN}$HOOKS_TARGET${NC}"
        echo "Method: copied to .git/hooks/"
    else
        echo -e "${YELLOW}No hooks configured${NC}"
        echo ""
        echo "Run: $0 to install hooks"
    fi

    echo ""
    echo "Available hooks in $HOOKS_SOURCE:"
    for hook in "$HOOKS_SOURCE"/*; do
        if [[ -f "$hook" ]]; then
            local name
            name=$(basename "$hook")
            if [[ -x "$hook" ]]; then
                echo -e "  - $name ${GREEN}(executable)${NC}"
            else
                echo -e "  - $name ${YELLOW}(not executable)${NC}"
            fi
        fi
    done

    echo ""
    show_tools
    if command -v gh >/dev/null 2>&1; then
        echo "gh default repository: $(gh repo set-default --view 2>/dev/null || true)"
    fi
}

install_via_hookspath() {
    echo -e "${CYAN}Installing hooks via core.hooksPath...${NC}"

    # Set relative path from repo root
    git config --local core.hooksPath .githooks

    # Ensure hooks are executable
    chmod +x "$HOOKS_SOURCE"/*

    echo -e "${GREEN}Done!${NC} Git will now use hooks from .githooks/"
    echo ""
    echo "Installed hooks:"
    for hook in "$HOOKS_SOURCE"/*; do
        if [[ -f "$hook" && -x "$hook" ]]; then
            echo "  - $(basename "$hook")"
        fi
    done
    echo ""
    echo "To verify: git config --local core.hooksPath"
}

install_via_copy() {
    echo -e "${CYAN}Installing hooks via copy to .git/hooks/...${NC}"

    # Remove core.hooksPath if set
    git config --local --unset core.hooksPath 2>/dev/null || true

    # Copy each hook (skip files with extensions like .md, .sh, .sample)
    for hook in "$HOOKS_SOURCE"/*; do
        if [[ -f "$hook" ]]; then
            local name
            name=$(basename "$hook")
            # Only copy files without extensions (pre-commit, pre-push, etc.)
            if [[ "$name" != *.* ]]; then
                cp "$hook" "$HOOKS_TARGET/$name"
                chmod +x "$HOOKS_TARGET/$name"
                echo "  Copied: $name"
            fi
        fi
    done

    echo -e "${GREEN}Done!${NC} Hooks copied to .git/hooks/"
}

remove_hooks() {
    echo -e "${CYAN}Removing hook configuration...${NC}"

    # Remove core.hooksPath
    if git config --local --unset core.hooksPath 2>/dev/null; then
        echo "  Removed core.hooksPath"
    fi

    # Remove copied hooks (only our hooks, not git samples)
    for hook in "$HOOKS_SOURCE"/*; do
        if [[ -f "$hook" ]]; then
            local name
            name=$(basename "$hook")
            if [[ -f "$HOOKS_TARGET/$name" && "$name" != *.sample ]]; then
                rm "$HOOKS_TARGET/$name"
                echo "  Removed: $name"
            fi
        fi
    done

    echo -e "${GREEN}Done!${NC} Hook configuration removed"
    echo "venv/ is left in place; delete it yourself if you no longer need it."
}

usage() {
    echo "Usage: $0 [--copy] [--no-venv] | --status | --remove | --help"
    echo ""
    echo "Options:"
    echo "  (default)   Install via core.hooksPath (recommended)"
    echo "  --copy      Copy hooks to .git/hooks/"
    echo "  --no-venv   Do not create venv/ or install tools; only report what is missing"
    echo "  --status    Show current hook configuration and the hooks' tools"
    echo "  --remove    Remove hook configuration"
    echo "  --help      Show this help"
}

# Parse arguments
mode="hookspath"
no_venv=0
for arg in "$@"; do
    case "$arg" in
        --status) mode="status" ;;
        --copy) mode="copy" ;;
        --remove) mode="remove" ;;
        --no-venv) no_venv=1 ;;
        --help|-h) mode="help" ;;
        *)
            echo -e "${RED}Unknown option: $arg${NC}"
            echo "Run: $0 --help"
            exit 1
            ;;
    esac
done

case "$mode" in
    status) show_status ;;
    remove) remove_hooks ;;
    help) usage ;;
    copy)
        install_via_copy
        ensure_tools "$no_venv"
        set_gh_default
        ;;
    hookspath)
        install_via_hookspath
        ensure_tools "$no_venv"
        set_gh_default
        ;;
esac
