#!/usr/bin/env bash
#
# check-changes.sh - Run linting, static analysis and the unit tests
#
# The git hooks call this script; it also runs by hand.
#
#   scripts/check-changes.sh --staged              # staged files (pre-commit)
#   scripts/check-changes.sh --range BASE HEAD ... # files changed in BASE..HEAD pairs (pre-push)
#   scripts/check-changes.sh --all                 # every tracked file
#
# On the selected files: ruff (lint + format check, configured in
# pyproject.toml) on Python files; YAML validation; and
# the shellcheck linter on shell scripts. Always: `mypy f1r3fly` and the unit
# tier (the default `pytest` run, which deselects the integration tier).
#
# Every check reads the working tree. With partial staging, or when pushing
# commits that differ from the checkout, a check can see other content than
# the commits hold. Check only: this script never rewrites or stages files.
#
# Environment variables:
#   SKIP_RUFF=1          - Skip ruff lint
#   SKIP_FORMAT=1        - Skip ruff format check
#   SKIP_YAML=1          - Skip YAML validation
#   SKIP_SHELLCHECK=1    - Skip shellcheck
#   SKIP_MYPY=1          - Skip mypy
#   SKIP_TESTS=1         - Skip the unit tests
#   CHECK_NAME=...       - Name printed in the report (the hooks set it)
#   CHECK_STRICT=1       - Fail, instead of skip, a check whose tool is missing (CI)
#

set -euo pipefail

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[0;33m'
CYAN='\033[0;36m'
NC='\033[0m'

REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "$REPO_ROOT"

SKIP_RUFF="${SKIP_RUFF:-0}"
SKIP_FORMAT="${SKIP_FORMAT:-0}"
SKIP_YAML="${SKIP_YAML:-0}"
SKIP_SHELLCHECK="${SKIP_SHELLCHECK:-0}"
SKIP_MYPY="${SKIP_MYPY:-0}"
SKIP_TESTS="${SKIP_TESTS:-0}"
CHECK_NAME="${CHECK_NAME:-repository}"
CHECK_STRICT="${CHECK_STRICT:-0}"

usage() {
    echo "Usage: $0 --staged | --range BASE HEAD [BASE HEAD ...] | --all"
}

# Changed files that still exist, from the selected source.
changed_files() {
    case "$mode" in
        staged) git diff --cached --name-only --diff-filter=d ;;
        all) git ls-files ;;
        range)
            local i
            for ((i = 0; i < ${#ranges[@]}; i += 2)); do
                git diff --name-only --diff-filter=d "${ranges[i]}" "${ranges[i + 1]}"
            done | sort -u
            ;;
    esac
}

mode=""
ranges=()
case "${1:-}" in
    --staged) mode="staged" ;;
    --all) mode="all" ;;
    --range)
        mode="range"
        shift
        ranges=("$@")
        if [[ ${#ranges[@]} -eq 0 || $((${#ranges[@]} % 2)) -ne 0 ]]; then
            echo -e "${RED}--range needs BASE HEAD pairs${NC}" >&2
            usage >&2
            exit 2
        fi
        ;;
    --help | -h)
        usage
        exit 0
        ;;
    *)
        usage >&2
        exit 2
        ;;
esac

# The project's Python: the active virtualenv, then a repository venv, then
# python3 on PATH.
if [[ -n "${VIRTUAL_ENV:-}" && -x "$VIRTUAL_ENV/bin/python" ]]; then
    py="$VIRTUAL_ENV/bin/python"
elif [[ -x "$REPO_ROOT/.venv/bin/python" ]]; then
    py="$REPO_ROOT/.venv/bin/python"
elif [[ -x "$REPO_ROOT/venv/bin/python" ]]; then
    py="$REPO_ROOT/venv/bin/python"
else
    py="python3"
fi
has_module() { "$py" -c "import $1" > /dev/null 2>&1; }

# Sort the changed files by checker. f1r3fly/pb/ is generated code, which the
# linters exclude. Shell scripts are *.sh, the hooks, and files with a sh or
# bash shebang.
py_files=()
yaml_files=()
sh_files=()
while IFS= read -r f; do
    [[ -f "$f" ]] || continue
    case "$f" in
        f1r3fly/pb/*) ;;
        *.py | *.pyi) py_files+=("$f") ;;
        *.yml | *.yaml) yaml_files+=("$f") ;;
        *.sh | .githooks/*) sh_files+=("$f") ;;
        *)
            if head -n 1 "$f" 2> /dev/null | grep -qE '^#!.*[/ ](ba)?sh( |$)'; then
                sh_files+=("$f")
            fi
            ;;
    esac
done < <(changed_files)

# git exports GIT_INDEX_FILE, GIT_DIR and other GIT_* variables to hooks.
# The file lists above need them. The tools below must not inherit them: a
# test that runs git in a temporary repository would otherwise act on this
# repository's index. f1r3node-rust's pre-commit drops them for cargo too.
while IFS= read -r git_var; do
    unset "$git_var"
done < <(compgen -e | grep '^GIT_' || true)

echo ""
echo -e "${CYAN}Running ${CHECK_NAME} checks...${NC}"
echo "================================"

FAILED=0

# report LABEL MESSAGE: print one result line
report() { echo -e "  ${CYAN}[$1]${NC}  $2"; }

# missing_tool LABEL REASON: a check whose tool is not installed. It skips,
# or fails under CHECK_STRICT=1 (CI), where a skipped check must not pass.
missing_tool() {
    if [[ "$CHECK_STRICT" == "1" ]]; then
        report "$1" "${RED}FAIL${NC} ($2)"
        FAILED=1
    else
        report "$1" "${YELLOW}SKIP${NC} ($2)"
    fi
}

# run_check LABEL COUNT COMMAND...: run COMMAND; print PASS, or FAIL and its output
run_check() {
    local label="$1" count="$2"
    shift 2
    local out
    out=$(mktemp)
    if "$@" > "$out" 2>&1; then
        report "$label" "${GREEN}PASS${NC} ($count files)"
    else
        report "$label" "${RED}FAIL${NC}"
        echo ""
        cat "$out"
        echo ""
        FAILED=1
    fi
    rm -f "$out"
}

if [[ ${#py_files[@]} -gt 0 ]]; then
    if ! has_module ruff; then
        missing_tool "ruff" "ruff not installed in $py; run ./scripts/setup-hooks.sh"
    else
        [[ "$SKIP_RUFF" == "1" ]] ||
            run_check "ruff lint" "${#py_files[@]}" "$py" -m ruff check "${py_files[@]}"
        [[ "$SKIP_FORMAT" == "1" ]] ||
            run_check "ruff format" "${#py_files[@]}" "$py" -m ruff format --check "${py_files[@]}"
    fi
fi

if [[ ${#yaml_files[@]} -gt 0 && "$SKIP_YAML" != "1" ]]; then
    if ! has_module yaml; then
        missing_tool "yaml" "pyyaml not installed in $py; run ./scripts/setup-hooks.sh"
    else
        yaml_failed=0
        for yaml_file in "${yaml_files[@]}"; do
            if ! "$py" -c 'import sys, yaml; yaml.safe_load(open(sys.argv[1]))' "$yaml_file" > /dev/null 2>&1; then
                report "yaml" "${yaml_file} ${RED}FAIL${NC} (invalid YAML)"
                yaml_failed=1
            fi
        done
        if [[ $yaml_failed -eq 0 ]]; then
            report "yaml" "${GREEN}PASS${NC} (${#yaml_files[@]} files)"
        else
            FAILED=1
        fi
    fi
fi

if [[ ${#sh_files[@]} -gt 0 && "$SKIP_SHELLCHECK" != "1" ]]; then
    if command -v shellcheck > /dev/null 2>&1; then
        run_check "shellcheck" "${#sh_files[@]}" shellcheck "${sh_files[@]}"
    else
        missing_tool "shellcheck" "shellcheck not on PATH; brew or apt install shellcheck"
    fi
fi

if [[ ${#py_files[@]} -eq 0 && ${#yaml_files[@]} -eq 0 && ${#sh_files[@]} -eq 0 ]]; then
    report "lint" "${YELLOW}SKIP${NC} (no changed Python, YAML or shell files)"
fi

if [[ "$SKIP_MYPY" == "1" ]]; then
    report "mypy" "${YELLOW}SKIP${NC} (SKIP_MYPY=1)"
elif ! has_module mypy; then
    missing_tool "mypy" "mypy not installed in $py; run ./scripts/setup-hooks.sh"
else
    mypy_out=$(mktemp)
    if "$py" -m mypy f1r3fly > "$mypy_out" 2>&1; then
        report "mypy" "${GREEN}PASS${NC} ($(tail -n 1 "$mypy_out"))"
    else
        report "mypy" "${RED}FAIL${NC}"
        echo ""
        cat "$mypy_out"
        echo ""
        FAILED=1
    fi
    rm -f "$mypy_out"
fi

if [[ "$SKIP_TESTS" == "1" ]]; then
    report "pytest" "${YELLOW}SKIP${NC} (SKIP_TESTS=1)"
elif ! has_module pytest; then
    # Announce rather than silently pass: a check that cannot verify must not
    # look like a check that verified.
    missing_tool "pytest" "pytest not installed in $py; run ./scripts/setup-hooks.sh"
else
    out=$(mktemp)
    # Capture pytest's status directly. Do NOT wrap this in `if ... fi` and
    # read $? afterwards: that yields the `if` statement's status (0).
    set +e
    "$py" -m pytest -q > "$out" 2>&1
    rc=$?
    set -e
    if [[ $rc -eq 0 ]]; then
        report "pytest" "${GREEN}PASS${NC} ($(tail -n 1 "$out"))"
    elif [[ $rc -eq 5 ]]; then
        # pytest exits 5 when it collected nothing: the suite vanished, which
        # is the outcome this check exists to prevent.
        report "pytest" "${RED}FAIL${NC} (collected no tests; did the path or pytest config change?)"
        FAILED=1
    else
        report "pytest" "${RED}FAIL${NC} (pytest exit $rc)"
        echo ""
        cat "$out"
        echo ""
        FAILED=1
    fi
    rm -f "$out"
fi

echo "================================"
if [[ $FAILED -eq 0 ]]; then
    echo -e "${GREEN}All ${CHECK_NAME} checks passed.${NC}"
    echo ""
    exit 0
fi
echo -e "${RED}${CHECK_NAME} checks failed.${NC}"
echo "Fix the issues (for ruff: ruff check --fix, ruff format) and try again."
echo ""
exit 1
