"""scripts/pr-link.sh prints the pull request link that the pre-push hook shows."""

import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "pr-link.sh"
COMPARE = "https://github.com/F1R3FLY-io/pyf1r3fly/compare"
SSH = "git@github.com:F1R3FLY-io/pyf1r3fly.git"


def _link(url: str, ref: str) -> str:
    result = subprocess.run(
        ["bash", str(SCRIPT), url, ref], capture_output=True, text=True, check=True
    )
    return result.stdout.strip()


@pytest.mark.parametrize(
    "url",
    [
        SSH,
        "https://github.com/F1R3FLY-io/pyf1r3fly.git",
        "https://github.com/F1R3FLY-io/pyf1r3fly",
        "ssh://git@github.com/f1r3fly-io/pyf1r3fly.git",
    ],
)
def test_feature_branch_compares_against_dev(url: str) -> None:
    assert _link(url, "refs/heads/feat/x") == f"{COMPARE}/dev...feat/x?expand=1"


@pytest.mark.parametrize("branch", ["promote/dev-2026-12-01", "hotfix/mergify-config"])
def test_promote_and_hotfix_compare_against_main(branch: str) -> None:
    assert _link(SSH, f"refs/heads/{branch}") == f"{COMPARE}/main...{branch}?expand=1"


def test_backmerge_compares_against_dev() -> None:
    assert (
        _link(SSH, "refs/heads/backmerge/main-abc")
        == f"{COMPARE}/dev...backmerge/main-abc?expand=1"
    )


def test_fork_compares_across_repositories() -> None:
    link = _link("git@github.com:someone/pyf1r3fly.git", "refs/heads/fix/y")
    assert link == f"{COMPARE}/dev...someone:fix/y?expand=1"


@pytest.mark.parametrize(
    "url,ref",
    [
        (SSH, "refs/heads/dev"),
        (SSH, "refs/heads/main"),
        (SSH, "refs/heads/master"),
        (SSH, "refs/tags/v1.0.0"),
        (SSH, ""),
        ("git@gitlab.com:F1R3FLY-io/pyf1r3fly.git", "refs/heads/feat/x"),
        ("/tmp/local-remote", "refs/heads/feat/x"),
    ],
)
def test_no_link(url: str, ref: str) -> None:
    assert _link(url, ref) == ""
