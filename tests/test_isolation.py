"""Isolation check ensuring this repo contains only public WeChat WebOT references."""

from __future__ import annotations

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
EXCLUDED_DIRS = {".venv", ".git", "__pycache__", ".pytest_cache"}


def _forbidden_tokens() -> list[str]:
    # Constructed via concatenation so this test file itself contains no literal matches.
    return [
        "wechat-webot-" + "service",
        "wechat-webot-" + "relay",
        "wechat-webot-" + "admin",
        "wechat-webot-" + "slim-client",
        "wechat-webot-" + "deployment",
        "wechat-webot-" + "portal",
        "wechat-webot-" + "dashboard",
        "wechat-webot-" + "tests",
        "inner" + "api",
        "admin" + "api",
        "matrix." + "wechat",
        "wechatwebot" + ".dev",
        "webot." + "localhost",
        "code.qiming" + ".cloud",
        "MANAGED_" + "API_KEY",
        "X-Webot-Cloud" + "-Call",
        "webot-message" + "-store",
        "SQL" + "Cipher",
        "/Users/" + "mickemin",
    ]


def test_no_forbidden_internal_references() -> None:
    tokens = _forbidden_tokens()
    matches: list[str] = []

    for path in sorted(REPO_ROOT.rglob("*")):
        if not path.is_file():
            continue
        if any(part in EXCLUDED_DIRS for part in path.relative_to(REPO_ROOT).parts):
            continue
        try:
            content = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        lowered = content.lower()
        rel = path.relative_to(REPO_ROOT)
        for token in tokens:
            if token.lower() in lowered:
                matches.append(f"{rel}: matched forbidden token {token!r}")

    assert not matches, "Found forbidden references:\n" + "\n".join(matches)
