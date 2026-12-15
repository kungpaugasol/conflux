"""Shared numeric-token extraction for README claim mapping."""

from __future__ import annotations

import re

_NUMBER_RE = re.compile(r"(?<![A-Za-z0-9_./-])-?\d+(?:\.\d+)?%?")
_LINK_TARGET_RE = re.compile(r"\]\([^)]*\)")
_CODE_SPAN_RE = re.compile(r"`[^`]*`")
_COMMIT_RE = re.compile(r"\b[0-9a-f]{40}\b")
_DATE_RE = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")


def normalize_text(text: str) -> str:
    text = _LINK_TARGET_RE.sub("]", text)
    text = _CODE_SPAN_RE.sub(" ", text)
    text = _COMMIT_RE.sub(" ", text)
    text = _DATE_RE.sub(" ", text)
    return text


def extract_numeric_tokens(text: str) -> list[str]:
    tokens = []
    seen = set()
    for match in _NUMBER_RE.finditer(normalize_text(text)):
        token = match.group(0)
        if token not in seen:
            seen.add(token)
            tokens.append(token)
    return tokens
