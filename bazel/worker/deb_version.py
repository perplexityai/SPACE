"""Compare Debian binary versions per Debian Policy section 5.6.12."""

from __future__ import annotations

import re


def _part(text: str) -> list[tuple[tuple[int, ...], int]]:
    # Non-digit spans sort tilde before end, then letters, then punctuation.
    # Include an explicit end marker so a trailing tilde sorts before absence.
    result = []
    for letters, digits in re.findall(r"([^0-9]*)([0-9]*)", text):
        weights = tuple(
            -1 if c == "~" else ord(c) if c.isalpha() else 256 + ord(c) for c in letters
        )
        result.append(((*weights, 0), int(digits or "0")))
    return result


def _version(text: str):
    epoch, _, rest = text.partition(":")
    if not rest:
        epoch, rest = "0", text
    upstream, _, revision = rest.rpartition("-")
    if not upstream:
        upstream, revision = rest, "0"
    return int(epoch or "0"), _part(upstream), _part(revision)


def satisfies(version: str, relation: str, required: str) -> bool:
    actual, bound = _version(version), _version(required)
    return {
        "<<": actual < bound,
        "<=": actual <= bound,
        "=": actual == bound,
        ">=": actual >= bound,
        ">>": actual > bound,
    }[relation]
