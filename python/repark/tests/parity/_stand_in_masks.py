from __future__ import annotations

import re
from typing import Any, Protocol

from test_aws_acceptance_stale_append import masked

NAME_START = r"(?:(?<![a-z0-9])|(?<=%2f)|(?<=%252f)|(?<=%25252f)|(?<=%3a)|(?<=%253a)|(?<=%25253a))"
NAME_END = r"(?![a-z0-9])"
IAM_NAME = r"[\w+=,.@-]+"
LEARN = re.compile(
    rf"assumed-role/({IAM_NAME})/({IAM_NAME})"
    rf"|:role/(?:{IAM_NAME}/)*({IAM_NAME})|:user/(?:{IAM_NAME}/)*({IAM_NAME})",
    re.IGNORECASE,
)
LEARNED_LABELS = ("<role>", "<session>", "<role>", "<user>")
LEARNED: dict[str, str] = {}
VOLATILE: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"headers: \{[^{}]*\}"), "headers: {}"),
    (re.compile(r", body: SdkBody \{.*?retryable: \w+ \}"), ""),
    (re.compile(r", extensions: Extensions \{ extensions_1x: \{[^{}]*\} \}"), ""),
    (re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"), "<uuid>"),
    (re.compile(r"https?://[^/\s,'\"]+"), "<endpoint>"),
    (re.compile(r"[0-9a-z]+(?:-[0-9a-z]+)*--table-s3"), "<bucket>--table-s3"),
    (re.compile(r"(request_id\\?\"?:\s*\\?\"?)[\w+/=-]*", re.IGNORECASE), r"\1<id>"),
)


class Masking(Protocol):
    def mask(self, text: str) -> str: ...


def learn(text: str) -> None:
    for found in LEARN.finditer(text):
        for name, label in zip(found.groups(), LEARNED_LABELS, strict=True):
            if name and len(name) >= 3:
                LEARNED.setdefault(name, label)


def unlearned(text: str) -> str:
    for name in sorted(LEARNED, key=len, reverse=True):
        shape = rf"(?<![\w+=,.@<>-]){re.escape(name)}(?![\w+=,.@<>-])"
        text = re.sub(shape, LEARNED[name], text, flags=re.IGNORECASE)
    return text


def scrubbed(text: str, names: Masking) -> str:
    learn(text)
    text = names.mask(text)
    for pattern, replacement in VOLATILE:
        text = pattern.sub(replacement, text)
    return unlearned(masked(text))


def scrubbed_value(value: Any, names: Masking) -> Any:
    if isinstance(value, str):
        return scrubbed(value, names)
    if isinstance(value, list | tuple):
        return [scrubbed_value(item, names) for item in value]
    return value
