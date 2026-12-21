"""In-process PII scrubbing with typed, keyed pseudonyms (principle P6).

Regex detectors plus checksums keep false positives low. Names, addresses and
free-text health data need an NER adapter (e.g. Microsoft Presidio) in `extra`.
"""

from __future__ import annotations

import hashlib
import hmac
import re
from collections.abc import Callable
from dataclasses import dataclass, field


def luhn_ok(digits: str) -> bool:
    d = [int(c) for c in digits if c.isdigit()]
    if len(d) < 13:
        return False
    total = 0
    for i, x in enumerate(reversed(d)):
        if i % 2:
            x *= 2
            x -= 9 if x > 9 else 0
        total += x
    return total % 10 == 0


def iban_ok(raw: str) -> bool:
    s = raw.replace(" ", "").upper()
    if not 15 <= len(s) <= 34:
        return False
    num = "".join(str(int(c, 36)) for c in s[4:] + s[:4])
    return int(num) % 97 == 1


def ahv_ok(raw: str) -> bool:
    """Swiss AHV/AVS number: 756.XXXX.XXXX.XC with an EAN-13 check digit."""
    d = [int(c) for c in raw if c.isdigit()]
    if len(d) != 13 or d[:3] != [7, 5, 6]:
        return False
    s = sum(x * (3 if i % 2 else 1) for i, x in enumerate(d[:12]))
    return (10 - s % 10) % 10 == d[12]


@dataclass(frozen=True)
class Detector:
    kind: str
    pattern: re.Pattern
    valid: Callable[[str], bool] = lambda s: True


DEFAULT_DETECTORS = (
    Detector("EMAIL", re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")),
    Detector("IBAN", re.compile(r"\b[A-Z]{2}\d{2}(?: ?[A-Z0-9]{4}){2,7}(?: ?[A-Z0-9]{1,3})?\b"), iban_ok),
    Detector("AHV", re.compile(r"\b756[.\s]?\d{4}[.\s]?\d{4}[.\s]?\d{2}\b"), ahv_ok),
    Detector("CARD", re.compile(r"\b(?:\d[ -]?){13,19}\b"), luhn_ok),
)


@dataclass
class Scrubber:
    key: bytes
    detectors: list[Detector] = field(default_factory=lambda: list(DEFAULT_DETECTORS))
    extra: list[Detector] = field(default_factory=list)

    def pseudonym(self, value: str, kind: str) -> str:
        mac = hmac.new(self.key, f"{kind}:{value}".encode(), hashlib.sha256).hexdigest()
        return f"<{kind}:{mac[:8]}>"

    def scrub(self, text: str) -> tuple[str, dict[str, int]]:
        counts: dict[str, int] = {}
        for det in [*self.detectors, *self.extra]:
            def repl(m: re.Match, det: Detector = det) -> str:
                value = m.group(0).strip()
                if not det.valid(value):
                    return m.group(0)
                counts[det.kind] = counts.get(det.kind, 0) + 1
                return self.pseudonym(value, det.kind)
            text = det.pattern.sub(repl, text)
        return text, counts
