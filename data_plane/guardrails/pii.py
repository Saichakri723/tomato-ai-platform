"""PII redaction for English and Hindi (Devanagari) text.

Redacts BEFORE sending prompts to any external LLM provider and BEFORE writing
previews to trace logs:
  - Indian & international phone numbers (+91 / 10-digit mobile / Devanagari digits)
  - Email addresses
  - Aadhaar numbers (12 digits with optional spaces/hyphens, ASCII or Devanagari)
  - PAN numbers (ABCDE1234F)
  - Hindi contextual PII markers (e.g., फोन / मोबाइल / आधार / पैन followed by number)
"""

import re
from typing import Any

from data_plane.schemas import ChatMessage

# Map Devanagari digits (०-९) to ASCII (0-9) for reliable Aadhaar/phone matching
_DEVANAGARI_DIGITS = str.maketrans("०१२३४५६७८९", "0123456789")

EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
PAN_RE = re.compile(r"\b[A-Z]{5}[0-9]{4}[A-Z]\b")
AADHAAR_RE = re.compile(r"(?<!\d)(?:\d{4}[\s-]?){2}\d{4}(?!\d)")
PHONE_RE = re.compile(r"(?<!\d)(?:\+?91[\s-]?)?[6-9]\d{4}[\s-]?\d{5}(?!\d)")
HINDI_PHONE_CTX_RE = re.compile(
    r"(फोन(?:\s*नंबर)?|मोबाइल(?:\s*नंबर)?|संपर्क|फ़ोन)\s*[:\-]?\s*([०-९\d\s\+\-]{10,15})"
)
HINDI_AADHAAR_CTX_RE = re.compile(
    r"(आधार(?:\s*(?:नंबर|संख्या|कार्ड))?)\s*[:\-]?\s*([०-९\d\s\-]{12,16})"
)
HINDI_PAN_CTX_RE = re.compile(
    r"(पैन(?:\s*(?:नंबर|संख्या|कार्ड))?)\s*[:\-]?\s*([A-Za-z0-9]{10})"
)


def _replace_with_count(pattern: re.Pattern[str], text: str, replacement: str) -> tuple[str, int]:
    return pattern.subn(replacement, text)


def redact_text(text: str) -> tuple[str, int]:
    """Redact all PII patterns in a string and return (redacted_text, count)."""
    if not text:
        return text, 0

    total = 0

    # 1. Contextual Hindi patterns (handles Devanagari labels & numerals)
    def _sub_hindi_phone(m: re.Match[str]) -> str:
        return f"{m.group(1)}: [REDACTED_PHONE]"

    def _sub_hindi_aadhaar(m: re.Match[str]) -> str:
        return f"{m.group(1)}: [REDACTED_AADHAAR]"

    def _sub_hindi_pan(m: re.Match[str]) -> str:
        return f"{m.group(1)}: [REDACTED_PAN]"

    text, n = HINDI_AADHAAR_CTX_RE.subn(_sub_hindi_aadhaar, text)
    total += n
    text, n = HINDI_PHONE_CTX_RE.subn(_sub_hindi_phone, text)
    total += n
    text, n = HINDI_PAN_CTX_RE.subn(_sub_hindi_pan, text)
    total += n

    # 2. If Devanagari digits remain, check translated copy for standalone Aadhaar/phone
    if any("\u0966" <= ch <= "\u096f" for ch in text):
        normalized = text.translate(_DEVANAGARI_DIGITS)
        if AADHAAR_RE.search(normalized) or PHONE_RE.search(normalized):
            text = normalized

    # 3. Standard English/numeric patterns (order matters: Aadhaar 12-digit before phone 10-digit)
    text, n = _replace_with_count(EMAIL_RE, text, "[REDACTED_EMAIL]")
    total += n
    text, n = _replace_with_count(PAN_RE, text, "[REDACTED_PAN]")
    total += n
    text, n = _replace_with_count(AADHAAR_RE, text, "[REDACTED_AADHAAR]")
    total += n
    text, n = _replace_with_count(PHONE_RE, text, "[REDACTED_PHONE]")
    total += n

    return text, total


def redact_messages(messages: list[ChatMessage]) -> tuple[list[ChatMessage], int]:
    """Return new list of ChatMessages with PII redacted + total redaction count."""
    redacted_msgs: list[ChatMessage] = []
    total_redactions = 0

    for msg in messages:
        if msg.tool_calls:
            calls = []
            for call in msg.tool_calls:
                function = dict(call.get("function") or {})
                if isinstance(function.get("arguments"), str):
                    function["arguments"], count = redact_text(function["arguments"])
                    total_redactions += count
                calls.append({**call, "function": function})
            msg = msg.model_copy(update={"tool_calls": calls})
        if isinstance(msg.content, str):
            new_content, count = redact_text(msg.content)
            total_redactions += count
            redacted_msgs.append(msg.model_copy(update={"content": new_content}))
        elif isinstance(msg.content, list):
            new_parts: list[Any] = []
            for part in msg.content:
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    new_text, count = redact_text(part["text"])
                    total_redactions += count
                    new_parts.append({**part, "text": new_text})
                else:
                    new_parts.append(part)
            redacted_msgs.append(msg.model_copy(update={"content": new_parts}))
        else:
            redacted_msgs.append(msg)

    return redacted_msgs, total_redactions
