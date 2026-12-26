"""Per-team blocked-topics check applied to user messages before routing."""

import re

from data_plane.schemas import ChatMessage


def check_blocked_topics(
    messages: list[ChatMessage],
    blocked_topics: list[str],
) -> tuple[bool, str | None]:
    """Return (is_allowed, matched_topic) for the team's blocked_topics list."""
    if not blocked_topics:
        return True, None

    user_texts: list[str] = []
    for msg in messages:
        if msg.role != "user":
            continue
        if isinstance(msg.content, str):
            user_texts.append(msg.content)
        elif isinstance(msg.content, list):
            for part in msg.content:
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    user_texts.append(part["text"])

    combined = " ".join(user_texts).lower()
    for topic in blocked_topics:
        clean = (topic or "").strip().lower()
        if not clean:
            continue
        # Use word boundaries for short single words to avoid false positives
        if len(clean.split()) == 1:
            if re.search(rf"\b{re.escape(clean)}\b", combined):
                return False, topic
        else:
            if clean in combined:
                return False, topic

    return True, None
