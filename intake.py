"""Pure Telegram intake: every recognized phone number is a CRM candidate.

Do not interpret message wording to drop a possible customer. The CRM
duplicate check, durable delivery queue and request UID protect downstream.
"""

import re
from dataclasses import dataclass


# Russian phones with +7, 7, 8, and the common bare 10-digit mobile format.
PHONE_RE = re.compile(
    r'(?<!\d)(?:(?:\+7|7|8)[\s().-]*\d{3}|9\d{2})'
    r'[\s().-]*\d{3}[\s().-]*\d{2}[\s().-]*\d{2}(?!\d)'
)


@dataclass(frozen=True)
class Decision:
    kind: str  # new_request | ignore
    reason: str
    phones: tuple[str, ...]
    confidence: int = 0  # Deterministic rule, not a probability.


def normalize_phone(raw: str) -> str:
    digits = re.sub(r'\D', '', raw)
    if len(digits) == 10 and digits.startswith('9'):
        digits = '7' + digits
    elif len(digits) == 11 and digits.startswith('8'):
        digits = '7' + digits[1:]
    return '+' + digits


def phones_in(text: str) -> tuple[str, ...]:
    return tuple(dict.fromkeys(normalize_phone(m.group()) for m in PHONE_RE.finditer(text)))


def classify_message(text: str) -> Decision:
    phones = phones_in(text)
    if not phones:
        return Decision('ignore', 'no_phone', (), 0)
    # The user explicitly requires every phone-bearing message to be a lead
    # candidate. Status words, payment terms and requests for callbacks must
    # never cause a pre-CRM rejection.
    return Decision('new_request', 'phone_present', phones, 99)


def needs_manual_review(text: str, decision: Decision | None = None) -> bool:
    """Only CRM dedup decides; wording-based review is disabled."""
    return False


def event_uid(chat_id: int, message_id: int, phone: str) -> str:
    """Deterministic ID; distinct from the lead/customer phone identity."""
    import hashlib
    key = f'tg:v1:{chat_id}:{message_id}:{phone}'
    return 'tg_' + hashlib.sha256(key.encode('utf-8')).hexdigest()[:32]
