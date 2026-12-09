"""Streaming JSONL reader with defensive validation and early PII exclusion."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.config import EXPECTED_PAYMENT_TYPE

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ReadMetrics:
    """Data-quality counters collected while reading the raw JSONL file."""

    total_lines: int = 0
    valid_records: int = 0
    malformed_json_lines: int = 0
    invalid_records: int = 0
    non_card_records: int = 0


def _extract_minimal_record(raw: Any, line_number: int) -> tuple[dict[str, Any] | None, str]:
    """Validate one JSON transaction and keep only required fields (dropping PII like card_holder).

    Returns ``(record, reason)`` where ``reason`` is ``"ok"``, ``"non_card"``, or ``"invalid"``.
    """
    if not isinstance(raw, dict):
        logger.warning("Line %d skipped: JSON root is not an object.", line_number)
        return None, "invalid"

    payment_method = raw.get("payment_method_type")
    if not isinstance(payment_method, dict):
        logger.warning("Line %d skipped: missing or invalid 'payment_method_type'.", line_number)
        return None, "invalid"

    if payment_method.get("type") != EXPECTED_PAYMENT_TYPE:
        return None, "non_card"

    extra = payment_method.get("extra")
    if not isinstance(extra, dict):
        logger.warning(
            "Line %d skipped: missing or invalid 'payment_method_type.extra'.", line_number
        )
        return None, "invalid"

    required_strings = {
        "id": raw.get("id"),
        "created_at": raw.get("created_at"),
        "status": raw.get("status"),
        "bin": extra.get("bin"),
    }
    for field_name, value in required_strings.items():
        if not isinstance(value, str) or not value.strip():
            logger.warning("Line %d skipped: missing or invalid '%s'.", line_number, field_name)
            return None, "invalid"

    amount_in_cents = raw.get("amount_in_cents")
    if (
        isinstance(amount_in_cents, bool)
        or not isinstance(amount_in_cents, int)
        or amount_in_cents < 0
    ):
        logger.warning(
            "Line %d skipped: invalid 'amount_in_cents' (%r).", line_number, amount_in_cents
        )
        return None, "invalid"

    return (
        {
            "transaction_id": required_strings["id"].strip(),
            "created_at": required_strings["created_at"].strip(),
            "status": required_strings["status"].strip().upper(),
            "bin": required_strings["bin"].strip(),
            "amount_in_cents": amount_in_cents,
        },
        "ok",
    )


def read_transactions_jsonl(file_path: Path) -> tuple[list[dict[str, Any]], ReadMetrics]:
    """Stream a JSONL file line by line, validating records and returning ``(records, metrics)``."""
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"Input file not found: {path}")

    records: list[dict[str, Any]] = []
    total_lines = 0
    malformed_json_lines = 0
    invalid_records = 0
    non_card_records = 0

    with path.open("r", encoding="utf-8") as handle:
        for line_number, raw_line in enumerate(handle, start=1):
            stripped = raw_line.strip()
            if not stripped:
                continue

            total_lines += 1
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError as exc:
                malformed_json_lines += 1
                logger.warning("Line %d skipped: malformed JSON (%s).", line_number, exc.msg)
                continue

            record, reason = _extract_minimal_record(parsed, line_number)
            if reason == "ok" and record is not None:
                records.append(record)
            elif reason == "non_card":
                non_card_records += 1
            else:
                invalid_records += 1

    metrics = ReadMetrics(
        total_lines=total_lines,
        valid_records=len(records),
        malformed_json_lines=malformed_json_lines,
        invalid_records=invalid_records,
        non_card_records=non_card_records,
    )
    logger.info(
        "Read complete | lines=%d valid=%d malformed_json=%d invalid=%d non_card=%d",
        metrics.total_lines,
        metrics.valid_records,
        metrics.malformed_json_lines,
        metrics.invalid_records,
        metrics.non_card_records,
    )
    return records, metrics
