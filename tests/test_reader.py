"""Unit tests for the streaming JSONL transaction reader."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.reader import read_transactions_jsonl


def _make_tx(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "id": "tx-001",
        "created_at": "2024-07-03 16:12:37",
        "updated_at": "2024-07-03 16:13:29",
        "status": "APPROVED",
        "payment_method_type": {
            "type": "CARD",
            "extra": {
                "bin": "450668",
                "card_holder": "Roberto Vargas",
                "is_three_ds": True,
                "processor_response_code": "00",
            },
            "installments": 1,
        },
        "amount_in_cents": 5155064,
    }
    base.update(overrides)
    return base


def test_read_valid_jsonl_extracts_minimal_fields_and_drops_pii(tmp_path: Path) -> None:
    jsonl_file = tmp_path / "valid.jsonl"
    lines = [
        json.dumps(_make_tx(id="tx-1", amount_in_cents=10050)),
        "",  # blank line should be ignored
        json.dumps(_make_tx(id="tx-2", status="declined", amount_in_cents=25000)),
    ]
    jsonl_file.write_text("\n".join(lines), encoding="utf-8")

    records, metrics = read_transactions_jsonl(jsonl_file)

    assert metrics.total_lines == 2
    assert metrics.valid_records == 2
    assert metrics.malformed_json_lines == 0
    assert metrics.invalid_records == 0
    assert metrics.non_card_records == 0

    assert records[0] == {
        "transaction_id": "tx-1",
        "created_at": "2024-07-03 16:12:37",
        "status": "APPROVED",
        "bin": "450668",
        "amount_in_cents": 10050,
    }
    assert records[1]["status"] == "DECLINED"
    # Verify PII fields are never kept in memory after read
    assert "card_holder" not in records[0]


def test_read_skips_malformed_json_non_card_and_invalid_rows(tmp_path: Path) -> None:
    jsonl_file = tmp_path / "mixed.jsonl"
    non_card = _make_tx(id="tx-pse")
    non_card["payment_method_type"] = {"type": "PSE", "extra": {"bin": "450668"}}

    missing_bin = _make_tx(id="tx-nobin")
    missing_bin["payment_method_type"] = {"type": "CARD", "extra": {"bin": ""}}

    negative_amount = _make_tx(id="tx-neg", amount_in_cents=-100)
    bool_amount = _make_tx(id="tx-bool", amount_in_cents=True)

    lines = [
        json.dumps(_make_tx(id="tx-ok")),
        "{this is not valid json",
        json.dumps(["not-a-dict"]),
        json.dumps(non_card),
        json.dumps(missing_bin),
        json.dumps(negative_amount),
        json.dumps(bool_amount),
    ]
    jsonl_file.write_text("\n".join(lines), encoding="utf-8")

    records, metrics = read_transactions_jsonl(jsonl_file)

    assert metrics.total_lines == 7
    assert metrics.valid_records == 1
    assert metrics.malformed_json_lines == 1
    assert metrics.non_card_records == 1
    assert metrics.invalid_records == 4
    assert records[0]["transaction_id"] == "tx-ok"


def test_read_raises_file_not_found_for_missing_input(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        read_transactions_jsonl(tmp_path / "does_not_exist.jsonl")
