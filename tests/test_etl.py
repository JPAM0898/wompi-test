"""Unit and integration tests for transformation, Parquet schema, and idempotency."""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq

from src.config import OUTPUT_SCHEMA
from src.etl import build_approved_summary, run_etl, write_summary_parquet
from src.main import main


def _record(
    transaction_id: str,
    created_at: str,
    status: str,
    bin_code: str,
    amount_in_cents: int,
) -> dict[str, object]:
    return {
        "transaction_id": transaction_id,
        "created_at": created_at,
        "status": status,
        "bin": bin_code,
        "amount_in_cents": amount_in_cents,
    }


def _jsonl_row(
    tx_id: str,
    created_at: str,
    updated_at: str,
    status: str,
    bin_code: str,
    amount_in_cents: int,
) -> str:
    return json.dumps(
        {
            "id": tx_id,
            "created_at": created_at,
            "updated_at": updated_at,
            "status": status,
            "payment_method_type": {
                "type": "CARD",
                "extra": {"bin": bin_code, "card_holder": "Test User"},
                "installments": 1,
            },
            "amount_in_cents": amount_in_cents,
        }
    )


def test_build_approved_summary_aggregates_and_preserves_decimal_precision() -> None:
    records = [
        _record("tx-1", "2024-09-11 08:00:00", "APPROVED", "438108", 2143363),
        _record("tx-2", "2024-09-11 12:30:00", "APPROVED", "438108", 49356781),
        _record("tx-3", "2024-09-11 23:59:59", "APPROVED", "438108", 33905861),
        _record("tx-4", "2024-09-11 14:00:00", "DECLINED", "438108", 9999999),
        _record("tx-5", "2024-09-10 09:15:00", "APPROVED", "004123", 1005),
        _record("tx-6", "2024-09-10 10:00:00", "ERROR", "004123", 50000),
    ]

    summary, metrics = build_approved_summary(records)

    assert metrics.input_records == 6
    assert metrics.duplicate_ids_dropped == 0
    assert metrics.non_approved_filtered == 2
    assert metrics.approved_records == 4
    assert metrics.output_groups == 2

    # Deterministic sort: transaction_date asc, bin asc
    assert list(summary["bin"]) == ["004123", "438108"]
    assert list(summary["transaction_date"]) == [dt.date(2024, 9, 10), dt.date(2024, 9, 11)]
    assert list(summary["approved_transactions_count"]) == [1, 3]
    assert list(summary["total_approved_amount_in_cents"]) == [1005, 85406005]
    assert list(summary["total_approved_amount"]) == [Decimal("10.05"), Decimal("854060.05")]


def test_build_approved_summary_deduplicates_by_transaction_id_and_drops_bad_ts() -> None:
    records = [
        _record("tx-dup", "2024-05-01 10:00:00", "APPROVED", "450668", 10000),
        _record("tx-dup", "2024-05-01 10:01:00", "APPROVED", "450668", 25000),
        _record("tx-bad-ts", "not-a-timestamp", "APPROVED", "450668", 5000),
    ]

    summary, metrics = build_approved_summary(records)

    assert metrics.invalid_timestamps_dropped == 1
    assert metrics.duplicate_ids_dropped == 1
    assert metrics.approved_records == 1
    assert len(summary) == 1
    assert summary.loc[0, "total_approved_amount_in_cents"] == 25000
    assert summary.loc[0, "total_approved_amount"] == Decimal("250.00")


def test_empty_or_no_approved_writes_valid_schema_parquet(tmp_path: Path) -> None:
    summary, metrics = build_approved_summary(
        [_record("tx-1", "2024-05-01 10:00:00", "DECLINED", "450668", 10000)]
    )
    assert metrics.approved_records == 0
    assert summary.empty

    out_path = tmp_path / "empty_summary.parquet"
    write_summary_parquet(summary, out_path)

    table = pq.read_table(out_path)
    assert table.num_rows == 0
    assert table.schema.equals(OUTPUT_SCHEMA)


def test_run_etl_uses_created_at_across_midnight_and_is_idempotent(tmp_path: Path) -> None:
    input_file = tmp_path / "transactions.jsonl"
    output_file = tmp_path / "out" / "summary.parquet"

    rows = [
        # Crosses midnight between created_at (2024-06-01) and updated_at (2024-06-02)
        _jsonl_row(
            "tx-midnight",
            "2024-06-01 23:59:10",
            "2024-06-02 00:01:05",
            "APPROVED",
            "512069",
            150000,
        ),
        _jsonl_row(
            "tx-same-day",
            "2024-06-01 11:00:00",
            "2024-06-01 11:00:45",
            "APPROVED",
            "512069",
            50050,
        ),
        _jsonl_row(
            "tx-declined",
            "2024-06-01 12:00:00",
            "2024-06-01 12:00:30",
            "DECLINED",
            "512069",
            999900,
        ),
    ]
    input_file.write_text("\n".join(rows), encoding="utf-8")

    # Run 1
    metrics_1 = run_etl(input_file, output_file)
    table_1 = pq.read_table(output_file)

    # Run 2 (idempotency check)
    metrics_2 = run_etl(input_file, output_file)
    table_2 = pq.read_table(output_file)

    assert metrics_1 == metrics_2
    assert table_1.schema.equals(OUTPUT_SCHEMA)
    assert table_1.equals(table_2)

    # Verify created_at was used (both approved rows grouped into 2024-06-01)
    result_dict = table_1.to_pydict()
    assert result_dict["bin"] == ["512069"]
    assert result_dict["transaction_date"] == [dt.date(2024, 6, 1)]
    assert result_dict["approved_transactions_count"] == [2]
    assert result_dict["total_approved_amount_in_cents"] == [200050]
    assert result_dict["total_approved_amount"] == [Decimal("2000.50")]

    # No leftover atomic temp files
    assert list(output_file.parent.glob("*.tmp")) == []


def test_cli_main_returns_expected_exit_codes(tmp_path: Path) -> None:
    input_file = tmp_path / "tx.jsonl"
    output_file = tmp_path / "summary.parquet"
    log_dir = tmp_path / "logs"
    input_file.write_text(
        _jsonl_row("tx-1", "2024-07-01 10:00:00", "2024-07-01 10:01:00", "APPROVED", "411054", 500),
        encoding="utf-8",
    )

    assert (
        main(
            [
                "--input",
                str(input_file),
                "--output",
                str(output_file),
                "--log-dir",
                str(log_dir),
            ]
        )
        == 0
    )
    assert output_file.is_file()

    assert (
        main(
            [
                "--input",
                str(tmp_path / "missing.jsonl"),
                "--output",
                str(output_file),
                "--log-dir",
                str(log_dir),
            ]
        )
        == 1
    )

    log_files = sorted(log_dir.glob("etl_*.log"))
    assert len(log_files) == 2
    assert "ETL finished successfully" in log_files[0].read_text(encoding="utf-8")
    assert "ETL execution failed." in log_files[1].read_text(encoding="utf-8")
