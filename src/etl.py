"""Core transformation, aggregation, and atomic Parquet writer for the ETL."""

from __future__ import annotations

import logging
import os
import tempfile
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.config import (
    AMOUNT_QUANTIZE,
    APPROVED_STATUS,
    CENTS_DIVISOR,
    OUTPUT_COLUMNS,
    OUTPUT_SCHEMA,
    PARQUET_COMPRESSION,
)
from src.reader import read_transactions_jsonl

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TransformMetrics:
    """Row-level counters for the transformation and aggregation step."""

    input_records: int = 0
    duplicate_ids_dropped: int = 0
    invalid_timestamps_dropped: int = 0
    non_approved_filtered: int = 0
    approved_records: int = 0
    output_groups: int = 0


def _empty_summary_frame() -> pd.DataFrame:
    """Return an empty DataFrame with the expected summary columns."""
    return pd.DataFrame({col: pd.Series(dtype="object") for col in OUTPUT_COLUMNS})


def _cents_to_decimal(cents: int) -> Decimal:
    """Convert integer cents to an exact 2-decimal-place currency value."""
    return (Decimal(int(cents)) / CENTS_DIVISOR).quantize(AMOUNT_QUANTIZE)


def build_approved_summary(
    records: list[dict[str, Any]],
) -> tuple[pd.DataFrame, TransformMetrics]:
    """Deduplicate, filter approved transactions, and aggregate by (BIN, day)."""
    if not records:
        return _empty_summary_frame(), TransformMetrics()

    df = pd.DataFrame.from_records(records)
    input_records = len(df)

    # Parse timestamps defensively and drop invalid ones with visibility.
    parsed_timestamps = pd.to_datetime(df["created_at"], format="mixed", errors="coerce")
    invalid_ts_mask = parsed_timestamps.isna()
    invalid_timestamps_dropped = int(invalid_ts_mask.sum())
    if invalid_timestamps_dropped > 0:
        logger.warning(
            "Dropped %d record(s) with unparseable 'created_at' timestamps.",
            invalid_timestamps_dropped,
        )
        df = df.loc[~invalid_ts_mask].copy()
        parsed_timestamps = parsed_timestamps.loc[~invalid_ts_mask]

    df["created_at_ts"] = parsed_timestamps

    # Deduplication: keep the latest record per transaction_id (stable sort on ties).
    before_dedup = len(df)
    df = df.sort_values(by=["transaction_id", "created_at_ts"], kind="mergesort")
    df = df.drop_duplicates(subset=["transaction_id"], keep="last")
    duplicate_ids_dropped = before_dedup - len(df)
    if duplicate_ids_dropped > 0:
        logger.warning("Dropped %d duplicate transaction_id record(s).", duplicate_ids_dropped)

    # Filter strictly to approved transactions.
    approved_df = df.loc[df["status"] == APPROVED_STATUS].copy()
    approved_records = len(approved_df)
    non_approved_filtered = len(df) - approved_records

    if approved_df.empty:
        metrics = TransformMetrics(
            input_records=input_records,
            duplicate_ids_dropped=duplicate_ids_dropped,
            invalid_timestamps_dropped=invalid_timestamps_dropped,
            non_approved_filtered=non_approved_filtered,
        )
        return _empty_summary_frame(), metrics

    approved_df["transaction_date"] = approved_df["created_at_ts"].dt.date

    summary = (
        approved_df.groupby(["bin", "transaction_date"], as_index=False, sort=False)
        .agg(
            approved_transactions_count=("transaction_id", "count"),
            total_approved_amount_in_cents=("amount_in_cents", "sum"),
        )
        .sort_values(by=["transaction_date", "bin"], kind="mergesort")
        .reset_index(drop=True)
    )
    summary["total_approved_amount"] = [
        _cents_to_decimal(cents) for cents in summary["total_approved_amount_in_cents"]
    ]
    summary = summary[OUTPUT_COLUMNS]

    metrics = TransformMetrics(
        input_records=input_records,
        duplicate_ids_dropped=duplicate_ids_dropped,
        invalid_timestamps_dropped=invalid_timestamps_dropped,
        non_approved_filtered=non_approved_filtered,
        approved_records=approved_records,
        output_groups=len(summary),
    )
    logger.info(
        "Transform complete | input=%d dedup_dropped=%d invalid_ts=%d "
        "non_approved=%d approved=%d output_groups=%d",
        metrics.input_records,
        metrics.duplicate_ids_dropped,
        metrics.invalid_timestamps_dropped,
        metrics.non_approved_filtered,
        metrics.approved_records,
        metrics.output_groups,
    )
    return summary, metrics


def write_summary_parquet(
    summary_df: pd.DataFrame,
    output_path: Path,
    compression: str = PARQUET_COMPRESSION,
) -> Path:
    """Write the summary to Parquet atomically using an explicit PyArrow schema."""
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)

    table = pa.Table.from_pandas(summary_df, schema=OUTPUT_SCHEMA, preserve_index=False)

    # Write to a unique temporary file first, then swap atomically with os.replace.
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=target.parent,
            prefix=f".{target.stem}_",
            suffix=".parquet.tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)

        pq.write_table(table, tmp_path, compression=compression)
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise

    logger.info(
        "Wrote Parquet output atomically | path=%s rows=%d compression=%s",
        target,
        table.num_rows,
        compression,
    )
    return target


def run_etl(input_path: Path, output_path: Path) -> TransformMetrics:
    """Execute the full Extract -> Transform -> Load pipeline."""
    start_time = time.perf_counter()
    logger.info("Starting card transactions ETL | input=%s output=%s", input_path, output_path)

    records, _ = read_transactions_jsonl(input_path)
    summary_df, transform_metrics = build_approved_summary(records)
    final_output = write_summary_parquet(summary_df, output_path)

    elapsed = time.perf_counter() - start_time
    logger.info("ETL finished successfully in %.3fs | output=%s", elapsed, final_output)
    return transform_metrics
