"""Central configuration, constants, and schemas for the pipeline."""

from decimal import Decimal
from pathlib import Path

import pyarrow as pa

PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent

DEFAULT_INPUT_PATH: Path = PROJECT_ROOT / "data" / "transactions_50k.jsonl"
DEFAULT_OUTPUT_PATH: Path = PROJECT_ROOT / "output" / "approved_transactions_summary.parquet"
DEFAULT_LOG_DIR: Path = PROJECT_ROOT / "logs"

APPROVED_STATUS: str = "APPROVED"
EXPECTED_PAYMENT_TYPE: str = "CARD"
CENTS_DIVISOR: Decimal = Decimal("100")
AMOUNT_QUANTIZE: Decimal = Decimal("0.01")
PARQUET_COMPRESSION: str = "snappy"

OUTPUT_COLUMNS: list[str] = [
    "bin",
    "transaction_date",
    "approved_transactions_count",
    "total_approved_amount_in_cents",
    "total_approved_amount",
]

OUTPUT_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("bin", pa.string(), nullable=False),
        pa.field("transaction_date", pa.date32(), nullable=False),
        pa.field("approved_transactions_count", pa.int64(), nullable=False),
        pa.field("total_approved_amount_in_cents", pa.int64(), nullable=False),
        pa.field("total_approved_amount", pa.decimal128(18, 2), nullable=False),
    ]
)
