"""CLI entry point for the approved card transactions aggregation pipeline."""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from src.config import DEFAULT_INPUT_PATH, DEFAULT_LOG_DIR, DEFAULT_OUTPUT_PATH
from src.etl import run_etl


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Aggregate approved card transactions by BIN and day into a Parquet file."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_INPUT_PATH,
        help=f"Path to input JSONL file (default: {DEFAULT_INPUT_PATH}).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT_PATH,
        help=f"Path to output Parquet file (default: {DEFAULT_OUTPUT_PATH}).",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging verbosity (default: INFO).",
    )
    parser.add_argument(
        "--log-dir",
        type=Path,
        default=DEFAULT_LOG_DIR,
        help=f"Directory where per-run log files are saved (default: {DEFAULT_LOG_DIR}).",
    )
    return parser.parse_args(argv)


def configure_logging(level: str, log_dir: Path) -> tuple[Path, logging.FileHandler]:
    """Configure console and per-run file logging for pipeline observability."""
    log_dir.mkdir(parents=True, exist_ok=True)
    run_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    log_file = log_dir / f"etl_{run_timestamp}.log"

    log_level = getattr(logging, level.upper(), logging.INFO)
    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)

    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)
    root_logger.handlers.clear()
    root_logger.addHandler(console_handler)
    root_logger.addHandler(file_handler)

    return log_file, file_handler


def main(argv: Sequence[str] | None = None) -> int:
    """Run the ETL pipeline from the command line."""
    args = parse_args(argv)
    log_file, file_handler = configure_logging(args.log_level, args.log_dir)
    logger = logging.getLogger(__name__)
    logger.info("Run log file: %s", log_file)

    try:
        run_etl(input_path=args.input, output_path=args.output)
    except Exception:
        logger.exception("ETL execution failed.")
        return 1
    finally:
        root_logger = logging.getLogger()
        root_logger.removeHandler(file_handler)
        file_handler.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
