"""End-to-End Pipeline Orchestrator CLI (`argparse` + safe error handling).

Executes:
1. 18-step vectorized cleaner (`src/pipeline/cleaner.py`)
2. Parquet + SQLite storage (`src/pipeline/storage.py`)
3. CSV vs. Parquet selective read benchmark (`src/analytics/parquet_reader.py`)
4. Automated report generation (`CLEANING_REPORT.md` via `src/pipeline/report_gen.py`)
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.analytics.business_rules import validate_safe_path
from src.analytics.parquet_reader import benchmark_csv_vs_parquet
from src.pipeline.cleaner import DEFAULT_HLTB_PATH, DEFAULT_STEAM_PATH, run_cleaning_pipeline
from src.pipeline.report_gen import DEFAULT_REPORT_PATH, generate_cleaning_report
from src.pipeline.storage import DEFAULT_DB_PATH, DEFAULT_PARQUET_PATH, persist_all


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python src/pipeline/run_pipeline.py",
        description="Steam + HLTB 18-Step Vectorized Data Cleaning & Storage Pipeline",
    )
    parser.add_argument("--steam-csv", default=str(DEFAULT_STEAM_PATH.relative_to(PROJECT_ROOT)), help="Path to raw Steam CSV")
    parser.add_argument("--hltb-csv", default=str(DEFAULT_HLTB_PATH.relative_to(PROJECT_ROOT)), help="Path to raw HLTB CSV")
    parser.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Output Parquet file path")
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH.relative_to(PROJECT_ROOT)), help="Output SQLite DB path")
    parser.add_argument("--report", default=str(DEFAULT_REPORT_PATH.relative_to(PROJECT_ROOT)), help="Output audit report path")
    return parser


def main(argv: list[str] | None = None) -> int:
    try:
        args = build_parser().parse_args(argv)
        steam_p = validate_safe_path(args.steam_csv, must_exist=True)
        hltb_p = validate_safe_path(args.hltb_csv, must_exist=True)
        parquet_p = validate_safe_path(args.parquet, must_exist=False)
        db_p = validate_safe_path(args.db, must_exist=False)
        report_p = validate_safe_path(args.report, must_exist=False)

        print("[1/4] Running 18-step zero-loop vectorized cleaning pipeline...")
        result = run_cleaning_pipeline(steam_path=steam_p, hltb_path=hltb_p)

        print("[2/4] Persisting Parquet & SQLite warehouse...")
        storage_info = persist_all(result, parquet_path=parquet_p, db_path=db_p)

        print("[3/4] Running CSV vs. Selective Parquet benchmark...")
        bench_df = benchmark_csv_vs_parquet(raw_csv_path=steam_p, parquet_path=parquet_p)

        print("[4/4] Generating CLEANING_REPORT.md...")
        report_path = generate_cleaning_report(
            result=result,
            storage_info=storage_info,
            benchmark_df=bench_df,
            report_path=report_p,
        )

        print("\n=== PIPELINE COMPLETE ===")
        print(f"Clean rows         : {result.raw_stats['clean_rows']:,} (cols: {result.raw_stats['clean_cols']})")
        print(
            f"Quarantine rows    : {result.raw_stats['total_quarantine_rows']:,} "
            f"(Steam: {result.raw_stats['steam_quarantine_rows']:,}, HLTB: {result.raw_stats['hltb_quarantine_rows']:,})"
        )
        print(f"Assertions passed  : {all(result.assertions.values())} -> {result.assertions}")
        print(f"Parquet file       : {storage_info['parquet_path']} ({storage_info['parquet_file_bytes'] / (1024**2):.2f} MiB)")
        print(f"SQLite DB          : {storage_info['db_path']} ({storage_info['db_file_bytes'] / (1024**2):.2f} MiB)")
        print(f"SQLite tables      : {storage_info['table_counts']}")
        print(f"Report             : {report_path}")
        print("\nBenchmark (CSV vs Parquet):")
        print(bench_df.to_string(index=False))
        return 0
    except KeyboardInterrupt:
        print("\n[CANCELLED] Pipeline execution interrupted by user (Ctrl+C).", file=sys.stderr)
        return 130
    except PermissionError as exc:
        print(f"[SECURITY ERROR] {exc}", file=sys.stderr)
        return 2
    except FileNotFoundError as exc:
        print(
            f"[FILE ERROR] {exc}\n"
            "Hint: Ensure raw datasets (`data/raw/games.csv` and `data/raw/hltb_dataset.csv`) "
            "are downloaded into `data/raw/` (see README.md for download instructions).",
            file=sys.stderr,
        )
        return 2
    except ValueError as exc:
        print(f"[INPUT ERROR] {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"[ERROR] Pipeline execution failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
