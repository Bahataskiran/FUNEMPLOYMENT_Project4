"""Safe `argparse` Command-Line Interface for the Indie Games Decision Support System.

Provides parameterized subcommands with strict input validation, path traversal
protection, and zero raw Python tracebacks on bad input or `Ctrl+C`:
- `pipeline`    : Run the 18-step cleaning pipeline, storage export, and report
- `price-check` : Recommend a Steam Indie price for a target genre & playtime
- `saturation`  : Evaluate genre saturation tier, hit rate, and decision advice
- `benchmark`   : Benchmark Raw CSV vs. Full Parquet vs. Selective Parquet
- `alert`       : Evaluate competitors/saturation and send a live `ntfy.sh` alert
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.analytics.business_rules import (
    evaluate_genre_saturation_decision,
    recommend_indie_pricing,
    validate_positive_int,
    validate_positive_number,
    validate_safe_path,
)
from src.analytics.parquet_reader import benchmark_csv_vs_parquet
from src.notifications.notifier import evaluate_and_send_alert
from src.pipeline.cleaner import DEFAULT_HLTB_PATH, DEFAULT_STEAM_PATH, run_cleaning_pipeline
from src.pipeline.report_gen import DEFAULT_REPORT_PATH, generate_cleaning_report
from src.pipeline.storage import DEFAULT_DB_PATH, DEFAULT_PARQUET_PATH, persist_all


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python src/cli.py",
        description="Indie Game Pricing & Genre Saturation Decision Support System CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True, help="Command to execute")

    # 1. pipeline
    p_pipe = sub.add_parser("pipeline", help="Run 18-step cleaning, Parquet/SQLite export, and report generation")
    p_pipe.add_argument("--steam-csv", default=str(DEFAULT_STEAM_PATH.relative_to(PROJECT_ROOT)), help="Path to raw Steam CSV")
    p_pipe.add_argument("--hltb-csv", default=str(DEFAULT_HLTB_PATH.relative_to(PROJECT_ROOT)), help="Path to raw HLTB CSV")
    p_pipe.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Output Parquet file path")
    p_pipe.add_argument("--db", default=str(DEFAULT_DB_PATH.relative_to(PROJECT_ROOT)), help="Output SQLite DB path")
    p_pipe.add_argument("--report", default=str(DEFAULT_REPORT_PATH.relative_to(PROJECT_ROOT)), help="Output audit report path")

    # 2. price-check
    p_price = sub.add_parser("price-check", help="Recommend an Indie Steam list price for a target genre & playtime")
    p_price.add_argument("--genre", required=True, help="Target Indie sub-genre (e.g., Action, RPG, Strategy)")
    p_price.add_argument("--hours", required=True, help="Planned main story duration in hours (positive number)")
    p_price.add_argument("--min-polled", default="3", help="Minimum HLTB polled count (default: 3)")
    p_price.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Path to Parquet file")

    # 3. saturation
    p_sat = sub.add_parser("saturation", help="Compute genre saturation tier, hit rate, and decision advice")
    p_sat.add_argument("--genre", required=True, help="Indie sub-genre to evaluate (e.g., Strategy, RPG)")
    p_sat.add_argument("--threshold", default="5000", help="Saturation alert threshold (default: 5000)")
    p_sat.add_argument("--since", default=None, help="Optional release start date filter (YYYY-MM-DD)")
    p_sat.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Path to Parquet file")

    # 4. benchmark
    p_bench = sub.add_parser("benchmark", help="Benchmark Raw CSV vs. Full Parquet vs. Selective Parquet")
    p_bench.add_argument("--steam-csv", default=str(DEFAULT_STEAM_PATH.relative_to(PROJECT_ROOT)), help="Path to raw Steam CSV")
    p_bench.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Path to Parquet file")

    # 5. alert
    p_alert = sub.add_parser("alert", help="Evaluate competitors/saturation and send an ntfy.sh push alert")
    p_alert.add_argument("--topic", required=True, help="ntfy.sh topic name")
    p_alert.add_argument("--genre", required=True, help="Target Indie sub-genre")
    p_alert.add_argument("--threshold", default="5000", help="Saturation threshold (default: 5000)")
    p_alert.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Path to Parquet file")
    p_alert.add_argument("--db", default=str(DEFAULT_DB_PATH.relative_to(PROJECT_ROOT)), help="Path to SQLite DB")

    return parser


def _cmd_pipeline(args: argparse.Namespace) -> int:
    steam_p = validate_safe_path(args.steam_csv, must_exist=True)
    hltb_p = validate_safe_path(args.hltb_csv, must_exist=True)
    parquet_p = validate_safe_path(args.parquet, must_exist=False)
    db_p = validate_safe_path(args.db, must_exist=False)
    report_p = validate_safe_path(args.report, must_exist=False)

    print("[1/4] Running 18-step vectorized cleaning pipeline...")
    res = run_cleaning_pipeline(steam_path=steam_p, hltb_path=hltb_p)
    print("[2/4] Writing Parquet and SQLite storage layers...")
    storage_info = persist_all(res, parquet_path=parquet_p, db_path=db_p)
    print("[3/4] Measuring Raw CSV vs. Selective Parquet benchmark...")
    bench_df = benchmark_csv_vs_parquet(raw_csv_path=steam_p, parquet_path=parquet_p)
    print("[4/4] Generating CLEANING_REPORT.md...")
    generate_cleaning_report(res, storage_info, benchmark_df=bench_df, report_path=report_p)

    print(
        f"Complete! Clean: {res.raw_stats['clean_rows']:,} | Quarantined: {res.raw_stats['total_quarantine_rows']:,} | "
        f"Assertions: {'PASS' if all(res.assertions.values()) else 'FAIL'}"
    )
    return 0


def _cmd_price_check(args: argparse.Namespace) -> int:
    hours = validate_positive_number(args.hours, "--hours", allow_zero=False)
    min_polled = validate_positive_int(args.min_polled, "--min-polled")
    res = recommend_indie_pricing(
        genre=args.genre,
        target_hours=hours,
        min_polled=min_polled,
        parquet_path=args.parquet,
    )
    print(f"=== Indie Pricing Recommendation ({res['genre']} | {res['target_hours']} hours) ===")
    print(f"Peer Cohort         : {res['peer_count']:,} games ({res['cohort_hour_range']}, polled >= {res['min_polled']})")
    print(f"Peer Median / Mean  : ${res['peer_median_price']:.2f} median | ${res['peer_mean_price']:.2f} mean (IQR: ${res['peer_iqr_low']:.2f}–${res['peer_iqr_high']:.2f})")
    print(f"Peer Median $/Hour  : ${res['peer_median_usd_per_hour']:.2f}/hour")
    print(f"Recommended List Px : ${res['recommended_price_usd']:.2f} (Expected: ${res['expected_usd_per_hour']:.2f}/hour)")
    print(f"Value Verdict       : {res['value_verdict']}")
    return 0


def _cmd_saturation(args: argparse.Namespace) -> int:
    threshold = validate_positive_int(args.threshold, "--threshold")
    res = evaluate_genre_saturation_decision(
        genre=args.genre,
        saturation_threshold=threshold,
        since_date=args.since,
        parquet_path=args.parquet,
    )
    print(f"=== Genre Saturation Analysis ({res['genre']} | Window: {res['since_date']}) ===")
    print(f"Total Indie Games   : {res['total_games']:,} (Threshold: {res['saturation_threshold']:,} | Exceeded: {'YES' if res['threshold_exceeded'] else 'NO'})")
    print(f"Hit Success Rate    : {res['rate_label']} (>=1000 reviews & >=80% positive)")
    print(f"Top Competitors     : {res['high_satisfaction_competitors']:,} (>=500 reviews & >=85% positive)")
    print(f"Paid List Price     : ${res['paid_median_price']:.2f} median | ${res['paid_mean_price']:.2f} mean")
    print(f"Saturation Tier     : {res['saturation_tier']}")
    print(f"Decision Advice     : {res['decision_advice']}")
    return 0


def _cmd_benchmark(args: argparse.Namespace) -> int:
    steam_p = validate_safe_path(args.steam_csv, must_exist=True)
    parquet_p = validate_safe_path(args.parquet, must_exist=True)
    df = benchmark_csv_vs_parquet(raw_csv_path=steam_p, parquet_path=parquet_p)
    print(df.to_string(index=False))
    return 0


def _cmd_alert(args: argparse.Namespace) -> int:
    threshold = validate_positive_int(args.threshold, "--threshold")
    parquet_p = validate_safe_path(args.parquet, must_exist=True)
    db_p = validate_safe_path(args.db, must_exist=False)
    res = evaluate_and_send_alert(
        topic=args.topic,
        genre=args.genre,
        saturation_threshold=threshold,
        parquet_path=parquet_p,
        db_path=db_p,
    )
    status_label = "SENT" if res["success"] else "FAILED (Logged to SQLite)"
    print(f"[ntfy.sh Alert] Status: {status_label} | HTTP: {res['status_code']} | Log ID: {res['alert_id']}")
    print(res["message"])
    if not res["success"]:
        print(f"Details: {res['response_text']}")
    return 0


def main(argv: list[str] | None = None) -> int:
    try:
        parser = build_parser()
        args = parser.parse_args(argv)
        handlers = {
            "pipeline": _cmd_pipeline,
            "price-check": _cmd_price_check,
            "saturation": _cmd_saturation,
            "benchmark": _cmd_benchmark,
            "alert": _cmd_alert,
        }
        return handlers[args.command](args)
    except KeyboardInterrupt:
        print("\n[CANCELLED] Operation interrupted by user (Ctrl+C).", file=sys.stderr)
        return 130
    except PermissionError as exc:
        print(f"[SECURITY ERROR] {exc}", file=sys.stderr)
        return 2
    except FileNotFoundError as exc:
        print(
            f"[FILE ERROR] {exc}\n"
            "Hint: On a fresh clone, place raw CSVs (`games.csv`, `hltb_dataset.csv`) into `data/raw/` "
            "and run `python src/pipeline/run_pipeline.py` to generate processed artifacts (see README.md).",
            file=sys.stderr,
        )
        return 2
    except ValueError as exc:
        print(f"[INPUT ERROR] {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"[ERROR] Command failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
