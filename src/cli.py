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
        description="Indie Oyun Fiyatlandırma ve Tür Doygunluğu Karar Destek Sistemi CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True, help="Çalıştırılacak komut")

    # 1. pipeline
    p_pipe = sub.add_parser("pipeline", help="18 adımlık temizlik, Parquet/SQLite yazımı ve raporu çalıştır")
    p_pipe.add_argument("--steam-csv", default=str(DEFAULT_STEAM_PATH.relative_to(PROJECT_ROOT)), help="Steam ham CSV yolu")
    p_pipe.add_argument("--hltb-csv", default=str(DEFAULT_HLTB_PATH.relative_to(PROJECT_ROOT)), help="HLTB ham CSV yolu")
    p_pipe.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Çıktı Parquet yolu")
    p_pipe.add_argument("--db", default=str(DEFAULT_DB_PATH.relative_to(PROJECT_ROOT)), help="Çıktı SQLite DB yolu")
    p_pipe.add_argument("--report", default=str(DEFAULT_REPORT_PATH.relative_to(PROJECT_ROOT)), help="Çıktı rapor yolu")

    # 2. price-check
    p_price = sub.add_parser("price-check", help="Hedef tür ve oynanış süresine göre Indie fiyat önerisi üret")
    p_price.add_argument("--genre", required=True, help="Hedef Indie alt türü (örn. Action, RPG, Strategy)")
    p_price.add_argument("--hours", required=True, help="Planlanan ana hikaye süresi (saat, pozitif sayı)")
    p_price.add_argument("--min-polled", default="3", help="Minimum HLTB oy sayısı (varsayılan: 3)")
    p_price.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Parquet dosya yolu")

    # 3. saturation
    p_sat = sub.add_parser("saturation", help="Tür doygunluğu, paydalı başarı oranı ve karar tavsiyesi hesapla")
    p_sat.add_argument("--genre", required=True, help="İncelenecek Indie alt türü (örn. Strategy, RPG)")
    p_sat.add_argument("--threshold", default="5000", help="Doygunluk alarm eşiği (varsayılan: 5000)")
    p_sat.add_argument("--since", default=None, help="Başlangıç çıkış tarihi filtresi (YYYY-AA-GG, opsiyonel)")
    p_sat.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Parquet dosya yolu")

    # 4. benchmark
    p_bench = sub.add_parser("benchmark", help="Ham CSV vs. Tam Parquet vs. Seçici Parquet kıyaslaması")
    p_bench.add_argument("--steam-csv", default=str(DEFAULT_STEAM_PATH.relative_to(PROJECT_ROOT)), help="Steam ham CSV yolu")
    p_bench.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Parquet dosya yolu")

    # 5. alert
    p_alert = sub.add_parser("alert", help="Seçili tür için rakip/doygunluk kontrolü yap ve ntfy.sh bildirimi gönder")
    p_alert.add_argument("--topic", required=True, help="ntfy.sh topic adı")
    p_alert.add_argument("--genre", required=True, help="Hedef Indie alt türü")
    p_alert.add_argument("--threshold", default="5000", help="Doygunluk eşiği (varsayılan: 5000)")
    p_alert.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Parquet dosya yolu")
    p_alert.add_argument("--db", default=str(DEFAULT_DB_PATH.relative_to(PROJECT_ROOT)), help="SQLite DB yolu")

    return parser


def _cmd_pipeline(args: argparse.Namespace) -> int:
    steam_p = validate_safe_path(args.steam_csv, must_exist=True)
    hltb_p = validate_safe_path(args.hltb_csv, must_exist=True)
    parquet_p = validate_safe_path(args.parquet, must_exist=False)
    db_p = validate_safe_path(args.db, must_exist=False)
    report_p = validate_safe_path(args.report, must_exist=False)

    print("[1/4] 18 adımlık vektörel temizleme hattı çalıştırılıyor...")
    res = run_cleaning_pipeline(steam_path=steam_p, hltb_path=hltb_p)
    print("[2/4] Parquet ve SQLite katmanları yazılıyor...")
    storage_info = persist_all(res, parquet_path=parquet_p, db_path=db_p)
    print("[3/4] CSV vs. Seçici Parquet kıyaslaması ölçülüyor...")
    bench_df = benchmark_csv_vs_parquet(raw_csv_path=steam_p, parquet_path=parquet_p)
    print("[4/4] CLEANING_REPORT.md üretiliyor...")
    generate_cleaning_report(res, storage_info, benchmark_df=bench_df, report_path=report_p)

    print(
        f"Tamamlandı! Temiz: {res.raw_stats['clean_rows']:,} | Karantina: {res.raw_stats['total_quarantine_rows']:,} | "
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
    print(f"=== Indie Fiyatlandırma Önerisi ({res['genre']} | {res['target_hours']} saat) ===")
    print(f"Emsal Kümesi        : {res['peer_count']:,} oyun ({res['cohort_hour_range']}, polled >= {res['min_polled']})")
    print(f"Emsal Medyan / Ort. : ${res['peer_median_price']:.2f} medyan | ${res['peer_mean_price']:.2f} ortalama (IQR: ${res['peer_iqr_low']:.2f}–${res['peer_iqr_high']:.2f})")
    print(f"Emsal Medyan $/Saat : ${res['peer_median_usd_per_hour']:.2f}/saat")
    print(f"Önerilen Liste Fiyat: ${res['recommended_price_usd']:.2f} (Beklenen: ${res['expected_usd_per_hour']:.2f}/saat)")
    print(f"Değer Değerlendirmesi: {res['value_verdict']}")
    return 0


def _cmd_saturation(args: argparse.Namespace) -> int:
    threshold = validate_positive_int(args.threshold, "--threshold")
    res = evaluate_genre_saturation_decision(
        genre=args.genre,
        saturation_threshold=threshold,
        since_date=args.since,
        parquet_path=args.parquet,
    )
    print(f"=== Tür Doygunluğu Analizi ({res['genre']} | Dönem: {res['since_date']}) ===")
    print(f"Toplam Indie Oyun   : {res['total_games']:,} (Eşik: {res['saturation_threshold']:,} | Aşıldı mı: {'EVET' if res['threshold_exceeded'] else 'HAYIR'})")
    print(f"Paydalı Başarı Oranı: {res['rate_label']} (>=1000 inceleme & >=%80 olumlu)")
    print(f"Yüksek Memnuniyetli : {res['high_satisfaction_competitors']:,} rakip (>=500 inceleme & >=%85 olumlu)")
    print(f"Ücretli Fiyat       : ${res['paid_median_price']:.2f} medyan | ${res['paid_mean_price']:.2f} ortalama")
    print(f"Doygunluk Seviyesi  : {res['saturation_tier']}")
    print(f"Karar Tavsiyesi     : {res['decision_advice']}")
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
    status_label = "BAŞARILI" if res["success"] else "GÖNDERİLEMEDİ (Loglandı)"
    print(f"[ntfy.sh Alarm] Durum: {status_label} | HTTP: {res['status_code']} | Kayıt ID: {res['alert_id']}")
    print(res["message"])
    if not res["success"]:
        print(f"Detay: {res['response_text']}")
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
        print("\n[İPTAL] İşlem kullanıcı tarafından durduruldu (Ctrl+C).", file=sys.stderr)
        return 130
    except PermissionError as exc:
        print(f"[GÜVENLİK HATASI] {exc}", file=sys.stderr)
        return 2
    except FileNotFoundError as exc:
        print(f"[DOSYA HATASI] {exc}", file=sys.stderr)
        return 2
    except ValueError as exc:
        print(f"[GİRDİ HATASI] {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"[HATA] İşlem tamamlanamadı: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
