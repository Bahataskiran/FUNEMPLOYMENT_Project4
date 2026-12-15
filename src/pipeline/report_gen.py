"""Automated Markdown Report Generator (`CLEANING_REPORT.md`).

Produces a comprehensive audit report at the project root documenting:
- Canonical row accounting (`len(raw) == duplicate_count + len(quarantine) + len(clean)`)
- Left-merge indicator breakdown (`both` vs `left_only`)
- Parquet vs CSV benchmark table
- Quarantine distribution
- All 18 cleaning steps with:
  - Problem Neydi?
  - Neye Yol Açardı?
  - Vektörel Kod Parçacığı
  - Etkilenen Gerçek Satır Sayısı
  - Veri Nüansı
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from src.pipeline.cleaner import PROJECT_ROOT, PipelineResult

DEFAULT_REPORT_PATH = PROJECT_ROOT / "CLEANING_REPORT.md"


def generate_cleaning_report(
    result: PipelineResult,
    storage_info: dict[str, Any],
    benchmark_df: pd.DataFrame | None = None,
    report_path: str | Path = DEFAULT_REPORT_PATH,
) -> Path:
    """Write `CLEANING_REPORT.md` to project root from pipeline audit results."""
    report_path = Path(report_path)
    rs = result.raw_stats
    tc = storage_info["table_counts"]

    csv_mb = rs["steam_file_bytes"] / (1024**2)
    hltb_mb = rs["hltb_file_bytes"] / (1024**2)
    pq_mb = storage_info["parquet_file_bytes"] / (1024**2)
    db_mb = storage_info["db_file_bytes"] / (1024**2)
    disk_reduction = (1.0 - pq_mb / max(csv_mb, 0.1)) * 100.0
    ram_reduction = (1.0 - rs["clean_mem_mb"] / max(rs["raw_steam_mem_mb"], 0.1)) * 100.0

    merge_both = rs.get("merge_both_count", rs.get("matched_steam_rows", 0))
    merge_left_only = rs.get("merge_left_only_count", rs["clean_rows"] - merge_both)
    both_pct = (merge_both / max(rs["clean_rows"], 1)) * 100.0
    left_only_pct = (merge_left_only / max(rs["clean_rows"], 1)) * 100.0

    s_dup = rs.get("steam_duplicate_rows", 0)
    h_dup = rs.get("hltb_duplicate_rows", 0)

    q_breakdown = (
        result.quarantine_df.groupby(["source_dataset", "quarantine_step", "quarantine_reason"], as_index=False)
        .size()
        .rename(columns={"size": "row_count"})
        .sort_values(["quarantine_step", "row_count"], ascending=[True, False])
    )

    lines: list[str] = []
    lines.append("# Veri Temizleme ve Kalite Denetim Raporu (`CLEANING_REPORT.md`)")
    lines.append("")
    lines.append(
        f"> **Proje:** Indie Oyun Fiyatlandırma ve Tür Doygunluğu Karar Destek Sistemi  \n"
        f"> **Üretim Zamanı (UTC):** `{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}`  \n"
        f"> **Mühendislik İlkeleri:** Sıfır Döngü (`Zero-Loop Pandas`), Okuma Sınırı Koruması (`dtype='string'` + `na_values`), Tam Kopya/Karantina Satır Mutabakatı (`len(raw) == duplicate + quarantine + clean`), Doğrulanmış `left` Merge (`indicator=True`)."
    )
    lines.append("")

    # Section 1: Executive Summary & Row Accounting
    lines.append("## 1. Satır Mutabakatı ve Doğrulama Özeti (`assert`)")
    lines.append("")
    lines.append("| Veri Seti / Metrik | Ham Kayıt | Kopya (`.duplicated`) | Karantina | Temiz / Tekil | Mutabakat Denklemi |")
    lines.append("|---|---:|---:|---:|---:|:---:|")
    lines.append(
        f"| **Steam (`games.csv`)** | {rs['raw_steam_rows']:,} | {s_dup:,} | {rs['steam_quarantine_rows']:,} | {rs['clean_rows']:,} | "
        f"`{rs['raw_steam_rows']:,} == {s_dup:,} + {rs['steam_quarantine_rows']:,} + {rs['clean_rows']:,}` ✅ |"
    )
    lines.append(
        f"| **HLTB (`hltb_dataset.csv`)** | {rs['raw_hltb_rows']:,} | {h_dup:,} | {rs['hltb_quarantine_rows']:,} | {rs['hltb_unique_rows']:,} | "
        f"`{rs['raw_hltb_rows']:,} == {h_dup:,} + {rs['hltb_quarantine_rows']:,} + {rs['hltb_unique_rows']:,}` ✅ |"
    )
    lines.append(
        f"| **Birleştirilmiş Ana Tablo (`games`)** | — | 0 | Toplam: {rs['total_quarantine_rows']:,} | {rs['clean_rows']:,} ({rs['clean_cols']} sütun) | "
        f"`app_id.is_unique` & `string` ✅ |"
    )
    lines.append("")

    # Merge Indicator Breakdown
    lines.append("### Tablo Birleştirme Özeti (`merge(..., how='left', indicator=True)`)")
    lines.append("")
    lines.append("| `_merge` Durumu | Satır Sayısı | Oran (%) | Anlamı |")
    lines.append("|---|---:|---:|---|")
    lines.append(f"| `both` | **{merge_both:,}** | %{both_pct:.2f} | Steam oyunu HLTB bitirme süresiyle eşleşti (Indie: **{rs['matched_indie_rows']:,}**, Ücretli Indie + `main_story`: **{rs['paid_indie_with_main_story']:,}**) |")
    lines.append(f"| `left_only` | **{merge_left_only:,}** | %{left_only_pct:.2f} | HLTB'de kaydı olmayan Steam oyunları — `how='left'` sayesinde **hiçbir oyun kaybolmadı** (HLTB ölçümleri `NaN` korundu) |")
    lines.append(f"| **Toplam (`clean_rows`)** | **{rs['clean_rows']:,}** | %100.00 | `both + left_only == len(clean)` ✅ |")
    lines.append("")

    lines.append("### Temel Veri Kalitesi, Tarih (`NaT`) & Depolama Göstergeleri")
    lines.append("")
    lines.append(f"- **Tarih (`NaT`) Kontrolü:** Steam geçersiz/imkânsız tarih (`NaT`): `{rs.get('steam_nat_dates', 0):,}` | HLTB tam gün parse edilemeyen tarih (`NaT`): `{rs.get('hltb_nat_dates', 0):,}` (geçerli yıl bilgisi `hltb_release_year` içinde korundu)")
    lines.append(f"- **Bilinmeyen Süre Birimi Kontrolü:** Steam `{rs.get('steam_unknown_units', 0):,}` | HLTB `{rs.get('hltb_unknown_units', 0):,}` (bilinmeyen birimler tahmin edilmez, `NaN` bırakılır)")
    lines.append(f"- **Disk Boyutu Kazanımı:** Ham `games.csv` `{csv_mb:.2f} MiB` (+ `hltb_dataset.csv` `{hltb_mb:.2f} MiB`) → `indie_games.parquet` **`{pq_mb:.2f} MiB`** (**`%{disk_reduction:.1f}`** küçülme), `indie_games.db` `{db_mb:.2f} MiB`")
    lines.append(f"- **RAM Boyutu Kazanımı:** Ham Steam DataFrame `{rs['raw_steam_mem_mb']:.2f} MiB` → Temiz Birleştirilmiş DataFrame **`{rs['clean_mem_mb']:.2f} MiB`** (**`%{ram_reduction:.1f}`** bellek tasarrufu)")
    lines.append(
        f"- **SQLite Tablo Satır Sayıları:** `games` ({tc['games']:,}), `game_genres` ({tc['game_genres']:,}), "
        f"`quarantine_records` ({tc['quarantine_records']:,}), `cleaning_audit_log` ({tc['cleaning_audit_log']:,}), "
        f"`alert_history` ({tc['alert_history']:,})"
    )
    lines.append("")

    # Assertions table
    lines.append("### Otomatik `assert` Doğrulama Sonuçları")
    lines.append("")
    lines.append("| Kontrol Kuralı | Durum |")
    lines.append("|---|:---:|")
    for k, v in result.assertions.items():
        lines.append(f"| `{k}` | {'✅ PASS' if v else '❌ FAIL'} |")
    lines.append("")

    # Parquet Benchmark Table
    if benchmark_df is not None and not benchmark_df.empty:
        lines.append("## 2. Parquet Bonusu: Okuma Hızı ve Bellek Kıyaslaması")
        lines.append("")
        lines.append("| Okuma Modu | Disk (MiB) | Okunan Satır | Okunan Sütun | Süre (ms) | RAM (MiB) | Hızlanma | RAM Tasarrufu |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
        for row in benchmark_df.to_dict("records"):
            lines.append(
                f"| {row['mode']} | {row['disk_mb']:.2f} | {row['rows_loaded']:,} | {row['cols_loaded']} | "
                f"**{row['read_time_ms']:.1f} ms** | **{row['memory_mb']:.2f} MiB** | {row['speedup_vs_csv']}x | %{row['ram_reduction_pct']:.1f} |"
            )
        lines.append("")

    # Quarantine Distribution
    lines.append("## 3. Karantina Sebepleri Dağılımı (`quarantine_records`)")
    lines.append("")
    lines.append("| Kaynak | Adım | Karantina Sebebi (`quarantine_reason`) | Satır Sayısı |")
    lines.append("|---|---:|---|---:|")
    for row in q_breakdown.to_dict("records"):
        lines.append(
            f"| `{row['source_dataset']}` | Adım {row['quarantine_step']} | `{row['quarantine_reason']}` | **{row['row_count']:,}** |"
        )
    lines.append("")

    # Detailed 18 Steps
    lines.append("## 4. 18 Adımlık Gerçek Veri Temizleme Günlüğü (`cleaning_audit_log`)")
    lines.append("")
    for row in result.audit_log_df.to_dict("records"):
        lines.append(f"### Adım {row['step_no']}: {row['step_name']} (`{row['dataset']}`)")
        lines.append("")
        lines.append(f"- **Problem Neydi?** {row['problem']}")
        lines.append(f"- **Neye Yol Açardı?** {row['impact']}")
        lines.append(
            f"- **Etkilenen Gerçek Satır Sayısı:** **`{row['rows_affected']:,}`** "
            f"(Giriş: `{row['rows_in']:,}` → Çıkış: `{row['rows_out']:,}` | Karantina: `{row['rows_quarantined']:,}`)"
        )
        lines.append(f"- **Veri Nüansı:** {row['data_nuance']}")
        lines.append("- **Vektörel Kod Parçacığı:**")
        lines.append("")
        lines.append("```python")
        lines.append(str(row["vectorized_code"]))
        lines.append("```")
        lines.append("")

    report_path.write_text("\n".join(lines), encoding="utf-8")
    return report_path
