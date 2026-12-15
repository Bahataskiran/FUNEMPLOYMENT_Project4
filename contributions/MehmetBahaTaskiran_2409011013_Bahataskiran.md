# Contribution Report — Mehmet Baha Taşkıran

- **Full Name:** Mehmet Baha Taşkıran
- **Student ID:** `2409011013`
- **GitHub Username:** `Bahataskiran`
- **Project Role:** HLTB Cleaning, Quarantine Accounting, `many_to_one` Merge & Selective Parquet Layer Lead

---

## 1. Owned Modules & Files

- `src/pipeline/cleaner.py` — Steps 5, 10, 14, 15, 17, and 18 (HLTB cleaning pipeline, duration unit parsing, deduplication, `left` merge, and 7 row-accounting assertions)
- `src/analytics/parquet_reader.py` — PyArrow selective read functions (`columns` + `filters` predicate pushdown) and Raw CSV vs. Parquet benchmark utility

---

## 2. Technical Contributions & Implemented Operations

1. **HLTB Encoding, Non-Game Quarantine & Corrupt Date Fixes (Steps 1, 5, 10):**
   - Handled the UTF-8 BOM (`\xef\xbb\xbf`) in `hltb_dataset.csv` with `encoding="utf-8-sig"` and verified/dropped the 100% duplicate `single_player` and `single_player_polled` columns.
   - Quarantined `11,168` non-game HLTB records (`type != 'game'`: `dlc/expansion`, `omit`, `multi`, `delay`, `compil`, `sports`, `mod`, `endless`, `hack`) with explicit reason tags.
   - Masked corrupt `'0000-00-00'`, `'-00'` partial dates, and out-of-range years (`<1970` / `>2026`; `15,566` corrupt rows, `86,162` non-full-day `NaT`s), replaced the misleading `'day'` precision flag with truthful `hltb_release_precision` (`day` / `month` / `year` / `unknown`), and added a Steam `NaT` quarantine gate.
2. **Regex + `.map()` Duration Unit Parsing, Ordering Conflicts & Confidence Tiers (Steps 14–15):**
   - Implemented `parse_duration_to_hours_vectorized()` and `DURATION_UNIT_TO_HOURS` to convert `"12½ Hours"`, `"30 Mins"`, `"45 sec"`, and `"2 Days"` into hours vectorially; unknown units (e.g., `"5 chapters"`) are never guessed, remain `NaN`, and route to `hltb_unknown_duration_unit` quarantine.
   - Converted `20` impossible `0.0`-hour cells to `NaN`, resolved `308` monotonic duration ordering conflicts (`main_story > main_plus_sides > completionist`), preserved `501` missing `polled` counts as `NaN` (`hltb_polled_missing`) rather than fabricating values, and quarantined `103,297` empty-duration HLTB shells (`hltb_no_duration_data`).
   - Added `is_endless_or_mmo_outlier` (`149` records) and `hltb_confidence_tier` (`13,273` single-vote entries).
3. **HLTB Deduplication, `indicator=True` Left Merge & 7 Row-Accounting Assertions (Steps 17–18):**
   - Deduplicated multi-platform/edition HLTB titles using `PC` platform + `main_story` availability + highest `all_styles_polled` priority, quarantining `618` secondary copies (`hltb_duplicate_title_dedup`) to eliminate a `+3,649` merge row explosion.
   - Executed `steam.merge(hltb_unique, on="norm_name", how="left", indicator=True, validate="many_to_one")`, recording exact `both = 27,469 (18.95%)` and `left_only = 117,510 (81.05%)` metrics.
   - Applied nullable `boolean` (`uses_ai`), `float32`/`int32` dtype optimization, and 7 mandatory `assert` checks (`raw == dup + quarantine + clean`, `app_id.is_unique`, `is_string_dtype`, `both + left_only == len(clean)`).
4. **Parquet Bonus — Standalone Selective Reader (`src/analytics/parquet_reader.py`):**
   - Implemented 7 selective PyArrow readers using `pd.read_parquet(..., columns=[...], filters=[...])` (`get_filter_options`, `read_genre_saturation`, `read_price_vs_playtime`, `read_promised_vs_actual_playtime`, `read_monthly_release_trend`, `read_genre_alert_metrics`, `read_indie_distribution_stats`).
   - Built `benchmark_csv_vs_parquet()` demonstrating **~54–65x faster** reads and **99.9% RAM savings** for Selective Parquet (`0.38 MiB` RAM) vs. Raw CSV (`545.72 MiB` RAM), plus a safe standalone `argparse` entry point.

---

## 3. Testing & Verification Contributions

- Verified `test_regex_map_price_and_duration_parsers_preserve_unknown_as_nan` and `test_parquet_app_id_string_and_selective_readers` in `tests/test_pipeline.py`.
- Validated standalone execution of `python src/analytics/parquet_reader.py` across valid and invalid path inputs.
