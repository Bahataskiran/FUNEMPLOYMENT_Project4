# Data Cleaning & Quality Audit Report (`CLEANING_REPORT.md`)

> **Project:** Indie Game Pricing & Genre Saturation Decision Support System  
> **Generated (UTC):** `2026-12-15 21:13:54 UTC`  
> **Engineering Principles:** Zero-Loop Vectorized Pandas, Read-Boundary Protection (`dtype='string'` + `na_values`), Full Duplicate/Quarantine Row Accounting (`len(raw) == duplicate + quarantine + clean`), Validated `left` Merge (`indicator=True`).

## 1. Row Accounting & Assertion Verification Summary

| Dataset / Table | Raw Rows | Duplicates (`.duplicated`) | Quarantined | Clean / Unique | Reconciliation Formula |
|---|---:|---:|---:|---:|:---:|
| **Steam (`games.csv`)** | 155,369 | 0 | 10,390 | 144,979 | `155,369 == 0 + 10,390 + 144,979` PASS |
| **HLTB (`hltb_dataset.csv`)** | 166,754 | 0 | 115,083 | 51,671 | `166,754 == 0 + 115,083 + 51,671` PASS |
| **Merged Master Table (`games`)** | — | 0 | Total: 125,473 | 144,979 (78 cols) | `app_id.is_unique` & `string` PASS |

### Table Merge Breakdown (`merge(..., how='left', indicator=True)`)

| `_merge` Status | Row Count | Share (%) | Meaning |
|---|---:|---:|---|
| `both` | **27,469** | 18.95% | Steam title matched an HLTB completion record (Indie: **20,183**, Paid Indie + `main_story`: **13,603**) |
| `left_only` | **117,510** | 81.05% | Steam titles without an HLTB entry — preserved by `how='left'` with **zero dropped games** (HLTB measurements kept as `NaN`) |
| **Total (`clean_rows`)** | **144,979** | 100.00% | `both + left_only == len(clean)` PASS |

### Data Quality, Date (`NaT`) & Storage Highlights

- **Date (`NaT`) Validation:** Steam invalid/unparseable dates (`NaT`): `0` | HLTB non-full-day dates (`NaT`): `86,162` (valid years preserved in `hltb_release_year`)
- **Unknown Duration Units:** Steam `0` | HLTB `0` (unknown units are never guessed and remain `NaN`)
- **Disk Compression Win:** Raw `games.csv` `509.65 MiB` (+ `hltb_dataset.csv` `35.32 MiB`) -> `indie_games.parquet` **`19.96 MiB`** (**`96.1%`** reduction), `indie_games.db` `122.74 MiB`
- **RAM Reduction Win:** Raw Steam DataFrame `545.71 MiB` -> Clean Merged DataFrame **`100.65 MiB`** (**`81.6%`** memory saved)
- **SQLite Table Row Counts:** `games` (144,979), `game_genres` (417,913), `quarantine_records` (125,473), `cleaning_audit_log` (18), `alert_history` (0)

### Automated `assert` Verification Results

| Assertion Rule | Status |
|---|:---:|
| `steam_row_accounting` | PASS |
| `hltb_row_accounting` | PASS |
| `merge_no_row_explosion` | PASS |
| `merge_indicator_exact` | PASS |
| `app_id_is_unique` | PASS |
| `app_id_is_string` | PASS |
| `quarantine_sum_exact` | PASS |

## 2. Parquet Bonus: Read Latency & Memory Benchmark

| Read Mode | Disk (MiB) | Rows Loaded | Cols Loaded | Latency (ms) | RAM (MiB) | Speedup | RAM Saved |
|---|---:|---:|---:|---:|---:|---:|---:|
| Raw CSV (games.csv) | 509.65 | 155,369 | 46 | **889.1 ms** | **545.72 MiB** | 1.0x | 0.0% |
| Full Parquet (indie_games.parquet) | 19.96 | 144,979 | 78 | **175.3 ms** | **100.55 MiB** | 5.1x | 81.6% |
| Selective Parquet (columns + filters) | 19.96 | 7,316 | 5 | **16.2 ms** | **0.38 MiB** | 54.9x | 99.9% |

## 3. Quarantine Reason Distribution (`quarantine_records`)

| Source | Step | Quarantine Reason (`quarantine_reason`) | Row Count |
|---|---:|---|---:|
| `steam` | Step 3 | `steam_missing_name` | **7** |
| `steam` | Step 3 | `steam_symbol_only_name` | **4** |
| `steam` | Step 4 | `steam_non_game_playtest` | **8,141** |
| `steam` | Step 4 | `steam_non_game_software_video_genre` | **1,189** |
| `steam` | Step 4 | `steam_non_game_keyword` | **1,047** |
| `hltb` | Step 5 | `hltb_non_game_type:dlc/expansion` | **2,728** |
| `hltb` | Step 5 | `hltb_non_game_type:omit` | **2,587** |
| `hltb` | Step 5 | `hltb_non_game_type:multi` | **2,249** |
| `hltb` | Step 5 | `hltb_non_game_type:delay` | **894** |
| `hltb` | Step 5 | `hltb_non_game_type:compil` | **691** |
| `hltb` | Step 5 | `hltb_non_game_type:sports` | **645** |
| `hltb` | Step 5 | `hltb_non_game_type:mod` | **516** |
| `hltb` | Step 5 | `hltb_non_game_type:endless` | **454** |
| `hltb` | Step 5 | `hltb_non_game_type:hack` | **404** |
| `steam` | Step 8 | `steam_contradictory_100pct_discount_with_positive_price` | **2** |
| `hltb` | Step 14 | `hltb_no_duration_data` | **103,297** |
| `hltb` | Step 17 | `hltb_duplicate_title_dedup` | **618** |

## 4. 18-Step Vectorized Data Cleaning Audit Log (`cleaning_audit_log`)

### Step 1: Read-Boundary Protection (BOM, string IDs, na_values), Schema & Duplicate Isolation (`Steam + HLTB`)

- **What Was the Problem?** hltb_dataset.csv begins with a UTF-8 BOM (\xef\xbb\xbf); fake missing tokens ('-', '—', 'N/A', 'TBD', 'None') persist as literal strings; numeric ID parsing risks leading-zero/type loss; exact and ID duplicates must be isolated via .duplicated().
- **What Would It Break?** BOM corrupts the first column name ('\ufeffid'), fake null strings pollute groupings and numeric casts, and duplicate IDs cause double counting in aggregations and joins.
- **Actual Rows Affected:** **`322,123`** (In: `322,123` -> Out: `322,123` | Quarantined: `0`)
- **Data Nuance:** Steam 155,369x46 (545.7 MiB), HLTB 166,754x28 (55.7 MiB). Exact/ID duplicates: Steam=0, HLTB=0 (tracked in row accounting).
- **Vectorized Code Snippet:**

```python
steam = pd.read_csv(steam_path, dtype={"AppID": "string"}, na_values=FAKE_NA_VALUES)
hltb = pd.read_csv(hltb_path, dtype={"id": "string"}, na_values=FAKE_NA_VALUES, encoding="utf-8-sig")
steam_dup_mask = steam.duplicated(keep="first") | (steam["app_id"].notna() & steam.duplicated(subset=["app_id"], keep="first"))
```

### Step 2: Prune Heavy Text/URL Bloat and Drop 100% Redundant Columns (`Steam + HLTB`)

- **What Was the Problem?** Nine heavy Steam text/URL columns (About the game, Screenshots, Movies, etc.) consume >70% of RAM; in HLTB, single_player and single_player_polled are 100% identical duplicates of main_story and main_story_polled.
- **What Would It Break?** Unnecessarily bloats disk and RAM footprints, reduces Parquet compression efficiency, and introduces exact collinearity.
- **Actual Rows Affected:** **`322,123`** (In: `322,123` -> Out: `322,123` | Quarantined: `0`)
- **Data Nuance:** Steam pruned 46->37 cols (RAM: 545.7->101.5 MiB); HLTB pruned 28->26 cols (exact equality verified: True).
- **Vectorized Code Snippet:**

```python
steam = steam.drop(columns=STEAM_BLOAT_COLS, errors='ignore')
hltb = hltb.drop(columns=['single_player', 'single_player_polled'], errors='ignore')
```

### Step 3: Quarantine Missing IDs, Missing (NaN) Names, and Symbol-Only Titles (`Steam + HLTB`)

- **What Was the Problem?** Found missing IDs (0), missing (NaN) game titles (7), and symbol-only titles ('∞', '***', '...', '.' — 4 rows).
- **What Would It Break?** Missing IDs violate relational primary key constraints; empty/symbol titles collapse to '' after normalization and trigger false Cartesian joins during HLTB merging.
- **Actual Rows Affected:** **`11`** (In: `322,123` -> Out: `322,112` | Quarantined: `11`)
- **Data Nuance:** After applying na_values at read time, fake-blank titles like '-' also converted cleanly to NaN and were quarantined alongside symbol-only titles.
- **Vectorized Code Snippet:**

```python
steam['norm_name'] = steam['name'].fillna('').str.strip().str.casefold().str.replace(r'[^\w\s]', '', regex=True).str.strip()
mask_bad_key = steam['app_id'].isna() | steam['name'].isna() | (steam['norm_name'] == '')
```

### Step 4: Quarantine Non-Game Steam Catalog Entries (Playtest, Demo, Software, Video) (`Steam`)

- **What Was the Problem?** The Steam catalog includes 9,188 non-game title matches (8,141 Playtests, 656 Prologues, 263 Beta/Alpha, Demos, SDKs, Servers, OSTs, DLCs) and 1,215 pure software/video products (Utilities, Animation, Education, etc.).
- **What Would It Break?** Thousands of $0 / 0-review Playtests and $270-$300 3D modeling tools severely distort Indie pricing distributions and genre saturation denominators.
- **Actual Rows Affected:** **`10,377`** (In: `155,358` -> Out: `144,981` | Quarantined: `10,377`)
- **Data Nuance:** Nearly all missing Genres entries in Steam (8,130 of 8,439) were Playtest records; quarantining them dramatically improves genre data completeness.
- **Vectorized Code Snippet:**

```python
mask_ng_name = steam['name'].str.contains(NON_GAME_NAME_REGEX, regex=True, na=False)
mask_only_ng_genre = genres.str.contains(NON_GAME_GENRE_REGEX) & ~genres.str.contains(GAME_GENRE_REGEX)
mask_non_game = mask_ng_name | mask_only_ng_genre
```

### Step 5: Quarantine Non-Game HLTB Entry Types (type != 'game') (`HLTB`)

- **What Was the Problem?** In HLTB, 11,168 rows are not standalone games: dlc/expansion (2,728), omit (2,587), multi (2,249), delay (894), compil (691), sports (645), mod (516), endless (454), hack (404).
- **What Would It Break?** DLCs, mods, compilations, and endless/multiplayer entries collide with base game titles and distort single-player completion times and many-to-one merges.
- **Actual Rows Affected:** **`11,168`** (In: `166,754` -> Out: `155,586` | Quarantined: `11,168`)
- **Data Nuance:** Most 1,000+ hour 'multi' titles (Eve Online, League of Legends, RuneScape) are cleanly isolated at this stage to protect single-player playtime analysis.
- **Vectorized Code Snippet:**

```python
mask_hltb_non_game = hltb['type'].str.strip().str.casefold() != 'game'
hltb = hltb.loc[~mask_hltb_non_game].copy()
```

### Step 6: True Zero (0) vs. Missing (NaN) Fix — Metacritic and User Score (`Steam`)

- **What Was the Problem?** 140,695 games without a Metacritic score and 139,221 games without a User score are encoded as 0 instead of NaN.
- **What Would It Break?** Treating sentinel 0s as real scores collapses the mean Metacritic score from ~74 to ~2.1 and invalidates correlation analyses.
- **Actual Rows Affected:** **`140,695`** (In: `144,981` -> Out: `144,981` | Quarantined: `0`)
- **Data Nuance:** Missing measurements are never filled with 0; because Metacritic covers only 2.8% of games (4,292), the dashboard uses Steam positive review ratio + review volume as the primary quality axis.
- **Vectorized Code Snippet:**

```python
steam['metacritic_score'] = pd.to_numeric(steam['metacritic_score'], errors='coerce').mask(lambda x: x <= 0, np.nan)
steam['user_score'] = pd.to_numeric(steam['user_score'], errors='coerce').mask(lambda x: x <= 0, np.nan)
```

### Step 7: Steam Playtime Unit Conversion (Regex+.map Minutes->Hours), Zero->NaN & Bot Outlier Flag (`Steam`)

- **What Was the Problem?** Steam playtimes are stored in minutes, 120,393 games encode missing playtime as 0 (including 4,695 titles with >=100 reviews), and 29 bot/idle outliers exceed 1,000 hours (up to 57,159 hours).
- **What Would It Break?** Comparing Steam (minutes) against HLTB (hours) creates a 60x unit mismatch; sentinel zeros drag medians to 0 while 57,159-hour idling records severely inflate means.
- **Actual Rows Affected:** **`120,422`** (In: `144,981` -> Out: `144,981` | Quarantined: `0`)
- **Data Nuance:** Unknown duration units are never guessed and remain NaN (Steam unknown units: 0). Missing playtimes stay NaN, and bot outliers are flagged for transparent Median vs. Mean comparison.
- **Vectorized Code Snippet:**

```python
parts = raw_s.str.extract(r'^\s*(-?\d+(?:\.\d+)?)\s*([A-Za-z]+)?\s*$')
hours = pd.to_numeric(parts[0]) * parts[1].str.casefold().map(DURATION_UNIT_TO_HOURS)
steam['steam_median_playtime_hours'] = hours.mask(hours <= 0.0, np.nan)
```

### Step 8: Price Regex+.map Parsing, Invalid Price/Discount Quarantine & List Price (base_price) Reconstruction (`Steam`)

- **What Was the Problem?** Found 2,223 conflicts between Discount and Discount percent, 2 contradictory 100%-discounted rows with positive price, 0 unparseable prices, and 37,961 discounted rows missing Initial price.
- **What Would It Break?** Filling missing prices with 0 or treating discounted sale prices ($1.49 at 95% off) as list prices systematically biases pricing and value-per-hour curves downward.
- **Actual Rows Affected:** **`40,186`** (In: `144,981` -> Out: `144,979` | Quarantined: `2`)
- **Data Nuance:** Missing/unparseable prices are quarantined rather than filled with 0; list prices were reconstructed for 37,961 games, separating 15,900 true F2P titles from 4,796 untagged $0 entries.
- **Vectorized Code Snippet:**

```python
price_num, mask_invalid = parse_price_vectorized(steam['price'])
reconstructed = np.round(price_num / (1.0 - effective_discount / 100.0), 2)
steam['base_price'] = np.where(init_price.notna() & (init_price >= price_num), init_price, np.where(reconstructed_mask, reconstructed, price_num))
```

### Step 9: Flag Extreme / Troll Price Outliers (base_price > $100) (`Steam`)

- **What Was the Problem?** The catalog contains 364 games priced above $100 (e.g., $999.99 'Congratulations On Your Purchase', $999.98 'The Leverage Game').
- **What Would It Break?** A handful of joke or enterprise titles stretch Hexbin/Scatter axes and skew price band averages.
- **Actual Rows Affected:** **`364`** (In: `144,979` -> Out: `144,979` | Quarantined: `0`)
- **Data Nuance:** Rows are flagged rather than dropped so standard Indie pricing views ($0–$60) stay clean while full catalog accounting remains intact.
- **Vectorized Code Snippet:**

```python
steam['is_price_outlier'] = steam['base_price'] > 100.0
```

### Step 10: Release Date Validation (NaT Quarantine), HLTB '0000-00-00'/'-00' Cleanup & Precision Fix (`Steam + HLTB`)

- **What Was the Problem?** Steam release dates are raw strings ('Aug 1, 2023'; invalid/NaT: 0); HLTB has 15,566 rows with '0000-00-00', '-00' partial dates, or out-of-range years (<1970 / >2026; total HLTB full-date NaT: 86,162) while release_precision falsely reports 'day' for all non-null rows.
- **What Would It Break?** Monthly resampling (resample('ME')) fails on string dates, year-0 values skew release-year validation, and false 'day' precision misleads downstream consumers.
- **Actual Rows Affected:** **`160,545`** (In: `300,565` -> Out: `300,565` | Quarantined: `0`)
- **Data Nuance:** Steam unparseable/impossible NaT quarantine count: 0 (0 in real catalog, spanning 1997–2026); in HLTB, valid years are preserved in hltb_release_year while corrupt month/day parts are masked.
- **Vectorized Code Snippet:**

```python
steam_rd = pd.to_datetime(steam['release_date'], format='mixed', errors='coerce')
hltb['hltb_release_date'] = pd.to_datetime(h_rd_raw.mask(bad_dy_mask, pd.NA), format='%Y-%m-%d', errors='coerce')
hltb['hltb_release_precision'] = np.where(bad_yr, 'unknown', np.where(bad_mo, 'year', np.where(bad_dy, 'month', 'day')))
```

### Step 11: Parse Estimated Owners String Ranges into Numeric Bounds (`Steam`)

- **What Was the Problem?** Estimated owners is stored as 15 text range buckets ('0 - 20000', '20000 - 50000', etc.) with 36,121 entries at '0 - 0'.
- **What Would It Break?** Prevents numeric filtering, median/mean computation, market sizing, and ranking by ownership volume.
- **Actual Rows Affected:** **`144,979`** (In: `144,979` -> Out: `144,979` | Quarantined: `0`)
- **Data Nuance:** SteamSpy range buckets are decomposed into owners_min, owners_max, and owners_mid while preserving the original categorical range string.
- **Vectorized Code Snippet:**

```python
owners_parts = steam['estimated_owners'].fillna('0 - 0').str.split(' - ', n=1, expand=True)
steam['owners_min'] = pd.to_numeric(owners_parts[0], errors='coerce').fillna(0).astype('int64')
steam['owners_max'] = pd.to_numeric(owners_parts[1], errors='coerce').fillna(0).astype('int64')
steam['owners_mid'] = (steam['owners_min'] + steam['owners_max']) / 2.0
```

### Step 12: Clean Nested Python-List Language Strings and Extract Localization Features (`Steam`)

- **What Was the Problem?** Supported languages and Full audio languages are stored as serialized Python list strings ('[...]'), with 7 rows containing corrupted BBCode/HTML artifacts ([b][/b], \r\n, &amp;lt;strong...).
- **What Would It Break?** Serialized list strings cannot be aggregated numerically, and BBCode/HTML fragments corrupt language tokens.
- **Actual Rows Affected:** **`144,979`** (In: `144,979` -> Out: `144,979` | Quarantined: `0`)
- **Data Nuance:** Replaced bulky list strings with compact numeric/boolean features: language_count, audio_language_count, has_english, and has_turkish (16,551 Turkish-supported games).
- **Vectorized Code Snippet:**

```python
sup_clean = sup_lang.str.replace(r'\[/?b\]', '', regex=True).str.replace(r'[\r\n]', ' ', regex=True)
steam['language_count'] = np.where(sup_clean == '[]', 0, sup_clean.str.findall(r"'[^']+'|\"[^\"]+\"").str.len())
steam['has_turkish'] = sup_clean.str.contains('Turkish', case=False, regex=False)
```

### Step 13: HTML Entity, Trademark Symbol (™®©), Whitespace & Case Canonicalization (`Steam + HLTB`)

- **What Was the Problem?** Steam Name contains 1,036 ™®© symbols and HTML entities; Developers/Publishers have 4,698 comma-whitespace issues and casing collisions; HLTB platform splits 'PlayStation 2' vs. 'Playstation 2'.
- **What Would It Break?** Splits identical developers/platforms across separate groupby buckets and causes missed joins between Steam and HLTB titles.
- **Actual Rows Affected:** **`5,983`** (In: `300,565` -> Out: `300,565` | Quarantined: `0`)
- **Data Nuance:** Canonicalized 5,983 text cells vectorially (Steam titles: 1,210, Steam dev/pub: 1,940, HLTB text: 2,833).
- **Vectorized Code Snippet:**

```python
vc = series.value_counts()
canon_map = vc.index.to_series().groupby(vc.index.str.casefold()).first()
series = series.str.casefold().map(canon_map)
```

### Step 14: HLTB Unit Parsing (Regex+.map), Zero/Conflict Cleanup & Empty-Duration Quarantine (`HLTB`)

- **What Was the Problem?** HLTB contains 20 impossible 0.0-hour cells, 0 unknown duration units, 501 rows with duration present but polled NaN, 308 monotonic ordering conflicts (main_story > completionist, etc.), and 103,297 completely empty-duration shells.
- **What Would It Break?** Empty HLTB shells can win deduplication over populated rows; guessing unknown units or keeping 0-hour values drives price-per-hour calculations to infinity.
- **Actual Rows Affected:** **`104,126`** (In: `155,586` -> Out: `52,289` | Quarantined: `103,297`)
- **Data Nuance:** Missing polled counts are preserved as NaN (flagged via hltb_polled_missing, never fabricated); unknown units stay NaN and empty-duration shells are quarantined.
- **Vectorized Code Snippet:**

```python
ms_h, unk_ms = parse_duration_to_hours_vectorized(hltb['main_story'], default_unit='hours')
hltb[DUR_COLS] = hltb[DUR_COLS].mask(hltb[DUR_COLS] <= 0, np.nan)
mask_all_dur_nan = hltb[DUR_COLS].isna().all(axis=1)
```

### Step 15: HLTB Extreme Outliers (MMO/Idle) and Sample-Size Confidence Tiers (`HLTB`)

- **What Was the Problem?** HLTB contains 149 extreme MMO/Idle outliers (main_story > 200h or completionist > 500h, up to 15,754h) and 13,273 single-vote entries (polled == 1).
- **What Would It Break?** Single-user noise and multi-thousand-hour idle games distort price-vs-playtime curves and mean completion duration.
- **Actual Rows Affected:** **`13,422`** (In: `52,289` -> Out: `52,289` | Quarantined: `0`)
- **Data Nuance:** Records are flagged rather than dropped so the dashboard supports configurable polled >= 3 / >= 5 filters and transparent Median vs. Mean diagnostics.
- **Vectorized Code Snippet:**

```python
hltb['is_endless_or_mmo_outlier'] = ((hltb['main_story'] > 200.0) | (hltb['completionist'] > 500.0)).fillna(False)
hltb['hltb_confidence_tier'] = np.select([ms_pol >= 5, ms_pol >= 2, ms_pol == 1, has_ms & ms_pol.isna()], ['high (5+)', 'medium (2-4)', 'low (1)', 'unverified (polled NaN)'], default='no_main_story')
```

### Step 16: Steam Multi-Edition / Duplicate Title Tagging (Canonical AppID) (`Steam`)

- **What Was the Problem?** Steam contains 2,407 additional AppIDs sharing an identical normalized title (e.g., Shadow of the Tomb Raider: Definitive Edition appears under 20 distinct AppIDs).
- **What Would It Break?** Multiple regional/bundle AppIDs for the same game can inflate genre saturation denominators and duplicate hit counts.
- **Actual Rows Affected:** **`2,407`** (In: `144,979` -> Out: `144,979` | Quarantined: `0`)
- **Data Nuance:** Every unique AppID is preserved (app_id.is_unique), while the highest-review edition per normalized title is flagged is_canonical_edition=True.
- **Vectorized Code Snippet:**

```python
steam['duplicate_title_count'] = steam.groupby('norm_name')['app_id'].transform('count')
steam = steam.sort_values(['norm_name', 'total_reviews', 'base_price', 'app_id'], ascending=[True, False, False, True])
steam['is_canonical_edition'] = ~steam.duplicated(subset=['norm_name'], keep='first')
```

### Step 17: HLTB Deduplication (Quarantined) and Validated Left Merge (indicator=True) (`Steam + HLTB`)

- **What Was the Problem?** HLTB contains 618 multi-platform/edition duplicate titles; merging without deduplication triggers a +3,649 row explosion on the Steam catalog.
- **What Would It Break?** Row explosion corrupts game counts and revenue statistics, while an inner join would discard 117,000+ Steam titles and introduce severe survivorship bias into genre saturation.
- **Actual Rows Affected:** **`28,087`** (In: `197,268` -> Out: `144,979` | Quarantined: `618`)
- **Data Nuance:** Left join outcome: both = 27,469 (18.95%), left_only = 117,510 (81.05%). Zero Steam games were lost.
- **Vectorized Code Snippet:**

```python
hltb = hltb.sort_values(['norm_name', '_is_pc', '_has_ms', '_all_pol', '_ms_pol'], ascending=[True, False, False, False, False])
hltb_unique = hltb.drop_duplicates(subset=['norm_name'], keep='first')
merged = steam.merge(hltb_unique, on='norm_name', how='left', indicator=True, validate='many_to_one')
```

### Step 18: Nullable Boolean (uses_ai), Analytical Features, Dtype Downcasting & Row Accounting Assertions (`Merged`)

- **What Was the Problem?** uses_ai falls back to object dtype due to 341 NaNs; derived review ratios, Indie/Hit indicators, and price-per-hour efficiency are missing; wide int64/float64 types inflate RAM and Parquet size.
- **What Would It Break?** Object-typed booleans degrade Parquet serialization and filtering, and omitted row-accounting assertions allow silent data loss to go unnoticed.
- **Actual Rows Affected:** **`144,979`** (In: `144,979` -> Out: `144,979` | Quarantined: `0`)
- **Data Nuance:** Total DataFrame memory dropped from 545.7 MiB to 100.7 MiB; tagged 106,199 Indie games and 3,305 Indie hit games.
- **Vectorized Code Snippet:**

```python
merged['uses_ai'] = merged['uses_ai'].astype('boolean')
merged['positive_ratio'] = np.where(merged['total_reviews'] > 0, pos / merged['total_reviews'] * 100.0, np.nan)
assert raw_steam_count == steam_duplicate_count + len(steam_quarantine_df) + len(merged)
assert merged['app_id'].is_unique and pd.api.types.is_string_dtype(merged['app_id'])
```
