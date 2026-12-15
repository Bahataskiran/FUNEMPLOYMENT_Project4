# Contribution Report — Mehmet Ali Saray

- **Full Name:** Mehmet Ali Saray
- **Student ID:** `2509011054`
- **GitHub Username:** `MehmetAliS480`
- **Project Role:** Read-Boundary Protection, Steam Cleaning Pipeline & Orchestration Lead

---

## 1. Owned Modules & Files

- `src/pipeline/cleaner.py` — Steps 1–4, 6–9, 11–13, and 16 (Steam cleaning pipeline, list price reconstruction, text canonicalization, and multi-edition tagging)
- `src/pipeline/run_pipeline.py` — End-to-end cleaning -> storage -> benchmark -> report orchestrator (`argparse` + safe error handling)

---

## 2. Technical Contributions & Implemented Operations

1. **Read-Boundary Protection & Duplicate Isolation (Step 1):**
   - Locked `AppID` to `string` at file ingestion via `pd.read_csv(..., dtype={"AppID": "string"}, na_values=FAKE_NA_VALUES, keep_default_na=True)` to prevent leading-zero and type loss.
   - Normalized fake missing tokens (`"-"`, `"—"`, `"N/A"`, `"TBD"`, `"TBA"`, `"None"`) directly to `NaN` on read (catching 3 hidden placeholder-named Steam rows).
   - Isolated exact row and duplicate `app_id` repeats vectorially via `.duplicated(keep="first")` and `.duplicated(subset=["app_id"], keep="first")`.
2. **Text/URL Bloat Pruning & Non-Game Steam Quarantine (Steps 2–4):**
   - Dropped 9 heavy Steam text/URL columns (`STEAM_BLOAT_COLS`: `About the game`, `Screenshots`, `Movies`, `Header image`, `Reviews`, etc.), reducing Steam RAM footprint from `545.7 MiB` to `101.5 MiB`.
   - Quarantined missing IDs (`steam_missing_id`), missing/symbol-only titles (`steam_missing_name`: 7, `steam_symbol_only_name`: 4), and non-game Steam entries (`Playtest`: 8,141; `Prologue`/Demo/SDK/OST/DLC: 1,047; pure software/video genres: 1,189 — `10,388` rows total) via `_build_quarantine_frame()` without silent drops.
3. **True Zero (`0`) vs. Missing (`NaN`) Fixes & List Price Reconstruction (Steps 6–9):**
   - Converted sentinel `0` values in `metacritic_score` (`140,695` games), `user_score` (`139,221` games), and Steam playtime (`120,393` games) to `NaN` via `.mask(..., np.nan)`, converted Steam minutes to hours, and flagged `> 1,000`-hour bot/idle outliers (`29` games).
   - Built `parse_price_vectorized()` using regex `.str.extract()` + `.map()`; quarantined unparseable prices (never filling missing prices with `0`) and `2` contradictory 100%-discounted rows; reconstructed original list prices (`base_price = round(price / (1 - d/100), 2)`) for `37,961` discounted titles missing `Initial price`.
   - Flagged `364` extreme/joke prices (`base_price > 100.0`) via `is_price_outlier` and segmented `price_band` with `pd.cut()`.
4. **Ownership Buckets, Serialized Languages, Text Canonicalization & Multi-Edition Tagging (Steps 11–13, 16):**
   - Parsed `Estimated owners` range strings via `.str.split(" - ", expand=True)` into numeric `owners_min`, `owners_max`, and `owners_mid`.
   - Cleaned BBCode/HTML artifacts from serialized Python-list language columns and derived `language_count`, `audio_language_count`, `has_english`, and `has_turkish` (`16,551` titles).
   - Implemented `_decode_html_entities_series()` and `_canonicalize_case_vectorized()` (`value_counts()` + `groupby(casefold).first()` + `.map()`) to resolve `™®©`, HTML entities, spacing, and developer/publisher casing collisions with zero loops.
   - Tagged canonical editions (`is_canonical_edition = True`) across `2,407` duplicate-title Steam AppIDs based on highest review volume.
5. **Pipeline Orchestrator (`src/pipeline/run_pipeline.py`):**
   - Built the `argparse` CLI runner with `validate_safe_path()` and clean `KeyboardInterrupt` / `FileNotFoundError` handling.

---

## 3. Testing & Verification Contributions

- Contributed and verified `parse_price_vectorized` unit tests (`$14.99`, `Free`, `-5.00`, `TBA`), `base_price` reconstruction (`$5.00` at `50%` off -> `$10.00`), leading-zero `AppID` (`"001234"`) preservation, and `na_values` handling in `tests/test_pipeline.py`.
- Verified strict Zero-Loop Pandas compliance across `cleaner.py` via `test_zero_loop_static_ast_check_on_cleaner`.
