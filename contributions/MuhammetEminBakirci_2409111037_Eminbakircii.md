# Contribution Report — Muhammet Emin Bakırcı

- **Full Name:** Muhammet Emin Bakırcı
- **Student ID:** `2409111037`
- **GitHub Username:** `Eminbakircii`
- **Project Role:** SQLite Warehouse Architecture, Domain Business Logic & `ntfy.sh` Notification Lead

---

## 1. Owned Modules & Files

- `src/pipeline/storage.py` — Parquet export (`pyarrow`, `index=False`), 5-table SQLite warehouse (`data/processed/indie_games.db`), and `pipeline_meta.json` persistence
- `src/analytics/business_rules.py` — Indie pricing recommendation engine, genre saturation tiering, value scoring, and path/input validators
- `src/notifications/notifier.py` — Live `ntfy.sh` push notification integration and SQLite `alert_history` persistence

---

## 2. Technical Contributions & Implemented Operations

1. **Parquet & Relational SQLite Storage Layer (`src/pipeline/storage.py`):**
   - Implemented `save_parquet()` writing the cleaned `144,979 x 78` table with `engine="pyarrow", index=False, compression="snappy"` (`19.96 MiB`) while preserving `app_id` as `string`.
   - Built `build_game_genres_table()` using vectorized `.str.split(",").explode()` to materialize the normalized `417,913`-row `game_genres` table.
   - Created all 5 required SQLite tables (`games`, `game_genres`, `quarantine_records`, `cleaning_audit_log`, `alert_history`) with `app_id TEXT` typing and 5 analytical indexes (`idx_games_app_id`, `idx_games_indie_price`, `idx_game_genres_genre`, `idx_game_genres_app_id`, `idx_quarantine_reason`), preserving prior `alert_history` records across pipeline runs.
   - Implemented `save_metadata()` to export summary statistics, assertions, and file sizes to `data/processed/pipeline_meta.json`.
2. **Centralized Business Logic & Decision Rules (`src/analytics/business_rules.py`):**
   - Built `recommend_indie_pricing()` to benchmark duration-matched (`+/- 50%`) Indie peers by median price, IQR (`Q25–Q75`), and median `$/hour`, snapping blended recommendations to standard psychological `.99` Steam price tiers via `snap_to_psychological_price()`.
   - Built `evaluate_genre_saturation_decision()` to compute denominator-labeled hit rates (`>= 1,000` reviews & `>= 80%` positive), high-satisfaction competitors (`>= 500` reviews & `>= 85%` positive), optional `--since YYYY-MM-DD` filtering, and 4 saturation tiers (`Low / Moderate / High / Oversaturated`) with actionable developer advice.
   - Implemented reusable security and input validators: `validate_safe_path()`, `validate_positive_number()`, `validate_positive_int()`, and `validate_iso_date()`.
3. **Real Push Notification Channel & Fault Tolerance (`src/notifications/notifier.py`):**
   - Developed `evaluate_and_send_alert()` to analyze genre competitors/saturation and send UTF-8 `POST` push alerts to `https://ntfy.sh/<topic>` with structured `Title`, `Priority`, and `Tags` headers.
   - Added graceful error handling for `requests.RequestException` so offline/service failures never crash the CLI or dashboard, logging every attempt into SQLite `alert_history` via `_log_alert_to_sqlite()` and exposing history via `fetch_alert_history()`.

---

## 3. Testing & Verification Contributions

- Designed and verified `test_sqlite_five_tables_and_id_type` (5 tables, `TEXT` `app_id`, exploded `game_genres` cardinality), `test_business_rules_pricing_and_saturation`, and `test_notifier_evaluates_and_logs_to_sqlite` (mocked `requests.post` + SQLite `alert_history` write verification).
- Confirmed consistent business-rule outputs across both `src/cli.py` and `app.py`.
