# Indie Game Pricing & Genre Saturation Decision Support System

An end-to-end data engineering and decision-support application that cleans and merges the Steam Games Catalog (`data/raw/games.csv`) and HowLongToBeat Playtime Duration (`data/raw/hltb_dataset.csv`) datasets using **Zero-Loop Vectorized Pandas**, persists outputs to **Parquet + SQLite**, exposes a domain-driven **`argparse` CLI**, sends **live `ntfy.sh` push alerts**, and renders a **4-Tab / Single-Page Pipeline Flow Streamlit Web Dashboard**.

---

## Key Capabilities

- **18-Step Zero-Loop Vectorized Cleaning Pipeline (`src/pipeline/cleaner.py`):** Zero `for` loops, `.iterrows()`, or `.apply()` calls (enforced by static AST tests). Implements read-boundary protection (`dtype="string"` + `na_values`), exact/ID duplicate isolation (`.duplicated()`), non-game catalog quarantine, `Regex + .map()` price/duration unit parsing, list price (`base_price`) reconstruction, true-zero vs. `NaN` score/playtime fixes, PC+votes-prioritized HLTB deduplication, and validated `merge(..., how="left", indicator=True, validate="many_to_one")`.
- **Full Quarantine & Row Accounting (`assert`):** No row is dropped silently; 7 automated assertions enforce `len(raw) == duplicate_count + len(quarantine) + len(clean)`, `app_id.is_unique`, string ID preservation, and `both + left_only == len(clean)`.
- **Parquet Bonus (`src/analytics/parquet_reader.py`):** Compresses `509.65 MiB` raw CSV into `19.96 MiB` Snappy Parquet (`96.1%` smaller). Standalone PyArrow selective reads (`columns=[...]` + `filters=[...]`) deliver **~54–65x faster** reads and **99.9% RAM savings** vs. raw CSV.
- **Relational SQLite Warehouse (`data/processed/indie_games.db`):** 5 indexed tables — `games`, `game_genres` (exploded via `.str.split(",").explode()`), `quarantine_records`, `cleaning_audit_log`, and `alert_history`.
- **Domain Business Logic & Safe `argparse` CLI (`src/analytics/business_rules.py`, `src/cli.py`):** Duration-anchored Indie pricing recommender snapped to psychological `.99` tiers, 4-tier genre saturation scoring (`Low / Moderate / High / Oversaturated`), strict path-traversal (`..` / out-of-root) protection, numeric/date validation, and zero raw Python tracebacks on bad input or `Ctrl+C`.
- **Real Notification Channel (`src/notifications/notifier.py`):** Evaluates high-satisfaction competitors (`>= 85%` positive & `>= 500` reviews) and saturation thresholds, sends UTF-8 HTTP `POST` alerts to `https://ntfy.sh/<topic>`, handles network errors gracefully without crashing, and logs every attempt to SQLite `alert_history`.
- **Pipeline Web Page & Decision Dashboard (`app.py`):** 4-tab interface plus a 1-click **"Single-Page Pipeline Flow"** toggle; 5 statistically rigorous charts (Denominator-Labeled Genre Saturation, 2-Panel Raw Count vs. Hits per 100 Games, `Hexbin` vs. `Scatter`, Promised vs. Actual `Median` vs. `Mean`, and Unbroken `resample("ME")` Monthly Release Trend), dynamic Data Story callouts, read-only SQL console, and live Parquet benchmark.

---

## Project Structure (Every File & Directory)

```text
Project 4/
├── .gitignore                                         # Excludes caches, virtual environments, and local scratch notes
├── README.md                                          # Project documentation, full file tree, setup & verified commands
├── CLEANING_REPORT.md                                 # Auto-generated 18-step cleaning, row-accounting & benchmark report
├── requirements.txt                                   # Python dependency specification
├── pytest.ini                                         # Pytest root pythonpath and test discovery settings
├── app.py                                             # 4-tab + Single-Page Pipeline Flow Streamlit Web Dashboard
├── contributions/                                     # Individual technical contribution logs (5 equal workloads)
│   ├── MehmetAliSaray_2509011054_MehmetAliS480.md     # Read-boundary protection, Steam cleaning pipeline & orchestration
│   ├── MehmetBahaTaskiran_2409011013_Bahataskiran.md  # HLTB cleaning, quarantine accounting, merge & selective Parquet
│   ├── MuhammetEminBakirci_2409111037_Eminbakircii.md # SQLite 5-table schema, business rules engine & ntfy.sh alerts
│   ├── SinanInan_2409011034_sinaninan.md              # argparse CLI, input/path security, error handling & pytest suite
│   └── YunusCerkezoglu_2409011003_yunuscerkezoglu.md  # Streamlit Dashboard, 5 charts, report_gen.py & documentation
├── data/
│   ├── raw/                                           # Immutable raw input CSV datasets
│   │   ├── games.csv                                  # Steam Games raw CSV (155,369 rows x 46 cols, ~510 MiB — >100 MB, local only)
│   │   └── hltb_dataset.csv                           # HowLongToBeat raw CSV (166,754 rows x 28 cols, UTF-8 BOM, ~35 MiB)
│   └── processed/                                     # Generated pipeline artifacts
│       ├── indie_games.parquet                        # Cleaned & merged Snappy Parquet dataset (144,979 x 78, ~20 MiB)
│       ├── indie_games.db                             # 5-table SQLite database (~123 MiB — >100 MB, generated locally)
│       └── pipeline_meta.json                         # Summary metrics, assertion states & table counts (read by app.py)
├── src/
│   ├── __init__.py                                    # Top-level source package initializer
│   ├── cli.py                                         # 5-subcommand safe argparse CLI (pipeline/price-check/saturation/benchmark/alert)
│   ├── pipeline/
│   │   ├── __init__.py                                # Pipeline subpackage initializer
│   │   ├── cleaner.py                                 # 18-step Zero-Loop vectorized cleaning, quarantine & assert module
│   │   ├── storage.py                                 # Parquet & 5-table SQLite writer + pipeline_meta.json exporter
│   │   ├── report_gen.py                              # Automated CLEANING_REPORT.md generator
│   │   └── run_pipeline.py                            # End-to-end pipeline orchestrator CLI (argparse)
│   ├── analytics/
│   │   ├── __init__.py                                # Analytics subpackage initializer
│   │   ├── parquet_reader.py                          # Selective Parquet reader (columns + filters) & CSV vs. Parquet benchmark
│   │   └── business_rules.py                          # Indie pricing engine, genre saturation tiers & path/input validators
│   └── notifications/
│       ├── __init__.py                                # Notifications subpackage initializer
│       └── notifier.py                                # Live ntfy.sh push alert sender & SQLite alert_history logger
└── tests/
    └── test_pipeline.py                               # Zero-Loop AST, security AST, bad-input CLI, Parquet, SQLite & notifier tests
```

---

## Installation & Clean Clone (Cold-Start) Setup

Python `3.11+` is recommended.

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Obtain Large Files Excluded from GitHub (> 100 MB)

GitHub enforces a strict `100 MB` per-file limit, so two large files are not tracked in the remote repository:
- `data/raw/games.csv` (`~510 MiB`) — Download the [**Steam Games Dataset**](https://www.kaggle.com/datasets/fronkongames/steam-games-dataset) (`games.csv`) from Kaggle (`fronkongames/steam-games-dataset` or equivalent Steam catalog export with the 46 SteamSpy/Store columns) and place it at `data/raw/games.csv`.
  *(Note: `data/raw/hltb_dataset.csv
