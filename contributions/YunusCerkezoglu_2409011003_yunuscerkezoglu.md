# Contribution Report — Yunus Çerkezoğlu

- **Full Name:** Yunus Çerkezoğlu
- **Student ID:** `2409011003`
- **GitHub Username:** `yunuscerkezoglu`
- **Project Role:** Streamlit Web Dashboard, Statistical Visualization, Pipeline Web Page & Documentation Lead

---

## 1. Owned Modules & Files

- `app.py` — 4-Tab + Single-Page Pipeline Flow Streamlit Web Application and 5 analytical decision charts
- `src/pipeline/report_gen.py` — Automated 18-step `CLEANING_REPORT.md` generator
- `CLEANING_REPORT.md` — Full cleaning audit report with real row counts, assertions, merge breakdown, and code snippets
- `README.md`, `requirements.txt`, `.gitignore` — Complete repository documentation, clean-clone setup guide, and repo hygiene

---

## 2. Technical Contributions & Implemented Operations

1. **Pipeline Web Page Bonus & 4-Tab Architecture (`app.py`):**
   - Built a unified Streamlit interface combining **4 structured tabs** (*Raw Data*, *Cleaning & Quarantine*, *SQLite & Parquet*, *Developer Decision Dashboard*) with a top-bar **"Single-Page Pipeline Flow"** toggle that renders all 4 stages sequentially on a single continuous page for presentations.
   - **Tab 1 (Raw Data):** Safe cold-start-guarded previews of `games.csv` and `hltb_dataset.csv`, file sizes, RAM bloat comparison chart, and real data-quality summary cards.
   - **Tab 2 (Cleaning & Quarantine):** 7 `assert` verification badges, `both`/`left_only` merge summary, 18-step `cleaning_audit_log` viewer, quarantine distribution bar chart, and interactive SQLite quarantine filter.
   - **Tab 3 (SQLite & Parquet):** 5-table explorer, kernel-enforced read-only (`file:...?mode=ro`) SQL console with keyword blocking, and a live **Raw CSV vs. Full Parquet vs. Selective Parquet** latency/RAM benchmark panel.
2. **5 Statistically Rigorous Charts, Dynamic Data Stories & Cold-Start Safety (`app.py`):**
   - **Chart 1 — Denominator-Labeled Genre Saturation:** Horizontal bar chart displaying hit rate (`>= 1,000` reviews & `>= 80%` positive) annotated with exact denominators (e.g., `14.20% (42/295)`).
   - **Chart 2 — 2-Panel Volume Bias Comparison:** Side-by-side raw hit counts vs. normalized hits per 100 Indie releases.
   - **Chart 3 — Price vs. Playtime (`Hexbin` vs. `Scatter`):** `matplotlib` `hexbin(gridsize=20, mincnt=1)` density map with interactive `Scatter` and `Side-by-Side` toggle to demonstrate overplotting resolution across 13,000+ paid Indie titles.
   - **Chart 4 — Promised (HLTB) vs. Actual (Steam) Playtime (`Median` vs. `Mean`):** Grouped bar comparison across price bands with outlier toggle, complemented by a top KPI strip showing Price, Review, and Owner Median vs. Mean.
   - **Chart 5 — Unbroken Monthly Release Trend (`resample("ME")`):** Continuous monthly time series preserving zero-release months explicitly at `0`.
   - Added dynamic data-driven **Data Story & Developer Takeaway** callouts below every chart, integrated the **Smart Indie Pricing Recommender** (`business_rules.py`) and live **`ntfy.sh` Alert Panel** (`notifier.py`), and added graceful cold-start guards when `> 100 MB` files (`games.csv`, `indie_games.db`) are absent locally.
3. **Automated Audit Report & Repository Documentation (`src/pipeline/report_gen.py`, `CLEANING_REPORT.md`, `README.md`, `.gitignore`):**
   - Authored `generate_cleaning_report()` documenting all 18 steps (*What Was the Problem? -> What Would It Break? -> Vectorized Code Snippet -> Actual Rows Affected -> Data Nuance*), row accounting, merge distribution, and Parquet benchmarks.
   - Documented every file and directory in `README.md` alongside clean-clone setup instructions and maintained `.gitignore`.

---

## 3. Testing & Verification Contributions

- Validated `app.py` with Streamlit `AppTest` across both **4-Tab Mode** and **Single-Page Pipeline Mode** with zero runtime exceptions (`exceptions: 0`).
- Verified `CLEANING_REPORT.md` structure and assertion synchronization via `test_processed_artifacts_exist_and_assertions_pass`.
