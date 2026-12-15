"""Indie Game Pricing & Genre Saturation Decision Support System — Streamlit Web App.

4-Tab + Single-Page Pipeline Flow Architecture:
1. Raw Data
2. Cleaning & Quarantine
3. SQLite & Parquet
4. Developer Decision Dashboard (5 Charts + Dynamic Insights + Pricing Engine + Live ntfy.sh)
"""

from __future__ import annotations

import json
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.analytics.business_rules import recommend_indie_pricing
from src.analytics.parquet_reader import (
    benchmark_csv_vs_parquet,
    get_filter_options,
    read_genre_saturation,
    read_indie_distribution_stats,
    read_monthly_release_trend,
    read_price_vs_playtime,
    read_promised_vs_actual_playtime,
)
from src.notifications.notifier import evaluate_and_send_alert, fetch_alert_history
from src.pipeline.cleaner import DEFAULT_HLTB_PATH, DEFAULT_STEAM_PATH
from src.pipeline.storage import DEFAULT_DB_PATH, DEFAULT_META_PATH, DEFAULT_PARQUET_PATH

st.set_page_config(
    page_title="Indie Game Decision Support System",
    page_icon="🎮",
    layout="wide",
    initial_sidebar_state="collapsed",
)

st.markdown(
    """
    <style>
    .block-container { padding-top: 1.4rem; padding-bottom: 2rem; }
    div[data-testid="stMetric"] {
        background-color: rgba(128, 128, 128, 0.08);
        border: 1px solid rgba(128, 128, 128, 0.18);
        border-radius: 10px;
        padding: 12px 16px;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

READ_ONLY_FORBIDDEN = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|REPLACE|ATTACH|DETACH|VACUUM|REINDEX|PRAGMA\s+\w+\s*=)\b",
    re.IGNORECASE,
)


@st.cache_data(show_spinner=False)
def load_pipeline_meta() -> dict[str, Any]:
    if not DEFAULT_META_PATH.exists():
        return {}
    return json.loads(DEFAULT_META_PATH.read_text(encoding="utf-8"))


@st.cache_data(show_spinner=False)
def load_raw_preview(path_str: str, encoding: str = "utf-8", nrows: int = 50) -> pd.DataFrame:
    return pd.read_csv(path_str, nrows=nrows, encoding=encoding, low_memory=False)


@st.cache_data(show_spinner=False)
def load_sqlite_table(table_name: str, limit: int | None = None) -> pd.DataFrame:
    allowed = {"games", "game_genres", "quarantine_records", "cleaning_audit_log", "alert_history"}
    if table_name not in allowed:
        raise ValueError(f"Disallowed table name: {table_name}")
    query = f"SELECT * FROM {table_name}"
    if limit is not None:
        query += f" LIMIT {int(limit)}"
    with sqlite3.connect(f"file:{DEFAULT_DB_PATH}?mode=ro", uri=True) as conn:
        return pd.read_sql_query(query, conn)


@st.cache_data(show_spinner=False)
def load_quarantine_summary() -> pd.DataFrame:
    sql = """
        SELECT source_dataset, quarantine_step, quarantine_reason, COUNT(*) AS row_count
        FROM quarantine_records
        GROUP BY source_dataset, quarantine_step, quarantine_reason
        ORDER BY row_count DESC
    """
    with sqlite3.connect(f"file:{DEFAULT_DB_PATH}?mode=ro", uri=True) as conn:
        return pd.read_sql_query(sql, conn)


@st.cache_data(show_spinner=False)
def load_filter_opts() -> dict[str, list[str]]:
    return get_filter_options(DEFAULT_PARQUET_PATH)


def execute_readonly_sql(query: str) -> pd.DataFrame:
    cleaned = query.strip().rstrip(";").strip()
    if not cleaned:
        raise ValueError("Query cannot be empty.")
    first_kw = cleaned.split()[0].upper()
    if first_kw not in {"SELECT", "WITH", "PRAGMA", "EXPLAIN"}:
        raise ValueError("Security rule: Only read-only queries (SELECT / WITH / PRAGMA / EXPLAIN) are allowed.")
    if READ_ONLY_FORBIDDEN.search(cleaned):
        raise ValueError("Security rule: Data-modifying SQL statements are blocked.")
    with sqlite3.connect(f"file:{DEFAULT_DB_PATH}?mode=ro", uri=True) as conn:
        return pd.read_sql_query(cleaned, conn)


def style_ax(ax: plt.Axes) -> None:
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.grid(axis="x", linestyle="--", alpha=0.25)


# =============================================================================
# STAGE RENDERERS (Reusable in BOTH 4-Tab View & Single-Page Pipeline Flow)
# =============================================================================
def render_stage_1_raw(meta: dict[str, Any], rs: dict[str, Any]) -> None:
    st.subheader("1️⃣ Raw Dataset Overview & Memory Bloat Diagnostics")

    c1, c2, c3, c4 = st.columns(4)
    steam_mb = rs.get("steam_file_bytes", 0) / (1024**2)
    hltb_mb = rs.get("hltb_file_bytes", 0) / (1024**2)
    pq_mb = meta.get("parquet_file_bytes", 0) / (1024**2)
    c1.metric("Steam CSV (games.csv)", f"{steam_mb:.2f} MiB", f"{rs.get('raw_steam_rows', 0):,} rows × {rs.get('raw_steam_cols', 46)} cols")
    c2.metric("HLTB CSV (hltb_dataset.csv)", f"{hltb_mb:.2f} MiB", f"{rs.get('raw_hltb_rows', 0):,} rows × {rs.get('raw_hltb_cols', 28)} cols")
    c3.metric("Raw Steam RAM Footprint", f"{rs.get('raw_steam_mem_mb', 0):.1f} MiB", "About the game + Screenshots > 67%")
    c4.metric("Clean Parquet Size", f"{pq_mb:.2f} MiB", f"{(1 - pq_mb / max(steam_mb, 0.1)) * 100:.1f}% disk reduction")

    st.markdown("#### Key Real-World Data Quality Issues Detected")
    k1, k2, k3, k4 = st.columns(4)
    k1.info("**Non-Game Steam Entries**\n\n`10,377` rows (8,141 Playtests, 656 Prologues, 1,189 software/video) moved to quarantine.")
    k2.warning("**True Zero vs. Missing (NaN) Trap**\n\n`140,695` Metacritic=0 and `120,393` Steam Playtime=0 sentinels converted to `NaN`.")
    k3.error("**Discount & List Price Distortion**\n\n`37,961` discounted games missing `Initial price` reconstructed vectorially; `2,223` discount conflicts resolved.")
    k4.info("**HLTB Date & Collision Dirtiness**\n\n`15,566` corrupt `-00` dates, `11,168` non-game types, and a `+3,649` merge row explosion prevented.")

    col_bloat, col_info = st.columns([1.2, 1])
    with col_bloat:
        raw_ram_val = float(rs.get("raw_steam_mem_mb", 545.72))
        clean_ram_val = float(rs.get("clean_mem_mb", 100.75))
        bloat_ram_val = max(raw_ram_val - clean_ram_val, 0.0)
        st.markdown(f"##### Steam Raw RAM vs. Clean RAM ({raw_ram_val:.1f} MiB -> {clean_ram_val:.1f} MiB)")
        fig_b, ax_b = plt.subplots(figsize=(7, 3.2))
        bloat_labels = [
            "Raw Steam CSV (46 cols)",
            "Pruned Text/URL Bloat",
            "Clean + Merged Table",
        ]
        bloat_vals = [raw_ram_val, bloat_ram_val, clean_ram_val]
        bloat_colors = ["#ef4444", "#f59e0b", "#10b981"]
        bars = ax_b.barh(bloat_labels[::-1], bloat_vals[::-1], color=bloat_colors[::-1])
        ax_b.set_xlabel("RAM Usage (MiB)")
        style_ax(ax_b)
        for bar, val in zip(bars, bloat_vals[::-1]):
            ax_b.text(val + raw_ram_val * 0.02, bar.get_y() + bar.get_height() / 2, f"{val:.1f} MiB", va="center", fontsize=9)
        ax_b.set_xlim(0, raw_ram_val * 1.22)
        fig_b.tight_layout()
        st.pyplot(fig_b)
        plt.close(fig_b)

    with col_info:
        st.markdown("##### Read-Boundary & Engineering Safeguards")
        st.markdown(
            """
            - **ID Type Protection:** `AppID` and HLTB `id` are locked to `dtype="string"` at the CSV boundary and preserved as `TEXT/string` across Parquet and SQLite.
            - **Fake Null Normalization (`na_values`):** Tokens like `-`, `—`, `N/A`, `TBD`, and `None` become `NaN` on read.
            - **UTF-8 BOM Handling:** The leading `\\xef\\xbb\\xbf` byte in `hltb_dataset.csv` is stripped cleanly via `encoding="utf-8-sig"`.
            - **Regex + `.map()` Unit Parsing:** Durations convert to hours and prices to USD; unknown units are never guessed and remain `NaN`.
            """
        )

    st.markdown("#### Raw Dirty Dataset Previews (First 50 Rows)")
    p1, p2 = st.tabs(["games.csv (Steam)", "hltb_dataset.csv (Playtime)"])
    with p1:
        if DEFAULT_STEAM_PATH.exists():
            raw_steam_preview = load_raw_preview(str(DEFAULT_STEAM_PATH), encoding="utf-8", nrows=50)
            st.dataframe(raw_steam_preview, width="stretch", height=320)
        else:
            st.warning(
                "Raw file `data/raw/games.csv` (~510 MiB, excluded from GitHub due to the 100 MB file limit) is not present locally. "
                "Place the Steam Games CSV into `data/raw/games.csv` to preview raw rows or run the full CSV benchmark (see `README.md`)."
            )
    with p2:
        if DEFAULT_HLTB_PATH.exists():
            raw_hltb_preview = load_raw_preview(str(DEFAULT_HLTB_PATH), encoding="utf-8-sig", nrows=50)
            st.dataframe(raw_hltb_preview, width="stretch", height=320)
        else:
            st.warning(
                "Raw file `data/raw/hltb_dataset.csv` is not present locally. "
                "Place the HowLongToBeat CSV into `data/raw/hltb_dataset.csv` to preview raw rows (see `README.md`)."
            )


def render_stage_2_cleaning(rs: dict[str, Any], assertions: dict[str, bool]) -> None:
    st.subheader("2️⃣ 18-Step Vectorized Cleaning Audit Log & Quarantine Accounting")

    all_passed = all(assertions.values()) if assertions else False
    s_dup = rs.get("steam_duplicate_rows", 0)
    h_dup = rs.get("hltb_duplicate_rows", 0)
    if all_passed:
        st.success(
            f"✅ All row-accounting (`len(raw) == dup + quarantine + clean`) and integrity `assert` checks passed!  |  "
            f"Steam: `{rs.get('raw_steam_rows', 0):,} == {s_dup:,} dup + {rs.get('steam_quarantine_rows', 0):,} quarantine + {rs.get('clean_rows', 0):,} clean`  |  "
            f"HLTB: `{rs.get('raw_hltb_rows', 0):,} == {h_dup:,} dup + {rs.get('hltb_quarantine_rows', 0):,} quarantine + {rs.get('hltb_unique_rows', 0):,} unique`"
        )
    else:
        st.error("❌ One or more `assert` checks failed!")

    a_cols = st.columns(len(assertions) if assertions else 1)
    for col_box, (k, v) in zip(a_cols, assertions.items()):
        col_box.metric(k, "PASS ✅" if v else "FAIL ❌")

    m_both = rs.get("merge_both_count", rs.get("matched_steam_rows", 0))
    m_left = rs.get("merge_left_only_count", rs.get("clean_rows", 0) - m_both)
    st.info(
        f"**Table Merge (`merge(..., how='left', indicator=True)`):** "
        f"`both` (Matched) = **{m_both:,}** ({(m_both / max(rs.get('clean_rows', 1), 1) * 100):.2f}%) | "
        f"`left_only` (Unmatched Steam titles preserved) = **{m_left:,}** ({(m_left / max(rs.get('clean_rows', 1), 1) * 100):.2f}%)"
    )

    st.markdown("#### 18-Step Cleaning Audit Log (`cleaning_audit_log`)")
    audit_df = load_sqlite_table("cleaning_audit_log")
    st.dataframe(
        audit_df[
            [
                "step_no",
                "step_name",
                "dataset",
                "rows_in",
                "rows_out",
                "rows_affected",
                "rows_quarantined",
                "problem",
                "data_nuance",
            ]
        ],
        width="stretch",
        height=390,
    )

    st.markdown("#### Quarantine Reason Distribution (`quarantine_records`)")
    q_sum = load_quarantine_summary()
    fig_q, ax_q = plt.subplots(figsize=(10, 4.4))
    q_plot = q_sum.head(14).iloc[::-1]
    labels_q = q_plot["source_dataset"] + " | " + q_plot["quarantine_reason"]
    colors_q = ["#ef4444" if s == "steam" else "#6366f1" for s in q_plot["source_dataset"]]
    bars_q = ax_q.barh(labels_q, q_plot["row_count"], color=colors_q)
    ax_q.set_xlabel("Quarantined Row Count")
    ax_q.set_title("Quarantine Distribution by Source & Reason (Red: Steam, Purple: HLTB)")
    style_ax(ax_q)
    max_q = int(q_plot["row_count"].max()) if not q_plot.empty else 1
    for bar, val in zip(bars_q, q_plot["row_count"]):
        ax_q.text(val + max_q * 0.01, bar.get_y() + bar.get_height() / 2, f"{int(val):,}", va="center", fontsize=9)
    ax_q.set_xlim(0, max_q * 1.15)
    fig_q.tight_layout()
    st.pyplot(fig_q)
    plt.close(fig_q)

    st.markdown("#### Filterable Quarantine Explorer")
    qf1, qf2, qf3 = st.columns([1, 1.5, 1.5])
    sel_src = qf1.selectbox("Source Dataset", ["All", "steam", "hltb"], key="q_src_sel")
    reasons_available = ["All"] + sorted(q_sum["quarantine_reason"].unique().tolist())
    sel_reason = qf2.selectbox("Quarantine Reason", reasons_available, key="q_reason_sel")
    search_q = qf3.text_input("Search Game Title", placeholder="e.g., Playtest, Demo, Monopoly...", key="q_search_inp")

    where_clauses = []
    params: list[Any] = []
    if sel_src != "All":
        where_clauses.append("source_dataset = ?")
        params.append(sel_src)
    if sel_reason != "All":
        where_clauses.append("quarantine_reason = ?")
        params.append(sel_reason)
    if search_q.strip():
        where_clauses.append("LOWER(raw_name) LIKE ?")
        params.append(f"%{search_q.strip().lower()}%")

    where_sql = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""
    with sqlite3.connect(f"file:{DEFAULT_DB_PATH}?mode=ro", uri=True) as conn:
        q_total_filtered = int(conn.execute(f"SELECT COUNT(*) FROM quarantine_records {where_sql}", params).fetchone()[0])
        q_sample = pd.read_sql_query(
            f"SELECT source_dataset, record_id, raw_name, genres, price, hltb_type, quarantine_step, quarantine_reason "
            f"FROM quarantine_records {where_sql} LIMIT 300",
            conn,
            params=params,
        )
    st.caption(f"Total matching quarantined records: **{q_total_filtered:,}** (displaying first {len(q_sample)} rows)")
    st.dataframe(q_sample, width="stretch", height=300)


def render_stage_3_storage(table_counts: dict[str, int]) -> None:
    st.subheader("3️⃣ SQLite Relational Warehouse & Selective Parquet Performance Panel")

    t_cols = st.columns(5)
    for box, tname in zip(t_cols, ["games", "game_genres", "quarantine_records", "cleaning_audit_log", "alert_history"]):
        box.metric(f"SQLite: {tname}", f"{table_counts.get(tname, 0):,} rows")

    st.markdown("#### 1. SQLite Table Explorer & Read-Only SQL Console")
    col_tbl, col_sql = st.columns([1, 1.4])
    with col_tbl:
        chosen_table = st.selectbox(
            "Select Table",
            ["games", "game_genres", "quarantine_records", "cleaning_audit_log", "alert_history"],
            key="sql_tbl_sel",
        )
        preview_limit = st.slider("Preview row limit", 10, 200, 50, step=10, key="sql_lim_slider")
        tbl_df = load_sqlite_table(chosen_table, limit=preview_limit)
        st.dataframe(tbl_df, width="stretch", height=320)

    with col_sql:
        presets = {
            "Indie Genre Success Rates (game_genres)": (
                "SELECT genre,\n"
                "       COUNT(*) AS total_indie,\n"
                "       SUM(is_hit_game) AS hit_games,\n"
                "       ROUND(100.0 * SUM(is_hit_game) / COUNT(*), 2) AS success_rate_pct,\n"
                "       ROUND(AVG(base_price), 2) AS avg_base_price\n"
                "FROM game_genres\n"
                "WHERE is_indie = 1 AND is_canonical_edition = 1 AND genre != 'Indie'\n"
                "GROUP BY genre\n"
                "HAVING COUNT(*) >= 100\n"
                "ORDER BY success_rate_pct DESC\n"
                "LIMIT 15"
            ),
            "Reconstructed List Price Examples": (
                "SELECT app_id, name, price AS discounted_price, effective_discount, base_price, price_band\n"
                "FROM games\n"
                "WHERE is_price_reconstructed = 1\n"
                "ORDER BY effective_discount DESC, total_reviews DESC\n"
                "LIMIT 20"
            ),
            "Best Dollar-Per-Hour Indie Games (polled >= 10)": (
                "SELECT app_id, name, base_price, ROUND(hltb_main_story, 1) AS main_story_h,\n"
                "       ROUND(price_per_hour, 2) AS usd_per_hour, total_reviews, ROUND(positive_ratio, 1) AS pos_pct\n"
                "FROM games\n"
                "WHERE is_indie = 1 AND base_price >= 5 AND hltb_main_story_polled >= 10 AND is_endless_or_mmo_outlier = 0\n"
                "ORDER BY price_per_hour ASC\n"
                "LIMIT 20"
            ),
            "SQLite Table Schema (PRAGMA table_info)": "PRAGMA table_info(games)",
        }
        sel_preset = st.selectbox("Choose Preset Read-Only SQL Query", list(presets.keys()), key="sql_preset_sel")
        sql_input = st.text_area("Read-Only SQL Query (`SELECT / WITH / PRAGMA`)", value=presets[sel_preset], height=145, key="sql_area")
        if st.button("Run Query (Read-Only)", type="primary", key="sql_run_btn"):
            try:
                res_sql = execute_readonly_sql(sql_input)
                st.success(f"Query succeeded — {len(res_sql):,} rows returned.")
                st.dataframe(res_sql, width="stretch", height=220)
            except Exception as exc:
                st.error(f"SQL Error: {exc}")

    st.divider()
    st.markdown("#### 2. Live Parquet Bonus Benchmark (`parquet_reader.py`: Raw CSV vs. Full Parquet vs. Selective Parquet)")
    st.caption(
        "Measure real-time PyArrow column pruning (`columns=[...]`) and predicate pushdown (`filters=[...]`) latency and RAM savings."
    )

    if st.button("⚡ Run Live CSV vs. Selective Parquet Benchmark", type="primary", key="bench_run_btn"):
        if not DEFAULT_STEAM_PATH.exists():
            st.warning(
                "Raw file `data/raw/games.csv` is not present locally (~510 MiB, excluded from GitHub). "
                "Place `games.csv` into `data/raw/` to run the live Raw CSV vs. Parquet benchmark (see `README.md`)."
            )
        else:
            with st.spinner("Benchmarking 510 MiB Raw CSV, Full Parquet, and Selective Parquet..."):
                st.session_state["bench_df"] = benchmark_csv_vs_parquet(DEFAULT_STEAM_PATH, DEFAULT_PARQUET_PATH)

    if "bench_df" in st.session_state:
        bdf = st.session_state["bench_df"]
        st.dataframe(bdf, width="stretch")
        fb1, fb2 = st.columns(2)
        with fb1:
            fig_t, ax_t = plt.subplots(figsize=(6, 3.2))
            bars_t = ax_t.barh(bdf["mode"][::-1], bdf["read_time_ms"][::-1], color=["#10b981", "#3b82f6", "#ef4444"])
            ax_t.set_xlabel("Read Latency (ms)")
            ax_t.set_title("Read Speed Comparison (Lower = Better)")
            style_ax(ax_t)
            mx_t = float(bdf["read_time_ms"].max())
            for b, v in zip(bars_t, bdf["read_time_ms"][::-1]):
                ax_t.text(v + mx_t * 0.02, b.get_y() + b.get_height() / 2, f"{v:.1f} ms", va="center", fontsize=9)
            ax_t.set_xlim(0, mx_t * 1.22)
            fig_t.tight_layout()
            st.pyplot(fig_t)
            plt.close(fig_t)
        with fb2:
            fig_m, ax_m = plt.subplots(figsize=(6, 3.2))
            bars_m = ax_m.barh(bdf["mode"][::-1], bdf["memory_mb"][::-1], color=["#10b981", "#3b82f6", "#ef4444"])
            ax_m.set_xlabel("RAM Usage (MiB)")
            ax_m.set_title("Memory Footprint Comparison (Lower = Better)")
            style_ax(ax_m)
            mx_m = float(bdf["memory_mb"].max())
            for b, v in zip(bars_m, bdf["memory_mb"][::-1]):
                ax_m.text(v + mx_m * 0.02, b.get_y() + b.get_height() / 2, f"{v:.2f} MiB", va="center", fontsize=9)
            ax_m.set_xlim(0, mx_m * 1.22)
            fig_m.tight_layout()
            st.pyplot(fig_m)
            plt.close(fig_m)
    else:
        st.info("Click the button above to benchmark real read latency (`ms`) and memory usage (`MiB`) across Raw CSV, Full Parquet, and Selective Parquet.")


def render_stage_4_dashboard() -> None:
    st.subheader("4️⃣ Developer Decision Dashboard (Powered by Selective Parquet Reads)")

    opts = load_filter_opts()
    genre_options = ["All Indie Genres"] + [g for g in opts["genres"] if g != "Indie"][:20]
    band_options = opts["price_bands"]

    fc1, fc2, fc3, fc4 = st.columns([1.2, 1.8, 1.0, 1.0])
    selected_genre = fc1.selectbox("Target Indie Sub-Genre", genre_options, index=0, key="dash_genre_sel")
    selected_bands = fc2.multiselect("Price Band Filter (Empty = All)", band_options, default=[], key="dash_band_ms")
    min_polled = fc3.selectbox("HLTB Minimum Votes (polled)", [1, 3, 5, 10], index=1, key="dash_polled_sel")
    exclude_outliers_hex = fc4.checkbox("Exclude Outliers (Hexbin)", value=True, key="dash_out_chk")

    active_bands = selected_bands if selected_bands else None

    # Median vs. Mean KPI strip for Price, Reviews & Owners
    dist_stats = read_indie_distribution_stats(DEFAULT_PARQUET_PATH, genre=selected_genre, price_bands=active_bands)
    dm1, dm2, dm3, dm4 = st.columns(4)
    dm1.metric("Selected Indie Universe", f"{dist_stats['count']:,} games", f"Genre: {selected_genre}")
    dm2.metric(
        "Paid List Price (Median vs. Mean)",
        f"${dist_stats['price_median']:.2f} median",
        f"Mean: ${dist_stats['price_mean']:.2f}",
    )
    dm3.metric(
        "Review Count (Median vs. Mean)",
        f"{dist_stats['reviews_median']:.0f} median",
        f"Mean: {dist_stats['reviews_mean']:,.1f} (outlier skew)",
    )
    dm4.metric(
        "Est. Owners (Median vs. Mean)",
        f"{dist_stats['owners_median']:,.0f} median",
        f"Mean: {dist_stats['owners_mean']:,.0f}",
    )

    # --- CHART 1: Genre Saturation & Success Rate with Explicit Denominators ---
    st.markdown("---")
    st.markdown("### 1. Genre Saturation & Denominator-Labeled Hit Rates (`>= 1,000 reviews & >= 80% positive`)")
    sat_df = read_genre_saturation(
        DEFAULT_PARQUET_PATH,
        price_bands=active_bands,
        canonical_only=True,
        min_games_in_genre=100,
        exclude_indie_tag=True,
    )
    if sat_df.empty:
        st.warning("Not enough genre data available for the selected filters.")
    else:
        top_sat = sat_df.head(14).iloc[::-1]
        fig1, ax1 = plt.subplots(figsize=(11, 5.2))
        colors_1 = ["#10b981" if g == selected_genre else "#3b82f6" for g in top_sat["genre"]]
        bars1 = ax1.barh(top_sat["genre"], top_sat["success_rate_pct"], color=colors_1)
        ax1.set_xlabel("Hit Success Rate (%) — [Hit Games / Total Indie Games]")
        ax1.set_title("Indie Sub-Genre Success Rates with Sample Denominators (>= 100 Games)")
        style_ax(ax1)
        max_sr = float(top_sat["success_rate_pct"].max())
        for bar, lbl, val in zip(bars1, top_sat["rate_label"], top_sat["success_rate_pct"]):
            ax1.text(val + max_sr * 0.015, bar.get_y() + bar.get_height() / 2, lbl, va="center", fontsize=9, fontweight="bold")
        ax1.set_xlim(0, max_sr * 1.32)
        fig1.tight_layout()
        st.pyplot(fig1)
        plt.close(fig1)

        best_g = sat_df.iloc[0]
        worst_g = sat_df.iloc[-1]
        st.success(
            f"**💡 Data Story & Developer Takeaway:** Under the active filters, **`{best_g['genre']}`** achieves the highest hit rate "
            f"(**{best_g['rate_label']}**, median list price **${best_g['median_price']:.2f}**), whereas **`{worst_g['genre']}`** records the lowest "
            f"(**{worst_g['rate_label']}**). Reading percentages alongside exact denominators reveals that mechanically deeper sub-genres consistently outperform overcrowded general tags."
        )

    # --- CHART 2: Raw Hit Count vs. Success Rate per 100 Games (2-Panel Comparison) ---
    st.markdown("---")
    st.markdown("### 2. Raw Hit Count vs. Hits per 100 Games (2-Panel Volume Bias Comparison)")
    if not sat_df.empty:
        comp_df = sat_df.sort_values("hit_games", ascending=False).head(12).iloc[::-1]
        fig2, (ax2l, ax2r) = plt.subplots(1, 2, figsize=(12, 5.0), sharey=True)

        bars2l = ax2l.barh(comp_df["genre"], comp_df["hit_games"], color="#f59e0b")
        ax2l.set_title("Raw Hit Game Count (Absolute Volume)")
        ax2l.set_xlabel("Number of Hit Games")
        style_ax(ax2l)
        mx_h = float(comp_df["hit_games"].max())
        for bar, val, tot in zip(bars2l, comp_df["hit_games"], comp_df["total_games"]):
            ax2l.text(val + mx_h * 0.015, bar.get_y() + bar.get_height() / 2, f"{int(val):,} (/{int(tot):,})", va="center", fontsize=8.5)
        ax2l.set_xlim(0, mx_h * 1.32)

        bars2r = ax2r.barh(comp_df["genre"], comp_df["hits_per_100"], color="#10b981")
        ax2r.set_title("Hit Rate per 100 Games (Normalized Odds)")
        ax2r.set_xlabel("Hits per 100 Indie Releases")
        style_ax(ax2r)
        mx_r = float(comp_df["hits_per_100"].max())
        for bar, val in zip(bars2r, comp_df["hits_per_100"]):
            ax2r.text(val + mx_r * 0.02, bar.get_y() + bar.get_height() / 2, f"{val:.2f} / 100", va="center", fontsize=8.5, fontweight="bold")
        ax2r.set_xlim(0, mx_r * 1.28)

        fig2.tight_layout()
        st.pyplot(fig2)
        plt.close(fig2)

        top_raw = comp_df.iloc[-1]
        top_norm = comp_df.sort_values("hits_per_100", ascending=False).iloc[0]
        st.info(
            f"**💡 Data Story & Developer Takeaway:** **`{top_raw['genre']}`** leads in raw hit count (**{int(top_raw['hit_games']):,}** hits), "
            f"yet across `{int(top_raw['total_games']):,}` competing releases its normalized odds are only **{top_raw['hits_per_100']:.2f} per 100 games**. "
            f"By contrast, **`{top_norm['genre']}`** delivers **{top_norm['hits_per_100']:.2f} hits per 100 games**, proving why raw volume alone misleads genre selection."
        )

    # --- CHART 3: Price vs. Playtime (Hexbin vs. Scatter Toggle) ---
    st.markdown("---")
    st.markdown("### 3. Price vs. Playtime (`Hexbin` vs. `Scatter` Overplotting Comparison)")
    hex_df = read_price_vs_playtime(
        DEFAULT_PARQUET_PATH,
        min_polled=min_polled,
        genre=selected_genre,
        price_bands=active_bands,
        max_price=60.0 if exclude_outliers_hex else 250.0,
        max_hours=80.0 if exclude_outliers_hex else 300.0,
        exclude_outliers=exclude_outliers_hex,
    )
    h_ctrl1, h_ctrl2 = st.columns([1.4, 2.0])
    plot_mode = h_ctrl1.radio(
        "View Mode",
        ["Hexbin (gridsize=20, mincnt=1)", "Scatter (Overplotting)", "Side-by-Side Comparison"],
        horizontal=True,
        key="hex_mode_radio",
    )
    h_ctrl2.info(
        f"Paid Indie games loaded via Selective Parquet: **{len(hex_df):,}** "
        f"(Genre: `{selected_genre}`, `polled >= {min_polled}`). "
        f"Median Price: **${hex_df['base_price'].median():.2f}** | Median Main Story: **{hex_df['hltb_main_story'].median():.1f} hrs** | "
        f"Median $/Hr: **${hex_df['price_per_hour'].median():.2f}**"
        if not hex_df.empty
        else "No matching paid Indie games found for the selected filters."
    )

    if not hex_df.empty:
        x_hrs = hex_df["hltb_main_story"].to_numpy()
        y_prc = hex_df["base_price"].to_numpy()

        if plot_mode == "Side-by-Side Comparison":
            fig3, (ax3a, ax3b) = plt.subplots(1, 2, figsize=(12.5, 4.8), sharey=True)
            hb = ax3a.hexbin(x_hrs, y_prc, gridsize=20, mincnt=1, cmap="viridis")
            fig3.colorbar(hb, ax=ax3a, label="Game Density")
            ax3a.set_title("Hexbin (gridsize=20, mincnt=1) — Clear Density")
            ax3a.set_xlabel("HLTB Main Story Duration (Hours)")
            ax3a.set_ylabel("List Price ($ base_price)")
            ax3a.grid(True, linestyle="--", alpha=0.2)

            ax3b.scatter(x_hrs, y_prc, alpha=0.35, s=14, color="#3b82f6", edgecolors="none")
            ax3b.set_title("Standard Scatter — Overplotting Clutter")
            ax3b.set_xlabel("HLTB Main Story Duration (Hours)")
            ax3b.grid(True, linestyle="--", alpha=0.2)
            fig3.tight_layout()
            st.pyplot(fig3)
            plt.close(fig3)
        else:
            fig3, ax3 = plt.subplots(figsize=(10.5, 4.8))
            if plot_mode.startswith("Hexbin"):
                hb = ax3.hexbin(x_hrs, y_prc, gridsize=20, mincnt=1, cmap="viridis")
                fig3.colorbar(hb, ax=ax3, label="Games per Bin")
                ax3.set_title(f"Price vs. Main Story Duration — Hexbin Density Map (n={len(hex_df):,})")
            else:
                ax3.scatter(x_hrs, y_prc, alpha=0.30, s=16, color="#2563eb", edgecolors="none")
                ax3.set_title(f"Price vs. Main Story Duration — Scatter View / Overplotting (n={len(hex_df):,})")
            ax3.axvline(float(np.median(x_hrs)), color="#ef4444", linestyle="--", linewidth=1.3, label=f"Median Duration ({np.median(x_hrs):.1f}h)")
            ax3.axhline(float(np.median(y_prc)), color="#f59e0b", linestyle="--", linewidth=1.3, label=f"Median Price (${np.median(y_prc):.2f})")
            ax3.set_xlabel("HLTB Main Story Duration (Hours)")
            ax3.set_ylabel("List Price ($ base_price)")
            ax3.legend(loc="upper right")
            ax3.grid(True, linestyle="--", alpha=0.2)
            fig3.tight_layout()
            st.pyplot(fig3)
            plt.close(fig3)

        med_p = float(np.median(y_prc))
        med_h = float(np.median(x_hrs))
        p75_p = float(np.percentile(y_prc, 75))
        st.success(
            f"**💡 Data Story & Developer Takeaway:** The Hexbin density core shows most paid Indie games cluster around "
            f"**{med_h:.1f} hours** of main story content and **${med_p:.2f}–${p75_p:.2f}** in list price. "
            f"Anchoring launch pricing near the **${med_p:.2f}** median (~**${hex_df['price_per_hour'].median():.2f}/hour**) maximizes conversion, while stepping into higher tiers requires stronger replayability or content depth."
        )

    # --- CHART 4: Promised (HLTB) vs. Actual (Steam) Playtime — Median vs. Mean ---
    st.markdown("---")
    st.markdown("### 4. Promised Playtime (HLTB) vs. Actual Playtime (Steam) — `Median` vs. `Mean`")
    show_clean_pva = st.checkbox(
        "Exclude MMO/Idle & Steam Bot Outliers (Unchecked reveals how extreme outliers inflate the Mean)",
        value=False,
        key="pva_clean_chk",
    )
    pva_df = read_promised_vs_actual_playtime(
        DEFAULT_PARQUET_PATH,
        min_polled=min_polled,
        genre=selected_genre,
        price_bands=active_bands,
        exclude_outliers=show_clean_pva,
    )
    if pva_df.empty:
        st.warning("No games have both HLTB and Steam playtime records under the selected filters.")
    else:
        fig4, (ax4a, ax4b) = plt.subplots(1, 2, figsize=(12.5, 4.6))
        x_idx = np.arange(len(pva_df))
        w = 0.36

        ax4a.bar(x_idx - w / 2, pva_df["hltb_median"], width=w, label="HLTB Median (Promised)", color="#10b981")
        ax4a.bar(x_idx + w / 2, pva_df["steam_median"], width=w, label="Steam Median (Actual)", color="#3b82f6")
        ax4a.set_xticks(x_idx)
        ax4a.set_xticklabels(pva_df["price_band"], rotation=25, ha="right", fontsize=8.5)
        ax4a.set_ylabel("Hours")
        ax4a.set_title("MEDIAN Comparison (Outlier-Resistant)")
        ax4a.legend()
        ax4a.grid(axis="y", linestyle="--", alpha=0.25)

        ax4b.bar(x_idx - w / 2, pva_df["hltb_mean"], width=w, label="HLTB Mean", color="#f59e0b")
        ax4b.bar(x_idx + w / 2, pva_df["steam_mean"], width=w, label="Steam Mean", color="#ef4444")
        ax4b.set_xticks(x_idx)
        ax4b.set_xticklabels(pva_df["price_band"], rotation=25, ha="right", fontsize=8.5)
        ax4b.set_ylabel("Hours")
        ax4b.set_title("MEAN Comparison (MMO/Idle/Bot Inflation)")
        ax4b.legend()
        ax4b.grid(axis="y", linestyle="--", alpha=0.25)

        fig4.tight_layout()
        st.pyplot(fig4)
        plt.close(fig4)
        st.dataframe(pva_df.round(2), width="stretch")

        avg_med_gap = float((pva_df["steam_mean"] / pva_df["steam_median"].replace(0, np.nan)).median())
        st.warning(
            f"**💡 Data Story & Developer Takeaway:** Steam **mean** playtime is roughly **{avg_med_gap:.1f}x higher than the median** "
            f"due to idling bots and endless titles. Always benchmark duration and pricing targets on **medians**, not means; "
            f"moreover, actual Steam median playtime trails HLTB completion time across most tiers, proving that early-game pacing in the first 2–5 hours drives player retention and reviews."
        )

    # --- CHART 5: Unbroken Monthly Indie Release Trend (resample("ME")) ---
    st.markdown("---")
    st.markdown("### 5. Monthly Indie Release Trend (`resample('ME')` — Unbroken Time Series)")
    trend_df = read_monthly_release_trend(
        DEFAULT_PARQUET_PATH,
        genre=selected_genre,
        price_bands=active_bands,
        start_year=2010,
    )
    if trend_df.empty:
        st.warning("No monthly release data available for the selected filters.")
    else:
        zero_months = int((trend_df["release_count"] == 0).sum())
        fig5, ax5 = plt.subplots(figsize=(11.5, 4.2))
        ax5.plot(trend_df["month"], trend_df["release_count"], color="#6366f1", linewidth=1.8, label="Monthly Indie Releases")
        ax5.fill_between(trend_df["month"], trend_df["release_count"], alpha=0.18, color="#6366f1")
        ax5.set_title(
            f"Monthly Indie Game Release Trend ({selected_genre}) — {len(trend_df)} Months | Zero-Release Months: {zero_months}"
        )
        ax5.set_xlabel("Release Month (resample('ME'))")
        ax5.set_ylabel("Published Games")
        ax5.grid(True, linestyle="--", alpha=0.25)
        ax5.legend(loc="upper left")
        fig5.tight_layout()
        st.pyplot(fig5)
        plt.close(fig5)

        peak_row = trend_df.loc[trend_df["release_count"].idxmax()]
        last12_avg = float(trend_df["release_count"].tail(12).mean())
        prev12_avg = float(trend_df["release_count"].iloc[-24:-12].mean()) if len(trend_df) >= 24 else last12_avg
        growth_12m = ((last12_avg - prev12_avg) / max(prev12_avg, 1.0)) * 100.0
        st.info(
            f"**💡 Data Story & Developer Takeaway:** Over the past 12 months, `{selected_genre}` averaged **{last12_avg:,.0f} Indie releases/month** "
            f"(**{growth_12m:+.1f}%** vs. the prior 12 months; peak month `{peak_row['month'].strftime('%Y-%m')}` with **{int(peak_row['release_count']):,}** games). "
            f"This unbroken series highlights intensifying store congestion, making pre-launch wishlist acquisition and niche differentiation essential."
        )

    # --- SMART PRICING ENGINE (business_rules.py) ---
    st.markdown("---")
    st.markdown("### 💰 Smart Indie Pricing Recommender (`business_rules.py`)")
    pr1, pr2 = st.columns([1.2, 1.2])
    pricing_genre_choices = [g for g in opts["genres"] if g != "Indie"][:20]
    p_def_idx = pricing_genre_choices.index(selected_genre) if selected_genre in pricing_genre_choices else 0
    pricing_genre = pr1.selectbox("Sub-Genre to Price", pricing_genre_choices, index=p_def_idx, key="biz_price_genre")
    target_hours_inp = pr2.number_input("Planned Main Story Duration (Hours)", min_value=0.5, max_value=120.0, value=8.0, step=0.5, key="biz_price_hours")
    try:
        rec = recommend_indie_pricing(
            genre=pricing_genre,
            target_hours=float(target_hours_inp),
            min_polled=int(min_polled),
            parquet_path=DEFAULT_PARQUET_PATH,
        )
        rc1, rc2, rc3, rc4 = st.columns(4)
        rc1.metric("Recommended List Price", f"${rec['recommended_price_usd']:.2f}", f"Expected: ${rec['expected_usd_per_hour']:.2f}/hr")
        rc2.metric("Peer Median Price", f"${rec['peer_median_price']:.2f}", f"IQR: ${rec['peer_iqr_low']:.2f}–${rec['peer_iqr_high']:.2f}")
        rc3.metric("Peer Sample Size", f"{rec['peer_count']:,} games", rec["cohort_hour_range"])
        rc4.metric("Value Positioning", rec["value_verdict"].split("(")[0].strip(), f"Peer median: ${rec['peer_median_usd_per_hour']:.2f}/hr")
    except (ValueError, FileNotFoundError, PermissionError) as exc:
        st.warning(f"Unable to compute pricing recommendation: {exc}")

    # --- LIVE ntfy.sh NOTIFICATION PANEL ---
    st.markdown("---")
    st.markdown("### 🔔 Live `ntfy.sh` Competitor & Saturation Alert Panel")
    st.caption(
        "Evaluates high-satisfaction competitors (`>= 85%` positive & `>= 500` reviews) and saturation thresholds for the selected Indie genre, "
        "POSTs an alert to `https://ntfy.sh/<topic>`, and logs the result to SQLite `alert_history`."
    )
    nc1, nc2, nc3 = st.columns([1.4, 1.2, 1.2])
    ntfy_topic = nc1.text_input("ntfy.sh Topic Name", value="indie-decision-support-demo", key="ntfy_topic_inp")
    alert_genre_choices = [g for g in opts["genres"] if g != "Indie"][:20]
    default_idx = alert_genre_choices.index(selected_genre) if selected_genre in alert_genre_choices else 0
    alert_genre = nc2.selectbox("Alert Genre", alert_genre_choices, index=default_idx, key="ntfy_genre_sel")
    sat_threshold = nc3.number_input("Saturation Threshold (Total Indie Games)", min_value=100, max_value=100000, value=5000, step=500, key="ntfy_thresh_num")

    if st.button("🚀 Send Live ntfy.sh Test Alert", type="primary", key="ntfy_send_btn"):
        with st.spinner(f"Sending push notification to https://ntfy.sh/{ntfy_topic}..."):
            alert_res = evaluate_and_send_alert(
                topic=ntfy_topic,
                genre=alert_genre,
                saturation_threshold=int(sat_threshold),
                parquet_path=DEFAULT_PARQUET_PATH,
                db_path=DEFAULT_DB_PATH,
            )
        if alert_res["success"]:
            st.success(
                f"✅ Alert sent! HTTP `{alert_res['status_code']}` | Trigger: `{alert_res['trigger_type']}` | "
                f"SQLite `alert_history` ID: `{alert_res['alert_id']}`"
            )
        else:
            st.warning(
                f"⚠️ Alert logged to SQLite `alert_history` (ID: `{alert_res['alert_id']}`), "
                f"but HTTP delivery failed: `{alert_res['response_text']}`"
            )
        st.code(alert_res["message"], language="text")

    st.markdown("##### Recent Alert History (`SQLite: alert_history`)")
    hist_df = fetch_alert_history(DEFAULT_DB_PATH, limit=20)
    if hist_df.empty:
        st.caption("No alerts sent yet. Click the button above to send your first live test notification.")
    else:
        st.dataframe(hist_df, width="stretch", height=220)


# =============================================================================
# HEADER & PIPELINE FLOW STRIP
# =============================================================================
hdr_l, hdr_r = st.columns([3.2, 1.2])
with hdr_l:
    st.title("🎮 Indie Game Pricing & Genre Saturation Decision Support System")
    st.caption(
        "Zero-Loop Vectorized Pandas (18 Steps) • Read-Boundary Protection (string ID + na_values) • Full Quarantine Accounting • Selective Parquet • SQLite • ntfy.sh"
    )
with hdr_r:
    st.markdown("<div style='height:18px'></div>", unsafe_allow_html=True)
    single_page_mode = st.toggle(
        "📜 Single-Page Pipeline Flow",
        value=False,
        help="Displays all 4 pipeline stages sequentially on a single continuous page (Pipeline Web Page presentation mode).",
    )

# Cold-Start Guard: handle missing processed artifacts cleanly with zero tracebacks
missing_artifacts = [
    str(p.relative_to(PROJECT_ROOT))
    for p in (DEFAULT_PARQUET_PATH, DEFAULT_DB_PATH)
    if not p.exists()
]
if missing_artifacts:
    st.error(
        f"Processed data artifact(s) missing: `{', '.join(missing_artifacts)}` "
        "(`indie_games.db` exceeds GitHub's 100 MB limit and is generated locally)."
    )
    st.info(
        "**Clean Clone Setup Instructions:**\n"
        "1. Download the raw Steam Games CSV (`games.csv`) and HowLongToBeat CSV (`hltb_dataset.csv`) into `data/raw/` (see `README.md`).\n"
        "2. Run the end-to-end pipeline:\n"
        "```bash\npython src/pipeline/run_pipeline.py\n```\n"
        "3. Refresh this page once `data/processed/indie_games.parquet` and `data/processed/indie_games.db` are created."
    )
    st.stop()

meta = load_pipeline_meta()
rs = meta.get("raw_stats", {})
assertions = meta.get("assertions", {})
table_counts = meta.get("table_counts", {})

# Always-visible compact End-to-End Pipeline Flow banner
st.info(
    f"**🔄 Pipeline Flow:**  "
    f"① Raw CSV (`{rs.get('raw_steam_rows', 0):,}` Steam + `{rs.get('raw_hltb_rows', 0):,}` HLTB)  ➜  "
    f"② 18-Step Vectorized Cleaning (`{rs.get('total_quarantine_rows', 0):,}` Quarantined, `assert` {'PASS ✅' if all(assertions.values()) else 'FAIL ❌'})  ➜  "
    f"③ Parquet (`{meta.get('parquet_file_bytes', 0) / (1024**2):.1f} MiB`) & SQLite (`5 tables`, `{table_counts.get('games', 0):,}` games)  ➜  "
    f"④ Decision Dashboard (`{rs.get('paid_indie_with_main_story', 0):,}` matched paid Indie games)"
)

if single_page_mode:
    render_stage_1_raw(meta, rs)
    st.divider()
    render_stage_2_cleaning(rs, assertions)
    st.divider()
    render_stage_3_storage(table_counts)
    st.divider()
    render_stage_4_dashboard()
else:
    tab1, tab2, tab3, tab4 = st.tabs(
        [
            "1️⃣ Raw Data",
            "2️⃣ Cleaning & Quarantine",
            "3️⃣ SQLite & Parquet",
            "4️⃣ Developer Decision Dashboard",
        ]
    )
    with tab1:
        render_stage_1_raw(meta, rs)
    with tab2:
        render_stage_2_cleaning(rs, assertions)
    with tab3:
        render_stage_3_storage(table_counts)
    with tab4:
        render_stage_4_dashboard()
