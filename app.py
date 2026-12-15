"""Indie Oyun Fiyatlandırma ve Tür Doygunluğu Karar Destek Sistemi — Streamlit Web App.

4 Sekmeli + Tek Sayfa Pipeline Akışı Modlu Yapı:
1. Ham Veri (Raw Data)
2. Temizleme & Karantina (Cleaning & Quarantine)
3. Veritabanı & Parquet (SQLite & Parquet)
4. Geliştirici Karar Dashboard'u (Decision Dashboard — 5 Grafik + Veri Hikâyeleri + Canlı ntfy.sh)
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
    page_title="Indie Oyun Karar Destek Sistemi",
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
        raise ValueError(f"İzin verilmeyen tablo: {table_name}")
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
        raise ValueError("Sorgu boş olamaz.")
    first_kw = cleaned.split()[0].upper()
    if first_kw not in {"SELECT", "WITH", "PRAGMA", "EXPLAIN"}:
        raise ValueError("Güvenlik kuralı: Yalnızca salt-okunur (SELECT / WITH / PRAGMA / EXPLAIN) sorgular çalıştırılabilir.")
    if READ_ONLY_FORBIDDEN.search(cleaned):
        raise ValueError("Güvenlik kuralı: Veri değiştiren SQL komutları engellendi.")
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
    st.subheader("1️⃣ Ham Veri Setleri Özeti ve Bellek Şişkinliği Teşhisi")

    c1, c2, c3, c4 = st.columns(4)
    steam_mb = rs.get("steam_file_bytes", 0) / (1024**2)
    hltb_mb = rs.get("hltb_file_bytes", 0) / (1024**2)
    pq_mb = meta.get("parquet_file_bytes", 0) / (1024**2)
    c1.metric("Steam CSV (games.csv)", f"{steam_mb:.2f} MiB", f"{rs.get('raw_steam_rows', 0):,} satır × {rs.get('raw_steam_cols', 46)} sütun")
    c2.metric("HLTB CSV (hltb_dataset.csv)", f"{hltb_mb:.2f} MiB", f"{rs.get('raw_hltb_rows', 0):,} satır × {rs.get('raw_hltb_cols', 28)} sütun")
    c3.metric("Steam Ham RAM Kullanımı", f"{rs.get('raw_steam_mem_mb', 0):.1f} MiB", "About the game + Screenshots = >%67")
    c4.metric("Temiz Parquet Boyutu", f"{pq_mb:.2f} MiB", f"%{(1 - pq_mb / max(steam_mb, 0.1)) * 100:.1f} disk küçülmesi")

    st.markdown("#### Tespit Edilen Başlıca Gerçek Kirlilik Kartları")
    k1, k2, k3, k4 = st.columns(4)
    k1.info("**Oyun Dışı Steam Kaydı**\n\n`10,377` kayıt (8,141 Playtest, 656 Prologue, 1,189 yazılım/video) karantinaya alındı.")
    k2.warning("**Gerçek 0 vs. Eksik (NaN) Tuzağı**\n\n`151,077` Metacritic=0 (%97.2) ve `130,399` Steam Playtime=0 (%83.9) düzeltildi.")
    k3.error("**İndirim & Fiyat Çarpıklığı**\n\n`38,280` indirimli oyunda eksik liste fiyatı vektörel geri kazanıldı; `2,242` indirim çelişkisi çözüldü.")
    k4.info("**HLTB Tarih & Çakışma Kirliliği**\n\n`18,499` bozuk `-00` tarih, `11,168` oyun dışı `type`, tekilleştirmesiz `+3,649` satır patlaması önlendi.")

    col_bloat, col_info = st.columns([1.2, 1])
    with col_bloat:
        raw_ram_val = float(rs.get("raw_steam_mem_mb", 545.72))
        clean_ram_val = float(rs.get("clean_mem_mb", 100.61))
        bloat_ram_val = max(raw_ram_val - clean_ram_val, 0.0)
        st.markdown(f"##### Steam Ham RAM vs. Temiz RAM ({raw_ram_val:.1f} MiB → {clean_ram_val:.1f} MiB)")
        fig_b, ax_b = plt.subplots(figsize=(7, 3.2))
        bloat_labels = [
            "Ham Steam CSV (46 sütun)",
            "Budanan Metin/URL Şişkinliği",
            "Temiz + Birleştirilmiş Tablo",
        ]
        bloat_vals = [raw_ram_val, bloat_ram_val, clean_ram_val]
        bloat_colors = ["#ef4444", "#f59e0b", "#10b981"]
        bars = ax_b.barh(bloat_labels[::-1], bloat_vals[::-1], color=bloat_colors[::-1])
        ax_b.set_xlabel("RAM Kullanımı (MiB)")
        style_ax(ax_b)
        for bar, val in zip(bars, bloat_vals[::-1]):
            ax_b.text(val + raw_ram_val * 0.02, bar.get_y() + bar.get_height() / 2, f"{val:.1f} MiB", va="center", fontsize=9)
        ax_b.set_xlim(0, raw_ram_val * 1.22)
        fig_b.tight_layout()
        st.pyplot(fig_b)
        plt.close(fig_b)

    with col_info:
        st.markdown("##### Okuma Sınırı & Mühendislik Korumaları")
        st.markdown(
            """
            - **ID Koruması:** `AppID` ve HLTB `id` dosya sınırında `dtype="string"` ile okunup Parquet ve SQLite'ta `TEXT/string` olarak korunur.
            - **Sahte Boşluk (`na_values`):** `-`, `—`, `N/A`, `TBD`, `None` gibi sahte boşluklar okuma anında `NaN` yapılır.
            - **UTF-8 BOM:** `hltb_dataset.csv` başındaki `\\xef\\xbb\\xbf` baytı `encoding="utf-8-sig"` ile temizlenir.
            - **Birim & Fiyat Regex+`.map()`:** Süreler saat birimine, fiyatlar USD'ye çevrilir; bilinmeyen birimler tahmin edilmez, `NaN` bırakılır.
            """
        )

    st.markdown("#### Ham Kirli Dosya Önizlemeleri (İlk 50 Satır)")
    p1, p2 = st.tabs(["games.csv (Steam)", "hltb_dataset.csv (Playtime)"])
    with p1:
        raw_steam_preview = load_raw_preview(str(DEFAULT_STEAM_PATH), encoding="utf-8", nrows=50)
        st.dataframe(raw_steam_preview, width="stretch", height=320)
    with p2:
        raw_hltb_preview = load_raw_preview(str(DEFAULT_HLTB_PATH), encoding="utf-8-sig", nrows=50)
        st.dataframe(raw_hltb_preview, width="stretch", height=320)


def render_stage_2_cleaning(rs: dict[str, Any], assertions: dict[str, bool]) -> None:
    st.subheader("2️⃣ 18 Adımlık Vektörel Temizleme Günlüğü ve Karantina Muhasebesi")

    all_passed = all(assertions.values()) if assertions else False
    s_dup = rs.get("steam_duplicate_rows", 0)
    h_dup = rs.get("hltb_duplicate_rows", 0)
    if all_passed:
        st.success(
            f"✅ Tüm satır mutabakatı (`len(raw) == dup + quarantine + clean`) ve `assert` kontrolleri geçti!  |  "
            f"Steam: `{rs.get('raw_steam_rows', 0):,} == {s_dup:,} kopya + {rs.get('steam_quarantine_rows', 0):,} karantina + {rs.get('clean_rows', 0):,} temiz`  |  "
            f"HLTB: `{rs.get('raw_hltb_rows', 0):,} == {h_dup:,} kopya + {rs.get('hltb_quarantine_rows', 0):,} karantina + {rs.get('hltb_unique_rows', 0):,} tekil`"
        )
    else:
        st.error("❌ Bir veya daha fazla `assert` kontrolü başarısız!")

    a_cols = st.columns(len(assertions) if assertions else 1)
    for col_box, (k, v) in zip(a_cols, assertions.items()):
        col_box.metric(k, "PASS ✅" if v else "FAIL ❌")

    m_both = rs.get("merge_both_count", rs.get("matched_steam_rows", 0))
    m_left = rs.get("merge_left_only_count", rs.get("clean_rows", 0) - m_both)
    st.info(
        f"**Tablo Birleştirme (`merge(..., how='left', indicator=True)`):** "
        f"`both` (Eşleşen) = **{m_both:,}** (%{(m_both / max(rs.get('clean_rows', 1), 1) * 100):.2f}) | "
        f"`left_only` (HLTB'de kaydı olmayan, korunan Steam oyunları) = **{m_left:,}** (%{(m_left / max(rs.get('clean_rows', 1), 1) * 100):.2f})"
    )

    st.markdown("#### 18 Adımlık Temizleme Denetim Tablosu (`cleaning_audit_log`)")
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

    st.markdown("#### Karantina Sebepleri Dağılımı (`quarantine_records`)")
    q_sum = load_quarantine_summary()
    fig_q, ax_q = plt.subplots(figsize=(10, 4.4))
    q_plot = q_sum.head(14).iloc[::-1]
    labels_q = q_plot["source_dataset"] + " | " + q_plot["quarantine_reason"]
    colors_q = ["#ef4444" if s == "steam" else "#6366f1" for s in q_plot["source_dataset"]]
    bars_q = ax_q.barh(labels_q, q_plot["row_count"], color=colors_q)
    ax_q.set_xlabel("Karantinaya Alınan Satır Sayısı")
    ax_q.set_title("Kaynak ve Sebebe Göre Karantina Dağılımı (Kırmızı: Steam, Mor: HLTB)")
    style_ax(ax_q)
    max_q = int(q_plot["row_count"].max()) if not q_plot.empty else 1
    for bar, val in zip(bars_q, q_plot["row_count"]):
        ax_q.text(val + max_q * 0.01, bar.get_y() + bar.get_height() / 2, f"{int(val):,}", va="center", fontsize=9)
    ax_q.set_xlim(0, max_q * 1.15)
    fig_q.tight_layout()
    st.pyplot(fig_q)
    plt.close(fig_q)

    st.markdown("#### Filtrelenebilir Karantina Kayıtları Tablosu")
    qf1, qf2, qf3 = st.columns([1, 1.5, 1.5])
    sel_src = qf1.selectbox("Kaynak Veri Seti", ["Tümü", "steam", "hltb"], key="q_src_sel")
    reasons_available = ["Tümü"] + sorted(q_sum["quarantine_reason"].unique().tolist())
    sel_reason = qf2.selectbox("Karantina Sebebi", reasons_available, key="q_reason_sel")
    search_q = qf3.text_input("Oyun Adında Ara", placeholder="Örn. Playtest, Demo, Monopoly...", key="q_search_inp")

    where_clauses = []
    params: list[Any] = []
    if sel_src != "Tümü":
        where_clauses.append("source_dataset = ?")
        params.append(sel_src)
    if sel_reason != "Tümü":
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
    st.caption(f"Filtreye uyan toplam karantina kaydı: **{q_total_filtered:,}** (ilk {len(q_sample)} kayıt gösteriliyor)")
    st.dataframe(q_sample, width="stretch", height=300)


def render_stage_3_storage(table_counts: dict[str, int]) -> None:
    st.subheader("3️⃣ SQLite İlişkisel Veritabanı ve Seçici Parquet Performans Paneli")

    t_cols = st.columns(5)
    for box, tname in zip(t_cols, ["games", "game_genres", "quarantine_records", "cleaning_audit_log", "alert_history"]):
        box.metric(f"SQLite: {tname}", f"{table_counts.get(tname, 0):,} satır")

    st.markdown("#### 1. SQLite Tablo İnceleyici ve Salt-Okunur SQL Sorgu Alanı")
    col_tbl, col_sql = st.columns([1, 1.4])
    with col_tbl:
        chosen_table = st.selectbox(
            "İncelenecek Tablo",
            ["games", "game_genres", "quarantine_records", "cleaning_audit_log", "alert_history"],
            key="sql_tbl_sel",
        )
        preview_limit = st.slider("Önizleme satır limiti", 10, 200, 50, step=10, key="sql_lim_slider")
        tbl_df = load_sqlite_table(chosen_table, limit=preview_limit)
        st.dataframe(tbl_df, width="stretch", height=320)

    with col_sql:
        presets = {
            "Indie Tür Başarı Oranları (game_genres)": (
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
            "Rekonstrükte Edilmiş Liste Fiyatı Örnekleri": (
                "SELECT app_id, name, price AS discounted_price, effective_discount, base_price, price_band\n"
                "FROM games\n"
                "WHERE is_price_reconstructed = 1\n"
                "ORDER BY effective_discount DESC, total_reviews DESC\n"
                "LIMIT 20"
            ),
            "En İyi Dolar/Saat Değerli Indie Oyunlar (polled >= 10)": (
                "SELECT app_id, name, base_price, ROUND(hltb_main_story, 1) AS main_story_h,\n"
                "       ROUND(price_per_hour, 2) AS usd_per_hour, total_reviews, ROUND(positive_ratio, 1) AS pos_pct\n"
                "FROM games\n"
                "WHERE is_indie = 1 AND base_price >= 5 AND hltb_main_story_polled >= 10 AND is_endless_or_mmo_outlier = 0\n"
                "ORDER BY price_per_hour ASC\n"
                "LIMIT 20"
            ),
            "SQLite Tablo Şeması (PRAGMA table_info)": "PRAGMA table_info(games)",
        }
        sel_preset = st.selectbox("Hazır Salt-Okunur SQL Sorgusu Seç", list(presets.keys()), key="sql_preset_sel")
        sql_input = st.text_area("Salt-Okunur SQL Sorgusu (`SELECT / WITH / PRAGMA`)", value=presets[sel_preset], height=145, key="sql_area")
        if st.button("Sorguyu Çalıştır (Salt-Okunur)", type="primary", key="sql_run_btn"):
            try:
                res_sql = execute_readonly_sql(sql_input)
                st.success(f"Sorgu başarıyla çalıştı — {len(res_sql):,} satır döndü.")
                st.dataframe(res_sql, width="stretch", height=220)
            except Exception as exc:
                st.error(f"SQL Hatası: {exc}")

    st.divider()
    st.markdown("#### 2. Canlı Parquet Bonusu Kıyaslaması (`parquet_reader.py`: Ham CSV vs. Tam Parquet vs. Seçici Parquet)")
    st.caption(
        "`pd.read_parquet(path, columns=[...], filters=[...])` ile PyArrow sütun budama (column pruning) ve satır grubu filtreleme (predicate pushdown) kazanımını canlı ölçün."
    )

    if st.button("⚡ Canlı CSV vs. Seçici Parquet Benchmark Çalıştır", type="primary", key="bench_run_btn"):
        with st.spinner("510 MiB ham CSV, Tam Parquet ve Seçici Parquet canlı ölçülüyor..."):
            st.session_state["bench_df"] = benchmark_csv_vs_parquet(DEFAULT_STEAM_PATH, DEFAULT_PARQUET_PATH)

    if "bench_df" in st.session_state:
        bdf = st.session_state["bench_df"]
        st.dataframe(bdf, width="stretch")
        fb1, fb2 = st.columns(2)
        with fb1:
            fig_t, ax_t = plt.subplots(figsize=(6, 3.2))
            bars_t = ax_t.barh(bdf["mode"][::-1], bdf["read_time_ms"][::-1], color=["#10b981", "#3b82f6", "#ef4444"])
            ax_t.set_xlabel("Okuma Süresi (ms)")
            ax_t.set_title("Okuma Hızı Kıyaslaması (Daha Düşük = Daha İyi)")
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
            ax_m.set_xlabel("RAM Kullanımı (MiB)")
            ax_m.set_title("Bellek Tüketimi Kıyaslaması (Daha Düşük = Daha İyi)")
            style_ax(ax_m)
            mx_m = float(bdf["memory_mb"].max())
            for b, v in zip(bars_m, bdf["memory_mb"][::-1]):
                ax_m.text(v + mx_m * 0.02, b.get_y() + b.get_height() / 2, f"{v:.2f} MiB", va="center", fontsize=9)
            ax_m.set_xlim(0, mx_m * 1.22)
            fig_m.tight_layout()
            st.pyplot(fig_m)
            plt.close(fig_m)
    else:
        st.info("Yukarıdaki butona basarak 510 MiB ham CSV ile Seçici Parquet arasındaki gerçek okuma süresi (`ms`) ve bellek (`MiB`) farkını canlı ölçebilirsiniz.")


def render_stage_4_dashboard() -> None:
    st.subheader("4️⃣ Geliştirici Karar Dashboard'u (Tüm Grafikler Seçici Parquet Üzerinden Beslenir)")

    opts = load_filter_opts()
    genre_options = ["Tüm Indie Türleri"] + [g for g in opts["genres"] if g != "Indie"][:20]
    band_options = opts["price_bands"]

    fc1, fc2, fc3, fc4 = st.columns([1.2, 1.8, 1.0, 1.0])
    selected_genre = fc1.selectbox("Hedef Indie Alt Türü", genre_options, index=0, key="dash_genre_sel")
    selected_bands = fc2.multiselect("Fiyat Bandı Filtresi (Boş = Tümü)", band_options, default=[], key="dash_band_ms")
    min_polled = fc3.selectbox("HLTB Minimum Oy (polled)", [1, 3, 5, 10], index=1, key="dash_polled_sel")
    exclude_outliers_hex = fc4.checkbox("Uç Değerleri Hariç Tut (Hexbin)", value=True, key="dash_out_chk")

    active_bands = selected_bands if selected_bands else None

    # Median vs. Mean KPI strip for Price, Reviews & Owners (Statistical Accuracy!)
    dist_stats = read_indie_distribution_stats(DEFAULT_PARQUET_PATH, genre=selected_genre, price_bands=active_bands)
    dm1, dm2, dm3, dm4 = st.columns(4)
    dm1.metric("Seçili Indie Evreni", f"{dist_stats['count']:,} oyun", f"Tür: {selected_genre}")
    dm2.metric(
        "Ücretli Fiyat (Medyan vs. Ort.)",
        f"${dist_stats['price_median']:.2f} medyan",
        f"Ortalama: ${dist_stats['price_mean']:.2f}",
    )
    dm3.metric(
        "İnceleme Sayısı (Medyan vs. Ort.)",
        f"{dist_stats['reviews_median']:.0f} medyan",
        f"Ortalama: {dist_stats['reviews_mean']:,.1f} (uç değer etkisi)",
    )
    dm4.metric(
        "Tahmini Sahiplik (Medyan vs. Ort.)",
        f"{dist_stats['owners_median']:,.0f} medyan",
        f"Ortalama: {dist_stats['owners_mean']:,.0f}",
    )

    # --- CHART 1: Genre Saturation & Success Rate with Explicit Denominators ---
    st.markdown("---")
    st.markdown("### 1. Tür Doygunluğu ve Paydalı Başarı Oranları (`>= 1000 inceleme ve >= %80 olumlu`)")
    sat_df = read_genre_saturation(
        DEFAULT_PARQUET_PATH,
        price_bands=active_bands,
        canonical_only=True,
        min_games_in_genre=100,
        exclude_indie_tag=True,
    )
    if sat_df.empty:
        st.warning("Seçili filtreler için yeterli tür verisi bulunamadı.")
    else:
        top_sat = sat_df.head(14).iloc[::-1]
        fig1, ax1 = plt.subplots(figsize=(11, 5.2))
        colors_1 = ["#10b981" if g == selected_genre else "#3b82f6" for g in top_sat["genre"]]
        bars1 = ax1.barh(top_sat["genre"], top_sat["success_rate_pct"], color=colors_1)
        ax1.set_xlabel("Başarı Oranı (%) — [Başarılı Oyun / Toplam Indie Oyun]")
        ax1.set_title("Indie Alt Türlerinde Paydalı Başarı Oranları (En Az 100 Oyunlu Türler)")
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
            f"**💡 Veri Hikâyesi & Geliştirici Kararı:** Seçili filtrede en yüksek hit başarı oranı **`{best_g['genre']}`** türünde "
            f"(**{best_g['rate_label']}**, medyan liste fiyatı **${best_g['median_price']:.2f}**), en düşük oran ise **`{worst_g['genre']}`** türünde "
            f"(**{worst_g['rate_label']}**). Paydalar birlikte okunduğunda yüksek rekabetli genel türler yerine daha derin mekanikli alt türlere odaklanmak hit şansını belirgin biçimde artırır."
        )

    # --- CHART 2: Raw Hit Count vs. Success Rate per 100 Games (2-Panel Comparison) ---
    st.markdown("---")
    st.markdown("### 2. Ham Sayı vs. 100 Oyun Başına Başarı Oranı (2 Panelli Yanılgı Kıyaslaması)")
    if not sat_df.empty:
        comp_df = sat_df.sort_values("hit_games", ascending=False).head(12).iloc[::-1]
        fig2, (ax2l, ax2r) = plt.subplots(1, 2, figsize=(12, 5.0), sharey=True)

        bars2l = ax2l.barh(comp_df["genre"], comp_df["hit_games"], color="#f59e0b")
        ax2l.set_title("Ham Başarılı Oyun Sayısı (Mutlak Adet)")
        ax2l.set_xlabel("Başarılı Oyun Adedi")
        style_ax(ax2l)
        mx_h = float(comp_df["hit_games"].max())
        for bar, val, tot in zip(bars2l, comp_df["hit_games"], comp_df["total_games"]):
            ax2l.text(val + mx_h * 0.015, bar.get_y() + bar.get_height() / 2, f"{int(val):,} (/{int(tot):,})", va="center", fontsize=8.5)
        ax2l.set_xlim(0, mx_h * 1.32)

        bars2r = ax2r.barh(comp_df["genre"], comp_df["hits_per_100"], color="#10b981")
        ax2r.set_title("100 Oyun Başına Başarı Oranı (Normalize Şans)")
        ax2r.set_xlabel("Her 100 Indie Oyundan Başarılı Olan")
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
            f"**💡 Veri Hikâyesi & Geliştirici Kararı:** Ham hit sayısında **`{top_raw['genre']}`** (**{int(top_raw['hit_games']):,}** hit) "
            f"zirvede görünse de toplam `{int(top_raw['total_games']):,}` oyun içinde şansı **100 oyunda {top_raw['hits_per_100']:.2f}**'dir. "
            f"Buna karşın **`{top_norm['genre']}`** türü **100 oyunda {top_norm['hits_per_100']:.2f}** oranıyla daha az doygun ve daha yüksek başarı olasılıklı bir pazar sunar."
        )

    # --- CHART 3: Price vs. Playtime (Hexbin vs. Scatter Toggle) ---
    st.markdown("---")
    st.markdown("### 3. Fiyat vs. Oynanış Süresi (`Hexbin` vs. `Scatter` Overplotting Kıyaslaması)")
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
        "Görünüm Modu",
        ["Hexbin (gridsize=20, mincnt=1)", "Scatter (Overplotting)", "Yan Yana Kıyasla"],
        horizontal=True,
        key="hex_mode_radio",
    )
    h_ctrl2.info(
        f"Seçici Parquet ile yüklenen ücretli Indie oyun: **{len(hex_df):,}** "
        f"(Tür: `{selected_genre}`, `polled >= {min_polled}`). "
        f"Medyan Fiyat: **${hex_df['base_price'].median():.2f}** | Medyan Süre: **{hex_df['hltb_main_story'].median():.1f} saat** | "
        f"Medyan $/Saat: **${hex_df['price_per_hour'].median():.2f}**"
        if not hex_df.empty
        else "Seçili filtreler için eşleşen ücretli Indie oyun bulunamadı."
    )

    if not hex_df.empty:
        x_hrs = hex_df["hltb_main_story"].to_numpy()
        y_prc = hex_df["base_price"].to_numpy()

        if plot_mode == "Yan Yana Kıyasla":
            fig3, (ax3a, ax3b) = plt.subplots(1, 2, figsize=(12.5, 4.8), sharey=True)
            hb = ax3a.hexbin(x_hrs, y_prc, gridsize=20, mincnt=1, cmap="viridis")
            fig3.colorbar(hb, ax=ax3a, label="Oyun Yoğunluğu")
            ax3a.set_title("Hexbin (gridsize=20, mincnt=1) — Yoğunluk Net")
            ax3a.set_xlabel("HLTB Main Story Süresi (Saat)")
            ax3a.set_ylabel("Liste Fiyatı ($ base_price)")
            ax3a.grid(True, linestyle="--", alpha=0.2)

            ax3b.scatter(x_hrs, y_prc, alpha=0.35, s=14, color="#3b82f6", edgecolors="none")
            ax3b.set_title("Standart Scatter — Overplotting Yığılması")
            ax3b.set_xlabel("HLTB Main Story Süresi (Saat)")
            ax3b.grid(True, linestyle="--", alpha=0.2)
            fig3.tight_layout()
            st.pyplot(fig3)
            plt.close(fig3)
        else:
            fig3, ax3 = plt.subplots(figsize=(10.5, 4.8))
            if plot_mode.startswith("Hexbin"):
                hb = ax3.hexbin(x_hrs, y_prc, gridsize=20, mincnt=1, cmap="viridis")
                fig3.colorbar(hb, ax=ax3, label="Hücredeki Oyun Sayısı")
                ax3.set_title(f"Fiyat vs. Ana Hikaye Süresi — Hexbin Yoğunluk Haritası (n={len(hex_df):,})")
            else:
                ax3.scatter(x_hrs, y_prc, alpha=0.30, s=16, color="#2563eb", edgecolors="none")
                ax3.set_title(f"Fiyat vs. Ana Hikaye Süresi — Scatter Görünümü / Overplotting (n={len(hex_df):,})")
            ax3.axvline(float(np.median(x_hrs)), color="#ef4444", linestyle="--", linewidth=1.3, label=f"Medyan Süre ({np.median(x_hrs):.1f}s)")
            ax3.axhline(float(np.median(y_prc)), color="#f59e0b", linestyle="--", linewidth=1.3, label=f"Medyan Fiyat (${np.median(y_prc):.2f})")
            ax3.set_xlabel("HLTB Main Story Süresi (Saat)")
            ax3.set_ylabel("Liste Fiyatı ($ base_price)")
            ax3.legend(loc="upper right")
            ax3.grid(True, linestyle="--", alpha=0.2)
            fig3.tight_layout()
            st.pyplot(fig3)
            plt.close(fig3)

        med_p = float(np.median(y_prc))
        med_h = float(np.median(x_hrs))
        p75_p = float(np.percentile(y_prc, 75))
        st.success(
            f"**💡 Veri Hikâyesi & Geliştirici Kararı:** Hexbin yoğunluk merkezi, ücretli Indie oyunların büyük kısmının "
            f"**{med_h:.1f} saat** civarında ana hikaye süresi ve **${med_p:.2f}–${p75_p:.2f}** fiyat bandında kümelendiğini gösteriyor. "
            f"Benzer süreli bir oyun için fiyatınızı **${med_p:.2f}** medyanı etrafında (saat başı **~${hex_df['price_per_hour'].median():.2f}**) "
            f"konumlandırmak, üst dilime çıkarken içerik süresi veya tekrar oynanabilirlik desteği eklemek en güvenli fiyatlama stratejisidir."
        )

    # --- CHART 4: Promised (HLTB) vs. Actual (Steam) Playtime — Median vs. Mean ---
    st.markdown("---")
    st.markdown("### 4. Vaat Edilen Süre (HLTB) vs. Gerçek Oynama Süresi (`Median` vs. `Mean`)")
    show_clean_pva = st.checkbox(
        "MMO/Idle & Steam Bot Aykırı Değerlerini Çıkar (Kapalıyken Mean'in Nasıl Şiştiğini Görün)",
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
        st.warning("Seçili filtreler için hem HLTB hem Steam oynama süresi bulunan kayıt yok.")
    else:
        fig4, (ax4a, ax4b) = plt.subplots(1, 2, figsize=(12.5, 4.6))
        x_idx = np.arange(len(pva_df))
        w = 0.36

        ax4a.bar(x_idx - w / 2, pva_df["hltb_median"], width=w, label="HLTB Medyan (Vaat)", color="#10b981")
        ax4a.bar(x_idx + w / 2, pva_df["steam_median"], width=w, label="Steam Medyan (Gerçek)", color="#3b82f6")
        ax4a.set_xticks(x_idx)
        ax4a.set_xticklabels(pva_df["price_band"], rotation=25, ha="right", fontsize=8.5)
        ax4a.set_ylabel("Saat")
        ax4a.set_title("MEDYAN Kıyaslaması (Aykırı Değerlere Dayanıklı)")
        ax4a.legend()
        ax4a.grid(axis="y", linestyle="--", alpha=0.25)

        ax4b.bar(x_idx - w / 2, pva_df["hltb_mean"], width=w, label="HLTB Ortalama (Mean)", color="#f59e0b")
        ax4b.bar(x_idx + w / 2, pva_df["steam_mean"], width=w, label="Steam Ortalama (Mean)", color="#ef4444")
        ax4b.set_xticks(x_idx)
        ax4b.set_xticklabels(pva_df["price_band"], rotation=25, ha="right", fontsize=8.5)
        ax4b.set_ylabel("Saat")
        ax4b.set_title("ORTALAMA (Mean) Kıyaslaması (MMO/Idle/Bot Şişirmesi)")
        ax4b.legend()
        ax4b.grid(axis="y", linestyle="--", alpha=0.25)

        fig4.tight_layout()
        st.pyplot(fig4)
        plt.close(fig4)
        st.dataframe(pva_df.round(2), width="stretch")

        avg_med_gap = float((pva_df["steam_mean"] / pva_df["steam_median"].replace(0, np.nan)).median())
        st.warning(
            f"**💡 Veri Hikâyesi & Geliştirici Kararı:** Steam **ortalama (mean)** oynama süresi, idle/bot ve sonsuz oyun uç değerleri nedeniyle "
            f"**medyanın yaklaşık {avg_med_gap:.1f} katı** çıkıyor. Oyun süresi ve fiyat hedefi belirlerken asla ortalamaya değil **medyana** bakılmalı; "
            f"ayrıca Steam gerçek medyan oynama süresinin çoğu bantta HLTB bitirme süresinin altında kalması, oyuncuların çoğunun ilk 2–5 saatte karar verdiğini (ve erken oyun temposunun kritik olduğunu) kanıtlar."
        )

    # --- CHART 5: Unbroken Monthly Indie Release Trend (resample("ME")) ---
    st.markdown("---")
    st.markdown("### 5. Aylık Indie Oyun Çıkış Trendi (`resample('ME')` — Kesintisiz Zaman Serisi)")
    trend_df = read_monthly_release_trend(
        DEFAULT_PARQUET_PATH,
        genre=selected_genre,
        price_bands=active_bands,
        start_year=2010,
    )
    if trend_df.empty:
        st.warning("Seçili filtreler için aylık çıkış verisi bulunamadı.")
    else:
        zero_months = int((trend_df["release_count"] == 0).sum())
        fig5, ax5 = plt.subplots(figsize=(11.5, 4.2))
        ax5.plot(trend_df["month"], trend_df["release_count"], color="#6366f1", linewidth=1.8, label="Aylık Indie Çıkış Sayısı")
        ax5.fill_between(trend_df["month"], trend_df["release_count"], alpha=0.18, color="#6366f1")
        ax5.set_title(
            f"Aylık Indie Oyun Çıkış Trendi ({selected_genre}) — Toplam {len(trend_df)} Ay | 0 Çıkışlı Ay: {zero_months}"
        )
        ax5.set_xlabel("Çıkış Ayı (resample('ME'))")
        ax5.set_ylabel("Yayınlanan Oyun Sayısı")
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
            f"**💡 Veri Hikâyesi & Geliştirici Kararı:** `{selected_genre}` segmentinde son 12 ayın aylık ortalama çıkışı **{last12_avg:,.0f} oyun** "
            f"(bir önceki 12 aya göre **%{growth_12m:+.1f}**; zirve ay: `{peak_row['month'].strftime('%Y-%m')}` — **{int(peak_row['release_count']):,}** oyun). "
            f"Kesintisiz aylık seri, Steam'de organik görünürlüğün her yıl zorlaştığını ve çıkış öncesi istek listesi (wishlist) + niş alt tür seçiminin zorunlu hale geldiğini gösteriyor."
        )

    # --- SMART PRICING ENGINE (business_rules.py) ---
    st.markdown("---")
    st.markdown("### 💰 Akıllı Indie Fiyatlandırma Önerici (`business_rules.py`)")
    pr1, pr2 = st.columns([1.2, 1.2])
    pricing_genre_choices = [g for g in opts["genres"] if g != "Indie"][:20]
    p_def_idx = pricing_genre_choices.index(selected_genre) if selected_genre in pricing_genre_choices else 0
    pricing_genre = pr1.selectbox("Fiyatlandırılacak Alt Tür", pricing_genre_choices, index=p_def_idx, key="biz_price_genre")
    target_hours_inp = pr2.number_input("Planlanan Ana Hikaye Süresi (Saat)", min_value=0.5, max_value=120.0, value=8.0, step=0.5, key="biz_price_hours")
    try:
        rec = recommend_indie_pricing(
            genre=pricing_genre,
            target_hours=float(target_hours_inp),
            min_polled=int(min_polled),
            parquet_path=DEFAULT_PARQUET_PATH,
        )
        rc1, rc2, rc3, rc4 = st.columns(4)
        rc1.metric("Önerilen Liste Fiyatı", f"${rec['recommended_price_usd']:.2f}", f"Beklenen: ${rec['expected_usd_per_hour']:.2f}/saat")
        rc2.metric("Emsal Medyan Fiyat", f"${rec['peer_median_price']:.2f}", f"IQR: ${rec['peer_iqr_low']:.2f}–${rec['peer_iqr_high']:.2f}")
        rc3.metric("Emsal Örneklem", f"{rec['peer_count']:,} oyun", rec["cohort_hour_range"])
        rc4.metric("Değer Konumlandırması", rec["value_verdict"].split("(")[0].strip(), f"Emsal medyan: ${rec['peer_median_usd_per_hour']:.2f}/saat")
    except (ValueError, FileNotFoundError, PermissionError) as exc:
        st.warning(f"Fiyat önerisi hesaplanamadı: {exc}")

    # --- LIVE ntfy.sh NOTIFICATION PANEL ---
    st.markdown("---")
    st.markdown("### 🔔 Canlı `ntfy.sh` Rakip & Doygunluk Alarm Paneli")
    st.caption(
        "Seçili Indie türünde yüksek memnuniyetli (`>= %85` olumlu ve `>= 500` inceleme) rakipleri ve doygunluk eşiği aşımını analiz eder, "
        "`https://ntfy.sh/<topic>` adresine POST isteği gönderir ve sonucu SQLite `alert_history` tablosuna kaydeder."
    )
    nc1, nc2, nc3 = st.columns([1.4, 1.2, 1.2])
    ntfy_topic = nc1.text_input("ntfy.sh Topic Adı", value="indie-karar-destek-demo", key="ntfy_topic_inp")
    alert_genre_choices = [g for g in opts["genres"] if g != "Indie"][:20]
    default_idx = alert_genre_choices.index(selected_genre) if selected_genre in alert_genre_choices else 0
    alert_genre = nc2.selectbox("Alarm Türü", alert_genre_choices, index=default_idx, key="ntfy_genre_sel")
    sat_threshold = nc3.number_input("Doygunluk Eşiği (Toplam Indie Oyun)", min_value=100, max_value=100000, value=5000, step=500, key="ntfy_thresh_num")

    if st.button("🚀 Seçili Tür İçin ntfy.sh Alarm Testi Gönder", type="primary", key="ntfy_send_btn"):
        with st.spinner(f"https://ntfy.sh/{ntfy_topic} adresine bildirim gönderiliyor..."):
            alert_res = evaluate_and_send_alert(
                topic=ntfy_topic,
                genre=alert_genre,
                saturation_threshold=int(sat_threshold),
                parquet_path=DEFAULT_PARQUET_PATH,
                db_path=DEFAULT_DB_PATH,
            )
        if alert_res["success"]:
            st.success(
                f"✅ Bildirim gönderildi! HTTP `{alert_res['status_code']}` | Tetikleyici: `{alert_res['trigger_type']}` | "
                f"SQLite `alert_history` ID: `{alert_res['alert_id']}`"
            )
        else:
            st.warning(
                f"⚠️ Bildirim SQLite `alert_history` tablosuna kaydedildi (ID: `{alert_res['alert_id']}`), "
                f"ancak HTTP gönderimi başarısız oldu: `{alert_res['response_text']}`"
            )
        st.code(alert_res["message"], language="text")

    st.markdown("##### Son Bildirim Geçmişi (`SQLite: alert_history`)")
    hist_df = fetch_alert_history(DEFAULT_DB_PATH, limit=20)
    if hist_df.empty:
        st.caption("Henüz gönderilmiş bildirim kaydı yok. Yukarıdaki butonla ilk test bildirimini gönderebilirsiniz.")
    else:
        st.dataframe(hist_df, width="stretch", height=220)


# =============================================================================
# HEADER & PIPELINE FLOW STRIP
# =============================================================================
hdr_l, hdr_r = st.columns([3.2, 1.2])
with hdr_l:
    st.title("🎮 Indie Oyun Fiyatlandırma ve Tür Doygunluğu Karar Destek Sistemi")
    st.caption(
        "Zero-Loop Vektörel Pandas (18 Adım) • Okuma Sınırı Koruması (string ID + na_values) • Tam Karantina Mutabakatı • Seçici Parquet • SQLite • ntfy.sh"
    )
with hdr_r:
    st.markdown("<div style='height:18px'></div>", unsafe_allow_html=True)
    single_page_mode = st.toggle("📜 Tek Sayfa Pipeline Akışı", value=False, help="4 aşamayı tek bir kesintisiz sayfada art arda görüntüler (Pipeline Web Sayfası sunum modu).")

if not DEFAULT_PARQUET_PATH.exists() or not DEFAULT_DB_PATH.exists():
    st.error(
        "İşlenmiş veri dosyaları (`data/processed/indie_games.parquet` / `indie_games.db`) bulunamadı. "
        "Lütfen önce `python src/pipeline/run_pipeline.py` komutunu çalıştırın."
    )
    st.stop()

meta = load_pipeline_meta()
rs = meta.get("raw_stats", {})
assertions = meta.get("assertions", {})
table_counts = meta.get("table_counts", {})

# Always-visible compact End-to-End Pipeline Flow banner
st.info(
    f"**🔄 Boru Hattı Akışı:**  "
    f"① Ham CSV (`{rs.get('raw_steam_rows', 0):,}` Steam + `{rs.get('raw_hltb_rows', 0):,}` HLTB)  ➜  "
    f"② 18 Adım Vektörel Temizleme (`{rs.get('total_quarantine_rows', 0):,}` Karantina, `assert` {'PASS ✅' if all(assertions.values()) else 'FAIL ❌'})  ➜  "
    f"③ Parquet (`{meta.get('parquet_file_bytes', 0) / (1024**2):.1f} MiB`) & SQLite (`5 tablo`, `{table_counts.get('games', 0):,}` oyun)  ➜  "
    f"④ Karar Dashboard'u (`{rs.get('paid_indie_with_main_story', 0):,}` ücretli eşleşen Indie)"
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
            "1️⃣ Ham Veri (Raw Data)",
            "2️⃣ Temizleme & Karantina",
            "3️⃣ Veritabanı & Parquet",
            "4️⃣ Geliştirici Karar Dashboard'u",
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
