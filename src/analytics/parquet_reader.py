"""Selective Parquet Reader & CSV vs. Parquet Benchmark Module (Parquet Bonus).

Every analytical function reads ONLY the required columns (`columns=[...]`) and
pushes row filters down to PyArrow (`filters=[...]`) via `pd.read_parquet`.
All aggregations are 100% vectorized Pandas/NumPy (Zero-Loop Pandas).
"""

from __future__ import annotations

import re
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from src.pipeline.cleaner import DEFAULT_STEAM_PATH, PROJECT_ROOT
from src.pipeline.storage import DEFAULT_PARQUET_PATH

PRICE_BAND_ORDER = [
    "Free ($0)",
    "$0.01–$4.99",
    "$5–$9.99",
    "$10–$14.99",
    "$15–$19.99",
    "$20–$29.99",
    "$30–$59.99",
    "$60+",
]


def _ensure_string_app_id(df: pd.DataFrame) -> pd.DataFrame:
    if "app_id" in df.columns:
        df["app_id"] = df["app_id"].astype("string")
    return df


def get_filter_options(parquet_path: str | Path = DEFAULT_PARQUET_PATH) -> dict[str, list[str]]:
    """Read minimal columns to populate genre and price-band dashboard selectors."""
    df = pd.read_parquet(
        parquet_path,
        engine="pyarrow",
        columns=["genres", "price_band"],
        filters=[("is_indie", "==", True)],
    )
    genres_exploded = (
        df["genres"]
        .dropna()
        .astype("string")
        .str.split(",")
        .explode()
        .str.strip()
    )
    genres_vc = genres_exploded.loc[genres_exploded != ""].value_counts()
    genres_list = genres_vc.index.tolist()

    present_bands = set(df["price_band"].dropna().astype("string").unique().tolist())
    ordered_bands = [b for b in PRICE_BAND_ORDER if b in present_bands]
    return {"genres": genres_list, "price_bands": ordered_bands}


def read_genre_saturation(
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
    price_bands: list[str] | None = None,
    canonical_only: bool = True,
    min_games_in_genre: int = 100,
    exclude_indie_tag: bool = True,
) -> pd.DataFrame:
    """Selective Parquet read for Genre Saturation & Denominator-Labeled Success Rate charts.

    Success definition: `total_reviews >= 1000` and `positive_ratio >= 80%` (`is_hit_game`).
    """
    filters: list[tuple[str, str, Any]] = [("is_indie", "==", True)]
    if canonical_only:
        filters.append(("is_canonical_edition", "==", True))
    if price_bands:
        filters.append(("price_band", "in", list(price_bands)))

    df = pd.read_parquet(
        parquet_path,
        engine="pyarrow",
        columns=["app_id", "genres", "is_hit_game", "base_price", "total_reviews", "positive_ratio"],
        filters=filters,
    )
    df = _ensure_string_app_id(df)
    df = df.loc[df["genres"].notna() & (df["genres"].astype("string").str.strip() != "")].copy()

    exploded = df.assign(genre=df["genres"].astype("string").str.split(",")).explode("genre", ignore_index=True)
    exploded["genre"] = exploded["genre"].astype("string").str.strip()
    exploded = exploded.loc[exploded["genre"] != ""]
    if exclude_indie_tag:
        exploded = exploded.loc[exploded["genre"] != "Indie"]

    agg = (
        exploded.groupby("genre", as_index=False)
        .agg(
            total_games=("app_id", "count"),
            hit_games=("is_hit_game", "sum"),
            median_price=("base_price", "median"),
            median_reviews=("total_reviews", "median"),
        )
    )
    agg = agg.loc[agg["total_games"] >= min_games_in_genre].copy()
    agg["hit_games"] = agg["hit_games"].astype("int64")
    agg["success_rate_pct"] = (agg["hit_games"] / agg["total_games"]) * 100.0
    agg["hits_per_100"] = agg["success_rate_pct"]
    agg["rate_label"] = (
        agg["success_rate_pct"].round(2).astype("string")
        + "% ("
        + agg["hit_games"].astype("string")
        + "/"
        + agg["total_games"].astype("string")
        + ")"
    )
    return agg.sort_values("success_rate_pct", ascending=False).reset_index(drop=True)


def read_price_vs_playtime(
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
    min_polled: int = 3,
    genre: str | None = None,
    price_bands: list[str] | None = None,
    max_price: float = 60.0,
    max_hours: float = 100.0,
    exclude_outliers: bool = True,
) -> pd.DataFrame:
    """Selective Parquet read for Price vs. Playtime (Hexbin & Scatter) chart."""
    filters: list[tuple[str, str, Any]] = [
        ("is_indie", "==", True),
        ("base_price", ">", 0.0),
        ("hltb_main_story_polled", ">=", float(min_polled)),
    ]
    if exclude_outliers:
        filters.append(("is_price_outlier", "==", False))
        filters.append(("is_endless_or_mmo_outlier", "==", False))
    if price_bands:
        filters.append(("price_band", "in", list(price_bands)))

    df = pd.read_parquet(
        parquet_path,
        engine="pyarrow",
        columns=[
            "app_id",
            "name",
            "genres",
            "base_price",
            "price_band",
            "hltb_main_story",
            "hltb_main_story_polled",
            "price_per_hour",
            "total_reviews",
            "positive_ratio",
        ],
        filters=filters,
    )
    df = _ensure_string_app_id(df)
    df = df.loc[df["hltb_main_story"].notna() & (df["hltb_main_story"] > 0.0)].copy()

    if genre and genre != "All Indie Genres":
        pat = rf"(?:^|,)\s*{re.escape(genre)}\s*(?:,|$)"
        df = df.loc[df["genres"].fillna("").astype("string").str.contains(pat, regex=True)].copy()

    if max_price is not None:
        df = df.loc[df["base_price"] <= max_price].copy()
    if max_hours is not None:
        df = df.loc[df["hltb_main_story"] <= max_hours].copy()

    return df.reset_index(drop=True)


def read_promised_vs_actual_playtime(
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
    min_polled: int = 3,
    genre: str | None = None,
    price_bands: list[str] | None = None,
    exclude_outliers: bool = False,
) -> pd.DataFrame:
    """Selective Parquet read comparing HLTB (Promised) vs. Steam (Actual) Median & Mean by Price Band."""
    filters: list[tuple[str, str, Any]] = [
        ("is_indie", "==", True),
        ("hltb_main_story_polled", ">=", float(min_polled)),
    ]
    if price_bands:
        filters.append(("price_band", "in", list(price_bands)))
    if exclude_outliers:
        filters.append(("is_endless_or_mmo_outlier", "==", False))
        filters.append(("is_steam_playtime_outlier", "==", False))

    df = pd.read_parquet(
        parquet_path,
        engine="pyarrow",
        columns=[
            "app_id",
            "genres",
            "price_band",
            "hltb_main_story",
            "steam_median_playtime_hours",
            "steam_avg_playtime_hours",
            "is_endless_or_mmo_outlier",
            "is_steam_playtime_outlier",
        ],
        filters=filters,
    )
    df = _ensure_string_app_id(df)
    df = df.loc[df["hltb_main_story"].notna() & df["steam_median_playtime_hours"].notna()].copy()

    if genre and genre != "All Indie Genres":
        pat = rf"(?:^|,)\s*{re.escape(genre)}\s*(?:,|$)"
        df = df.loc[df["genres"].fillna("").astype("string").str.contains(pat, regex=True)].copy()

    if df.empty:
        return pd.DataFrame(
            columns=[
                "price_band",
                "game_count",
                "hltb_median",
                "hltb_mean",
                "steam_median",
                "steam_mean",
            ]
        )

    agg = (
        df.groupby("price_band", as_index=False)
        .agg(
            game_count=("app_id", "count"),
            hltb_median=("hltb_main_story", "median"),
            hltb_mean=("hltb_main_story", "mean"),
            steam_median=("steam_median_playtime_hours", "median"),
            steam_mean=("steam_avg_playtime_hours", "mean"),
        )
    )
    order_cat = pd.Categorical(agg["price_band"], categories=PRICE_BAND_ORDER, ordered=True)
    agg = agg.assign(_ord=order_cat).sort_values("_ord").drop(columns=["_ord"]).reset_index(drop=True)
    return agg


def read_monthly_release_trend(
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
    genre: str | None = None,
    price_bands: list[str] | None = None,
    start_year: int = 2010,
) -> pd.DataFrame:
    """Selective Parquet read for unbroken monthly Indie release trend using `resample('ME')`."""
    filters: list[tuple[str, str, Any]] = [
        ("is_indie", "==", True),
        ("is_canonical_edition", "==", True),
        ("release_year", ">=", start_year),
    ]
    if price_bands:
        filters.append(("price_band", "in", list(price_bands)))

    df = pd.read_parquet(
        parquet_path,
        engine="pyarrow",
        columns=["app_id", "release_date", "genres"],
        filters=filters,
    )
    df = _ensure_string_app_id(df)
    if genre and genre != "All Indie Genres":
        pat = rf"(?:^|,)\s*{re.escape(genre)}\s*(?:,|$)"
        df = df.loc[df["genres"].fillna("").astype("string").str.contains(pat, regex=True)].copy()

    df = df.loc[df["release_date"].notna()].copy()
    if df.empty:
        return pd.DataFrame(columns=["month", "release_count"])

    df["release_date"] = pd.to_datetime(df["release_date"], errors="coerce")
    monthly = (
        df.set_index("release_date")["app_id"]
        .resample("ME")
        .count()
        .fillna(0)
        .astype("int64")
        .rename("release_count")
        .reset_index()
        .rename(columns={"release_date": "month"})
    )
    return monthly


def read_genre_alert_metrics(
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
    genre: str = "Action",
    min_reviews: int = 500,
    min_positive_ratio: float = 85.0,
) -> dict[str, Any]:
    """Selective Parquet read for competitor & saturation alert evaluation (`notifier.py`)."""
    df = pd.read_parquet(
        parquet_path,
        engine="pyarrow",
        columns=[
            "app_id",
            "name",
            "genres",
            "release_year",
            "base_price",
            "total_reviews",
            "positive_ratio",
            "is_high_satisfaction_competitor",
        ],
        filters=[("is_indie", "==", True), ("is_canonical_edition", "==", True)],
    )
    df = _ensure_string_app_id(df)
    pat = rf"(?:^|,)\s*{re.escape(genre)}\s*(?:,|$)"
    sub = df.loc[df["genres"].fillna("").astype("string").str.contains(pat, regex=True)].copy()

    comp = sub.loc[
        (sub["total_reviews"] >= min_reviews) & (sub["positive_ratio"] >= min_positive_ratio)
    ].sort_values(["total_reviews", "positive_ratio"], ascending=[False, False])

    recent_year = int(sub["release_year"].max()) if not sub.empty and sub["release_year"].notna().any() else 2026
    recent_releases = int((sub["release_year"] == recent_year).sum())
    prev_releases = int((sub["release_year"] == (recent_year - 1)).sum())
    yoy_growth_pct = ((recent_releases - prev_releases) / prev_releases * 100.0) if prev_releases > 0 else 0.0

    top_competitors = comp[["app_id", "name", "base_price", "total_reviews", "positive_ratio"]].head(5).to_dict("records")

    return {
        "genre": genre,
        "genre_total_count": int(len(sub)),
        "competitor_count": int(len(comp)),
        "recent_year": recent_year,
        "recent_year_releases": recent_releases,
        "yoy_growth_pct": round(float(yoy_growth_pct), 1),
        "median_base_price": round(float(sub.loc[sub["base_price"] > 0, "base_price"].median()), 2) if (sub["base_price"] > 0).any() else 0.0,
        "top_competitors": top_competitors,
    }


def read_indie_distribution_stats(
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
    genre: str | None = None,
    price_bands: list[str] | None = None,
) -> dict[str, float | int]:
    """Selective Parquet read for Price, Review, and Owner Median vs. Mean KPIs."""
    filters: list[tuple[str, str, Any]] = [
        ("is_indie", "==", True),
        ("is_canonical_edition", "==", True),
    ]
    if price_bands:
        filters.append(("price_band", "in", list(price_bands)))

    df = pd.read_parquet(
        parquet_path,
        engine="pyarrow",
        columns=["genres", "base_price", "total_reviews", "owners_mid"],
        filters=filters,
    )
    if genre and genre != "All Indie Genres":
        pat = rf"(?:^|,)\s*{re.escape(genre)}\s*(?:,|$)"
        df = df.loc[df["genres"].fillna("").astype("string").str.contains(pat, regex=True)].copy()

    if df.empty:
        return {
            "count": 0,
            "price_median": 0.0,
            "price_mean": 0.0,
            "reviews_median": 0.0,
            "reviews_mean": 0.0,
            "owners_median": 0.0,
            "owners_mean": 0.0,
        }

    paid = df.loc[df["base_price"] > 0.0, "base_price"]
    return {
        "count": int(len(df)),
        "price_median": round(float(paid.median()), 2) if not paid.empty else 0.0,
        "price_mean": round(float(paid.mean()), 2) if not paid.empty else 0.0,
        "reviews_median": round(float(df["total_reviews"].median()), 1),
        "reviews_mean": round(float(df["total_reviews"].mean()), 1),
        "owners_median": round(float(df["owners_mid"].median()), 0),
        "owners_mean": round(float(df["owners_mid"].mean()), 0),
    }


def benchmark_csv_vs_parquet(
    raw_csv_path: str | Path = DEFAULT_STEAM_PATH,
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
) -> pd.DataFrame:
    """Benchmark read latency (ms) and memory footprint (MB): Raw CSV vs. Full Parquet vs. Selective Parquet."""
    raw_csv_path = Path(raw_csv_path)
    parquet_path = Path(parquet_path)

    # 1. Raw CSV (full 510 MiB file)
    t0 = time.perf_counter()
    df_csv = pd.read_csv(raw_csv_path, dtype={"AppID": "string"}, low_memory=False)
    t_csv_ms = (time.perf_counter() - t0) * 1000.0
    mem_csv_mb = float(df_csv.memory_usage(deep=True).sum() / (1024**2))
    rows_csv, cols_csv = df_csv.shape
    del df_csv

    # 2. Full Parquet (all columns & rows)
    t0 = time.perf_counter()
    df_pq_full = pd.read_parquet(parquet_path, engine="pyarrow")
    t_pq_full_ms = (time.perf_counter() - t0) * 1000.0
    mem_pq_full_mb = float(df_pq_full.memory_usage(deep=True).sum() / (1024**2))
    rows_pq_full, cols_pq_full = df_pq_full.shape
    del df_pq_full

    # 3. Selective Parquet (columns + predicate pushdown filters for Price-Playtime Hexbin)
    sel_cols = ["app_id", "base_price", "hltb_main_story", "hltb_main_story_polled", "price_band"]
    sel_filters = [
        ("is_indie", "==", True),
        ("base_price", ">", 0.0),
        ("hltb_main_story_polled", ">=", 3.0),
    ]
    t0 = time.perf_counter()
    df_pq_sel = pd.read_parquet(parquet_path, engine="pyarrow", columns=sel_cols, filters=sel_filters)
    t_pq_sel_ms = (time.perf_counter() - t0) * 1000.0
    mem_pq_sel_mb = float(df_pq_sel.memory_usage(deep=True).sum() / (1024**2))
    rows_pq_sel, cols_pq_sel = df_pq_sel.shape
    del df_pq_sel

    csv_disk_mb = raw_csv_path.stat().st_size / (1024**2)
    pq_disk_mb = parquet_path.stat().st_size / (1024**2)

    bench = pd.DataFrame(
        [
            {
                "mode": "Raw CSV (games.csv)",
                "disk_mb": round(csv_disk_mb, 2),
                "rows_loaded": rows_csv,
                "cols_loaded": cols_csv,
                "read_time_ms": round(t_csv_ms, 1),
                "memory_mb": round(mem_csv_mb, 2),
                "speedup_vs_csv": 1.0,
                "ram_reduction_pct": 0.0,
            },
            {
                "mode": "Full Parquet (indie_games.parquet)",
                "disk_mb": round(pq_disk_mb, 2),
                "rows_loaded": rows_pq_full,
                "cols_loaded": cols_pq_full,
                "read_time_ms": round(t_pq_full_ms, 1),
                "memory_mb": round(mem_pq_full_mb, 2),
                "speedup_vs_csv": round(t_csv_ms / max(t_pq_full_ms, 0.1), 1),
                "ram_reduction_pct": round((1.0 - mem_pq_full_mb / max(mem_csv_mb, 0.1)) * 100.0, 1),
            },
            {
                "mode": "Selective Parquet (columns + filters)",
                "disk_mb": round(pq_disk_mb, 2),
                "rows_loaded": rows_pq_sel,
                "cols_loaded": cols_pq_sel,
                "read_time_ms": round(t_pq_sel_ms, 1),
                "memory_mb": round(mem_pq_sel_mb, 2),
                "speedup_vs_csv": round(t_csv_ms / max(t_pq_sel_ms, 0.1), 1),
                "ram_reduction_pct": round((1.0 - mem_pq_sel_mb / max(mem_csv_mb, 0.1)) * 100.0, 1),
            },
        ]
    )
    return bench


if __name__ == "__main__":
    import argparse

    try:
        parser = argparse.ArgumentParser(
            prog="python src/analytics/parquet_reader.py",
            description="Selective Parquet Reader & CSV vs. Parquet Benchmark Utility",
        )
        parser.add_argument("--steam-csv", default=str(DEFAULT_STEAM_PATH.relative_to(PROJECT_ROOT)), help="Path to raw Steam CSV")
        parser.add_argument("--parquet", default=str(DEFAULT_PARQUET_PATH.relative_to(PROJECT_ROOT)), help="Path to Parquet file")
        args = parser.parse_args()

        from src.analytics.business_rules import validate_safe_path

        csv_p = validate_safe_path(args.steam_csv, must_exist=True)
        pq_p = validate_safe_path(args.parquet, must_exist=True)
        print(benchmark_csv_vs_parquet(raw_csv_path=csv_p, parquet_path=pq_p).to_string(index=False))
    except KeyboardInterrupt:
        print("\n[CANCELLED] Benchmark interrupted by user (Ctrl+C).", file=sys.stderr)
        raise SystemExit(130)
    except PermissionError as exc:
        print(f"[SECURITY ERROR] {exc}", file=sys.stderr)
        raise SystemExit(2)
    except FileNotFoundError as exc:
        print(
            f"[FILE ERROR] {exc}\n"
            "Hint: Place `games.csv` in `data/raw/` and run `python src/pipeline/run_pipeline.py` first.",
            file=sys.stderr,
        )
        raise SystemExit(2)
    except ValueError as exc:
        print(f"[INPUT ERROR] {exc}", file=sys.stderr)
        raise SystemExit(2)
