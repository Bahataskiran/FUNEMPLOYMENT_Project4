"""Core Domain Business Logic & Input/Path Security Validators.

Encapsulates concrete decision rules for the Indie Game Pricing & Genre
Saturation Decision Support System:
- Safe path resolution (blocks path traversal `..` and paths outside project root)
- Strict numeric & ISO date input validation
- Duration-anchored Indie pricing recommendation engine (psychological .99 tiers)
- Genre saturation & opportunity scoring engine with alert thresholds
"""

from __future__ import annotations

import math
import re
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from src.analytics.parquet_reader import read_price_vs_playtime
from src.pipeline.cleaner import PROJECT_ROOT
from src.pipeline.storage import DEFAULT_PARQUET_PATH

PSYCHOLOGICAL_PRICE_TIERS = np.array(
    [2.99, 4.99, 7.99, 9.99, 12.99, 14.99, 17.99, 19.99, 24.99, 29.99, 39.99, 49.99, 59.99]
)


def validate_safe_path(
    path_input: str | Path,
    base_dir: Path = PROJECT_ROOT,
    must_exist: bool = True,
) -> Path:
    """Validate that a user-supplied path stays strictly inside `base_dir` (no path traversal)."""
    raw_str = str(path_input).strip()
    if not raw_str:
        raise ValueError("File path cannot be empty.")

    raw_path = Path(raw_str)
    if ".." in raw_path.parts:
        raise PermissionError(
            f"Security violation: Parent directory traversal ('..') is forbidden -> '{raw_str}'"
        )

    base_resolved = base_dir.resolve()
    candidate = raw_path if raw_path.is_absolute() else (base_resolved / raw_path)
    resolved = candidate.resolve()

    try:
        resolved.relative_to(base_resolved)
    except ValueError as exc:
        raise PermissionError(
            f"Security violation: Access outside the project directory ({base_resolved}) is forbidden -> '{raw_str}'"
        ) from exc

    if must_exist and not resolved.exists():
        raise FileNotFoundError(f"Specified file was not found: '{resolved}'")

    return resolved


def validate_positive_number(
    raw_value: str | float | int,
    field_name: str,
    allow_zero: bool = False,
) -> float:
    """Parse and validate a finite positive (or non-negative) numeric input."""
    try:
        val = float(raw_value)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"'{field_name}' must be a valid number (received: '{raw_value}')."
        ) from exc

    if math.isnan(val) or math.isinf(val):
        raise ValueError(f"'{field_name}' cannot be NaN or Inf.")

    if allow_zero:
        if val < 0.0:
            raise ValueError(f"'{field_name}' cannot be negative (received: {val}).")
    else:
        if val <= 0.0:
            raise ValueError(f"'{field_name}' must be greater than zero (received: {val}).")

    return val


def validate_positive_int(raw_value: str | int, field_name: str) -> int:
    """Parse and validate a strictly positive integer."""
    try:
        val = int(raw_value)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"'{field_name}' must be a valid integer (received: '{raw_value}')."
        ) from exc
    if val <= 0:
        raise ValueError(f"'{field_name}' must be a positive integer (received: {val}).")
    return val


def validate_iso_date(date_str: str, field_name: str = "date") -> pd.Timestamp:
    """Strictly validate an ISO YYYY-MM-DD date string within sensible catalog bounds."""
    cleaned = str(date_str).strip()
    try:
        dt = datetime.strptime(cleaned, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError(
            f"Invalid {field_name} format: '{cleaned}'. Expected format: YYYY-MM-DD (e.g., 2022-01-01)."
        ) from exc

    if dt.year < 1970 or dt.year > 2027:
        raise ValueError(
            f"'{field_name}' year must be between 1970 and 2027 (received: {dt.year})."
        )
    return pd.Timestamp(dt)


def snap_to_psychological_price(raw_price: float) -> float:
    """Snap a computed fair price to the closest standard Steam psychological .99 tier."""
    idx = int(np.argmin(np.abs(PSYCHOLOGICAL_PRICE_TIERS - raw_price)))
    return float(PSYCHOLOGICAL_PRICE_TIERS[idx])


def recommend_indie_pricing(
    genre: str,
    target_hours: float,
    min_polled: int = 3,
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
) -> dict[str, Any]:
    """Recommend an Indie Steam list price using duration-matched peer benchmarks."""
    hours = validate_positive_number(target_hours, "target_hours", allow_zero=False)
    polled = validate_positive_int(min_polled, "min_polled")
    pq = validate_safe_path(parquet_path, must_exist=True)

    clean_genre = genre.strip()
    if not clean_genre:
        raise ValueError("Genre name cannot be empty.")

    peers = read_price_vs_playtime(
        parquet_path=pq,
        min_polled=polled,
        genre=clean_genre,
        max_price=60.0,
        max_hours=120.0,
        exclude_outliers=True,
    )
    if peers.empty:
        raise ValueError(
            f"No paid Indie peer games found for genre '{clean_genre}' with polled >= {polled}."
        )

    # Duration-matched cohort: +/- 50% around target_hours (fallback to full genre if < 15 peers)
    low_h = max(0.5, hours * 0.5)
    high_h = hours * 1.5
    cohort = peers.loc[(peers["hltb_main_story"] >= low_h) & (peers["hltb_main_story"] <= high_h)]
    used_duration_cohort = len(cohort) >= 15
    active = cohort if used_duration_cohort else peers

    med_price = float(active["base_price"].median())
    mean_price = float(active["base_price"].mean())
    q25_price = float(active["base_price"].quantile(0.25))
    q75_price = float(active["base_price"].quantile(0.75))
    med_usd_per_hour = float(active["price_per_hour"].median())
    value_implied_price = float(np.clip(hours * med_usd_per_hour, 2.99, 59.99))

    # Blend 60% peer median price + 40% duration-implied value price, snapped to .99 tier
    blended = 0.60 * med_price + 0.40 * value_implied_price
    recommended = snap_to_psychological_price(blended)
    expected_usd_per_hour = round(recommended / hours, 2)

    if expected_usd_per_hour <= med_usd_per_hour * 0.9:
        value_verdict = "High Value Perception (Price/Playtime Advantage)"
    elif expected_usd_per_hour <= med_usd_per_hour * 1.25:
        value_verdict = "Market Equilibrium (Aligned with Peers)"
    else:
        value_verdict = "Premium Positioning (Requires Strong Art/Replayability)"

    return {
        "genre": clean_genre,
        "target_hours": round(hours, 2),
        "min_polled": polled,
        "peer_count": int(len(active)),
        "used_duration_cohort": used_duration_cohort,
        "cohort_hour_range": f"{low_h:.1f}–{high_h:.1f} hours" if used_duration_cohort else "All genre peers",
        "peer_median_price": round(med_price, 2),
        "peer_mean_price": round(mean_price, 2),
        "peer_iqr_low": round(q25_price, 2),
        "peer_iqr_high": round(q75_price, 2),
        "peer_median_usd_per_hour": round(med_usd_per_hour, 2),
        "recommended_price_usd": recommended,
        "expected_usd_per_hour": expected_usd_per_hour,
        "value_verdict": value_verdict,
    }


def evaluate_genre_saturation_decision(
    genre: str,
    saturation_threshold: int = 5000,
    since_date: str | None = None,
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
) -> dict[str, Any]:
    """Compute genre saturation tier, denominator-labeled hit rate, and decision advice."""
    threshold = validate_positive_int(saturation_threshold, "saturation_threshold")
    pq = validate_safe_path(parquet_path, must_exist=True)
    since_ts = validate_iso_date(since_date, "since_date") if since_date else None

    clean_genre = genre.strip()
    if not clean_genre:
        raise ValueError("Genre name cannot be empty.")

    df = pd.read_parquet(
        pq,
        engine="pyarrow",
        columns=[
            "app_id",
            "genres",
            "release_date",
            "release_year",
            "base_price",
            "total_reviews",
            "positive_ratio",
            "is_hit_game",
            "is_high_satisfaction_competitor",
        ],
        filters=[("is_indie", "==", True), ("is_canonical_edition", "==", True)],
    )

    if since_ts is not None:
        df["release_date"] = pd.to_datetime(df["release_date"], errors="coerce")
        df = df.loc[df["release_date"] >= since_ts].copy()

    pat = rf"(?:^|,)\s*{re.escape(clean_genre)}\s*(?:,|$)"
    sub = df.loc[df["genres"].fillna("").astype("string").str.contains(pat, regex=True)].copy()
    if sub.empty:
        raise ValueError(
            f"No Indie games found for genre '{clean_genre}' under the specified date filter."
        )

    total_games = int(len(sub))
    hit_games = int(sub["is_hit_game"].sum())
    hit_rate_pct = (hit_games / total_games) * 100.0
    competitors = int(sub["is_high_satisfaction_competitor"].sum())
    paid = sub.loc[sub["base_price"] > 0.0, "base_price"]
    med_price = round(float(paid.median()), 2) if not paid.empty else 0.0
    mean_price = round(float(paid.mean()), 2) if not paid.empty else 0.0

    # Saturation tier business rule (Low / Moderate / High / Oversaturated)
    ratio = total_games / threshold
    if ratio >= 2.0:
        saturation_tier = "Oversaturated (Red Ocean)"
        advice = "Competing under broad tags is extremely difficult; target a tight hybrid sub-mechanic and invest heavily in pre-launch wishlists."
    elif ratio >= 1.0:
        saturation_tier = "High Saturation (Threshold Exceeded)"
        advice = "Saturation threshold exceeded; a clear differentiator hook and high review quality bar (>=85% positive) are essential."
    elif ratio >= 0.4:
        saturation_tier = "Moderate Saturation (Balanced Market)"
        advice = "Healthy player demand with manageable competition; anchor launch pricing near the peer median band."
    else:
        saturation_tier = "Low Saturation (Niche Opportunity)"
        advice = "Relatively low competition; validate niche audience volume early with Steam Next Fest demos and wishlist velocity."

    return {
        "genre": clean_genre,
        "since_date": since_ts.strftime("%Y-%m-%d") if since_ts is not None else "All Years",
        "total_games": total_games,
        "hit_games": hit_games,
        "hit_rate_pct": round(hit_rate_pct, 2),
        "rate_label": f"{hit_rate_pct:.2f}% ({hit_games}/{total_games})",
        "high_satisfaction_competitors": competitors,
        "saturation_threshold": threshold,
        "threshold_exceeded": total_games >= threshold,
        "saturation_tier": saturation_tier,
        "paid_median_price": med_price,
        "paid_mean_price": mean_price,
        "decision_advice": advice,
    }
