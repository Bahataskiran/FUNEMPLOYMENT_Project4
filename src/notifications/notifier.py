"""ntfy.sh Alert Notifier & SQLite `alert_history` Logger.

Evaluates a selected Indie genre for:
1. High-satisfaction hit competitors (>= 85% positive reviews & >= 500 reviews)
2. Genre saturation threshold breach (total Indie games >= threshold)

Sends a POST notification to `https://ntfy.sh/{topic}` and persists the result
to SQLite `alert_history`.
"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from src.analytics.parquet_reader import read_genre_alert_metrics
from src.pipeline.storage import ALERT_HISTORY_DDL, DEFAULT_DB_PATH, DEFAULT_PARQUET_PATH


def _log_alert_to_sqlite(
    db_path: Path,
    topic: str,
    genre: str,
    trigger_type: str,
    competitor_count: int,
    genre_total_count: int,
    message: str,
    status_code: int | None,
    success: bool,
    response_text: str,
) -> int:
    """Insert an alert execution record into SQLite `alert_history`."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    created_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with sqlite3.connect(db_path) as conn:
        conn.execute(ALERT_HISTORY_DDL)
        cur = conn.execute(
            """
            INSERT INTO alert_history (
                created_at, topic, genre, trigger_type,
                competitor_count, genre_total_count,
                message, status_code, success, response_text
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                created_at,
                topic,
                genre,
                trigger_type,
                int(competitor_count),
                int(genre_total_count),
                message,
                status_code,
                1 if success else 0,
                response_text[:500],
            ),
        )
        conn.commit()
        return int(cur.lastrowid)


def fetch_alert_history(db_path: str | Path = DEFAULT_DB_PATH, limit: int = 50) -> pd.DataFrame:
    """Read recent notification records from SQLite `alert_history`."""
    db_path = Path(db_path)
    if not db_path.exists():
        return pd.DataFrame()
    with sqlite3.connect(db_path) as conn:
        conn.execute(ALERT_HISTORY_DDL)
        return pd.read_sql_query(
            f"SELECT * FROM alert_history ORDER BY id DESC LIMIT {int(limit)}",
            conn,
        )


def evaluate_and_send_alert(
    topic: str,
    genre: str,
    saturation_threshold: int = 5000,
    min_competitor_reviews: int = 500,
    min_competitor_positive: float = 85.0,
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
    db_path: str | Path = DEFAULT_DB_PATH,
    timeout_seconds: int = 10,
) -> dict[str, Any]:
    """Evaluate genre competitors & saturation, POST alert to ntfy.sh, and log to SQLite."""
    clean_topic = topic.strip().strip("/")
    if not clean_topic:
        raise ValueError("ntfy.sh topic name cannot be empty.")

    metrics = read_genre_alert_metrics(
        parquet_path=parquet_path,
        genre=genre,
        min_reviews=min_competitor_reviews,
        min_positive_ratio=min_competitor_positive,
    )

    has_competitors = metrics["competitor_count"] > 0
    is_saturated = metrics["genre_total_count"] >= saturation_threshold

    if has_competitors and is_saturated:
        trigger_type = "saturation_and_high_satisfaction_competitors"
        priority = "high"
        tags = "warning,video_game,chart_with_upwards_trend"
    elif is_saturated:
        trigger_type = "saturation_threshold_breach"
        priority = "default"
        tags = "warning,bar_chart"
    elif has_competitors:
        trigger_type = "high_satisfaction_competitors"
        priority = "default"
        tags = "trophy,video_game"
    else:
        trigger_type = "manual_status_check"
        priority = "low"
        tags = "information_source,video_game"

    top_names = ", ".join(
        f"{c['name']} (${c['base_price']:.2f}, {c['positive_ratio']:.1f}%, {c['total_reviews']:,} rev.)"
        for c in metrics["top_competitors"][:3]
    )

    message = (
        f"[Indie Decision Support] Genre: {genre}\n"
        f"- Total Indie Games: {metrics['genre_total_count']:,} (Threshold: {saturation_threshold:,})\n"
        f"- {metrics['recent_year']} Releases: {metrics['recent_year_releases']:,} (YoY: {metrics['yoy_growth_pct']:+.1f}%)\n"
        f"- Median Paid List Price: ${metrics['median_base_price']:.2f}\n"
        f"- High-Satisfaction Competitors (>={min_competitor_positive:.0f}% & >={min_competitor_reviews} rev.): {metrics['competitor_count']:,}\n"
        f"- Notable Competitors: {top_names or 'None'}"
    )

    url = f"https://ntfy.sh/{clean_topic}"
    headers = {
        "Title": f"Indie Genre Alert: {genre}",
        "Priority": priority,
        "Tags": tags,
        "Content-Type": "text/plain; charset=utf-8",
    }

    status_code: int | None = None
    success = False
    response_text = ""

    try:
        resp = requests.post(
            url,
            data=message.encode("utf-8"),
            headers=headers,
            timeout=timeout_seconds,
        )
        status_code = resp.status_code
        success = 200 <= resp.status_code < 300
        response_text = resp.text.strip()
    except requests.RequestException as exc:
        response_text = f"RequestException: {exc}"
        success = False

    record_id = _log_alert_to_sqlite(
        db_path=Path(db_path),
        topic=clean_topic,
        genre=genre,
        trigger_type=trigger_type,
        competitor_count=metrics["competitor_count"],
        genre_total_count=metrics["genre_total_count"],
        message=message,
        status_code=status_code,
        success=success,
        response_text=response_text,
    )

    return {
        "alert_id": record_id,
        "topic": clean_topic,
        "url": url,
        "genre": genre,
        "trigger_type": trigger_type,
        "status_code": status_code,
        "success": success,
        "response_text": response_text,
        "message": message,
        "metrics": metrics,
    }
