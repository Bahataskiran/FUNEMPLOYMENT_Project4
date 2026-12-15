"""Storage layer: Parquet export and SQLite relational warehouse builder.

Writes:
- `data/processed/indie_games.parquet` (pyarrow, index=False, app_id preserved as string)
- `data/processed/indie_games.db` (SQLite with 5 tables: games, game_genres,
  quarantine_records, cleaning_audit_log, alert_history)
- `data/processed/pipeline_meta.json` (pipeline summary stats and assertion status)
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import pandas as pd

from src.pipeline.cleaner import PROJECT_ROOT, PipelineResult

DEFAULT_PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
DEFAULT_PARQUET_PATH = DEFAULT_PROCESSED_DIR / "indie_games.parquet"
DEFAULT_DB_PATH = DEFAULT_PROCESSED_DIR / "indie_games.db"
DEFAULT_META_PATH = DEFAULT_PROCESSED_DIR / "pipeline_meta.json"

ALERT_HISTORY_DDL = """
CREATE TABLE IF NOT EXISTS alert_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    topic TEXT NOT NULL,
    genre TEXT NOT NULL,
    trigger_type TEXT NOT NULL,
    competitor_count INTEGER NOT NULL,
    genre_total_count INTEGER NOT NULL,
    message TEXT NOT NULL,
    status_code INTEGER,
    success INTEGER NOT NULL,
    response_text TEXT
)
"""


def build_game_genres_table(clean_df: pd.DataFrame) -> pd.DataFrame:
    """Create normalized `game_genres` table via vectorized `.str.split(',').explode()`."""
    base_cols = [
        "app_id",
        "genres",
        "is_indie",
        "is_canonical_edition",
        "release_year",
        "base_price",
        "price_band",
        "total_reviews",
        "positive_ratio",
        "is_hit_game",
        "is_high_satisfaction_competitor",
    ]
    sub = clean_df[base_cols].copy()
    sub = sub.loc[sub["genres"].notna() & (sub["genres"].astype("string").str.strip() != "")].copy()
    sub["genre"] = sub["genres"].astype("string").str.split(",")
    exploded = sub.drop(columns=["genres"]).explode("genre", ignore_index=True)
    exploded["genre"] = exploded["genre"].astype("string").str.strip()
    exploded = exploded.loc[exploded["genre"] != ""].reset_index(drop=True)
    exploded["app_id"] = exploded["app_id"].astype("string")
    return exploded


def save_parquet(
    clean_df: pd.DataFrame,
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
) -> Path:
    """Persist cleaned dataset to Parquet with pyarrow while preserving string `app_id`."""
    parquet_path = Path(parquet_path)
    parquet_path.parent.mkdir(parents=True, exist_ok=True)

    df_out = clean_df.copy()
    df_out["app_id"] = df_out["app_id"].astype("string")
    if "hltb_id" in df_out.columns:
        df_out["hltb_id"] = df_out["hltb_id"].astype("string")

    df_out.to_parquet(
        parquet_path,
        engine="pyarrow",
        index=False,
        compression="snappy",
    )
    return parquet_path


def save_sqlite(
    result: PipelineResult,
    db_path: str | Path = DEFAULT_DB_PATH,
) -> dict[str, int]:
    """Build SQLite database with games, game_genres, quarantine_records, cleaning_audit_log, alert_history."""
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    games_sql = result.clean_df.copy()
    games_sql["app_id"] = games_sql["app_id"].astype("string")
    if "hltb_id" in games_sql.columns:
        games_sql["hltb_id"] = games_sql["hltb_id"].astype("string")
    if "release_date" in games_sql.columns:
        games_sql["release_date"] = pd.to_datetime(games_sql["release_date"], errors="coerce").dt.strftime("%Y-%m-%d")
    if "uses_ai" in games_sql.columns:
        games_sql["uses_ai"] = games_sql["uses_ai"].astype("Int8")

    game_genres_df = build_game_genres_table(result.clean_df)

    with sqlite3.connect(db_path) as conn:
        # Preserve existing alert_history if present; create if missing
        conn.execute(ALERT_HISTORY_DDL)

        games_sql.to_sql(
            "games",
            conn,
            if_exists="replace",
            index=False,
            dtype={"app_id": "TEXT", "hltb_id": "TEXT"},
        )
        game_genres_df.to_sql(
            "game_genres",
            conn,
            if_exists="replace",
            index=False,
            dtype={"app_id": "TEXT", "genre": "TEXT"},
        )
        result.quarantine_df.to_sql(
            "quarantine_records",
            conn,
            if_exists="replace",
            index=False,
            dtype={"record_id": "TEXT", "source_dataset": "TEXT", "quarantine_reason": "TEXT"},
        )
        result.audit_log_df.to_sql(
            "cleaning_audit_log",
            conn,
            if_exists="replace",
            index=False,
        )

        # Helpful indexes for fast UI/SQL queries
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_games_app_id ON games(app_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_games_indie_price ON games(is_indie, base_price)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_game_genres_genre ON game_genres(genre)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_game_genres_app_id ON game_genres(app_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_quarantine_reason ON quarantine_records(quarantine_reason)")
        conn.commit()

        alert_count = int(conn.execute("SELECT COUNT(*) FROM alert_history").fetchone()[0])

    return {
        "games": len(games_sql),
        "game_genres": len(game_genres_df),
        "quarantine_records": len(result.quarantine_df),
        "cleaning_audit_log": len(result.audit_log_df),
        "alert_history": alert_count,
    }


def save_metadata(
    result: PipelineResult,
    parquet_path: Path,
    db_path: Path,
    table_counts: dict[str, int],
    meta_path: str | Path = DEFAULT_META_PATH,
) -> Path:
    """Save pipeline statistics, assertions, and storage sizes to JSON."""
    meta_path = Path(meta_path)
    meta_path.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {
        "raw_stats": result.raw_stats,
        "assertions": result.assertions,
        "table_counts": table_counts,
        "parquet_file_bytes": parquet_path.stat().st_size,
        "db_file_bytes": db_path.stat().st_size,
    }
    meta_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    return meta_path


def persist_all(
    result: PipelineResult,
    parquet_path: str | Path = DEFAULT_PARQUET_PATH,
    db_path: str | Path = DEFAULT_DB_PATH,
    meta_path: str | Path = DEFAULT_META_PATH,
) -> dict[str, Any]:
    """Persist Parquet, SQLite database, and metadata JSON."""
    p_path = save_parquet(result.clean_df, parquet_path=parquet_path)
    table_counts = save_sqlite(result, db_path=db_path)
    m_path = save_metadata(result, parquet_path=p_path, db_path=Path(db_path), table_counts=table_counts, meta_path=meta_path)
    return {
        "parquet_path": str(p_path),
        "db_path": str(db_path),
        "meta_path": str(m_path),
        "table_counts": table_counts,
        "parquet_file_bytes": p_path.stat().st_size,
        "db_file_bytes": Path(db_path).stat().st_size,
    }
