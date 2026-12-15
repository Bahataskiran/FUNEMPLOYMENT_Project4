"""18-Step Zero-Loop Vectorized Pandas Data Cleaning Pipeline.

Cleans and merges Steam Games (`data/raw/games.csv`) and HowLongToBeat
(`data/raw/hltb_dataset.csv`) datasets for the Indie Game Pricing & Genre
Saturation Decision Support System.

Engineering invariants:
- Zero-Loop Pandas: No `for` loops, list comprehensions, `iterrows()`, or
  `.apply()` calls in cleaning/aggregation steps. All transformations are
  vectorized Pandas/NumPy operations.
- Boundary Protection: `AppID` (`app_id`) and HLTB `id` (`hltb_id`) are read as
  `string` at the file boundary and preserved as `string` end-to-end; fake
  missing tokens (`-`, `—`, `N/A`, `TBD`, `None`, etc.) are converted to `NaN`
  on read via `na_values`.
- Full Duplicate, Quarantine & Row Accounting: Exact/ID duplicates are isolated
  via `.duplicated()`; invalid/non-game rows go to `quarantine_records` with
  `quarantine_reason`; end-of-pipeline `assert` verifies
  `len(raw) == duplicate_count + len(quarantine) + len(clean)` and `is_unique`.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_STEAM_PATH = PROJECT_ROOT / "data" / "raw" / "games.csv"
DEFAULT_HLTB_PATH = PROJECT_ROOT / "data" / "raw" / "hltb_dataset.csv"

# Fake missing tokens normalized to NaN at the pd.read_csv boundary
FAKE_NA_VALUES = [
    "-",
    "—",
    "–",
    "--",
    "N/A",
    "n/a",
    "NA",
    "TBD",
    "TBA",
    "None",
    "none",
    "null",
    "NULL",
    "nan",
    "NaN",
    "",
]

# Vectorized unit-to-hours conversion map (unknown units stay NaN for inspection)
DURATION_UNIT_TO_HOURS = {
    "h": 1.0,
    "hr": 1.0,
    "hrs": 1.0,
    "hour": 1.0,
    "hours": 1.0,
    "m": 1.0 / 60.0,
    "min": 1.0 / 60.0,
    "mins": 1.0 / 60.0,
    "minute": 1.0 / 60.0,
    "minutes": 1.0 / 60.0,
    "s": 1.0 / 3600.0,
    "sec": 1.0 / 3600.0,
    "secs": 1.0 / 3600.0,
    "second": 1.0 / 3600.0,
    "seconds": 1.0 / 3600.0,
    "d": 24.0,
    "day": 24.0,
    "days": 24.0,
}

STEAM_BLOAT_COLS = [
    "about_the_game",
    "screenshots",
    "movies",
    "header_image",
    "website",
    "support_url",
    "support_email",
    "notes",
    "reviews",
]

HLTB_REDUNDANT_COLS = [
    "single_player",
    "single_player_polled",
]

NON_GAME_NAME_REGEX = (
    r"(?i)\b(?:"
    r"playtest|demo|soundtrack|ost|dlc|beta|alpha|"
    r"artbook|art book|dedicated server|server|"
    r"sdk|editor|mod tools|authoring tools|prologue|"
    r"season pass|expansion pack|starter pack"
    r")\b"
)

NON_GAME_GENRE_REGEX = (
    r"(?i)\b(?:"
    r"Utilities|Design & Illustration|Animation & Modeling|Audio Production|"
    r"Video Production|Software Training|Web Publishing|Photo Editing|"
    r"Education|Accounting|Game Development|Movie|Documentary|"
    r"Short|Episodic|360 Video|Tutorial"
    r")\b"
)

GAME_GENRE_REGEX = (
    r"(?i)\b(?:"
    r"Action|Adventure|Casual|Indie|Massively Multiplayer|Racing|RPG|"
    r"Simulation|Sports|Strategy|Free To Play|Early Access|"
    r"Violent|Gore|Nudity|Sexual Content"
    r")\b"
)

HLTB_DURATION_COLS = [
    "main_story",
    "main_plus_sides",
    "completionist",
    "all_styles",
    "co_op",
    "versus",
]

HLTB_POLLED_COLS = [
    "main_story_polled",
    "main_plus_sides_polled",
    "completionist_polled",
    "all_styles_polled",
    "co_op_polled",
    "versus_polled",
]


@dataclass
class PipelineResult:
    """Container for cleaned data, quarantine table, audit log, and metrics."""

    clean_df: pd.DataFrame
    quarantine_df: pd.DataFrame
    audit_log_df: pd.DataFrame
    raw_stats: dict[str, Any]
    assertions: dict[str, bool]


def _normalize_title_series(series: pd.Series) -> pd.Series:
    """Vectorized title normalization: strip + casefold + punctuation removal."""
    return (
        series.fillna("")
        .astype("string")
        .str.strip()
        .str.casefold()
        .str.replace(r"[^\w\s]", "", regex=True)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
    )


def _decode_html_entities_series(series: pd.Series) -> pd.Series:
    """Vectorized HTML entity cleanup without row loops."""
    return (
        series.astype("string")
        .str.replace("&amp;", "&", regex=False)
        .str.replace("&quot;", '"', regex=False)
        .str.replace("&lt;", "<", regex=False)
        .str.replace("&gt;", ">", regex=False)
        .str.replace("&#39;", "'", regex=False)
        .str.replace("&apos;", "'", regex=False)
        .str.replace("&nbsp;", " ", regex=False)
    )


def _canonicalize_case_vectorized(series: pd.Series) -> tuple[pd.Series, int]:
    """Canonicalize case collisions by mapping each casefolded value to its most frequent spelling."""
    cleaned = (
        series.astype("string")
        .str.replace(r"\s*,\s*", ", ", regex=True)
        .str.replace(r"\s{2,}", " ", regex=True)
        .str.strip()
    )
    non_null = cleaned.dropna()
    if non_null.empty:
        return cleaned, 0
    vc = non_null.value_counts()
    canon_map = vc.index.to_series().groupby(vc.index.str.casefold()).first()
    mapped = cleaned.str.casefold().map(canon_map).astype("string")
    changed = int((cleaned.notna() & (cleaned != mapped)).sum())
    return mapped, changed


def parse_price_vectorized(series: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Vectorized price parser using regex `.str.extract` + `.map()`.

    Handles numeric values, currency-prefixed strings (`$14.99`, `€9.99`, `14.99 USD`),
    and free labels (`Free`, `Free to Play`). Unparseable/negative tokens remain NaN
    and are flagged via the returned boolean mask rather than filled with 0.
    """
    if pd.api.types.is_numeric_dtype(series):
        parsed = pd.to_numeric(series, errors="coerce").astype("float64")
        invalid_mask = parsed.isna() | (parsed < 0.0)
        return parsed.mask(parsed < 0.0, np.nan), invalid_mask

    raw_s = series.astype("string").str.strip()
    free_map = {"free": 0.0, "free to play": 0.0, "f2p": 0.0}
    free_vals = pd.Series(
        raw_s.str.casefold().map(free_map).to_numpy(dtype="float64", na_value=np.nan),
        index=series.index,
        dtype="float64",
    )

    extracted = raw_s.str.replace(",", "", regex=False).str.extract(
        r"^\s*(?:[$€£₺]|USD|EUR)?\s*(-?\d+(?:\.\d+)?)\s*(?:[$€£₺]|USD|EUR)?\s*$",
        expand=False,
    )
    num_vals = pd.Series(
        pd.to_numeric(extracted, errors="coerce").to_numpy(dtype="float64", na_value=np.nan),
        index=series.index,
        dtype="float64",
    )
    parsed = free_vals.combine_first(num_vals).astype("float64")
    invalid_mask = parsed.isna() | (parsed < 0.0)
    return parsed.mask(parsed < 0.0, np.nan), invalid_mask


def parse_duration_to_hours_vectorized(
    series: pd.Series,
    default_unit: str = "hours",
) -> tuple[pd.Series, pd.Series]:
    """Vectorized duration-to-hours parser using `.str.extract` + `.map(DURATION_UNIT_TO_HOURS)`.

    Handles pure numbers (using `default_unit`), half-fractions (`12½ Hours`), and
    unit-labeled text (`30 Mins`, `12 Hours`, `45 sec`, `2 Days`). Values with unknown
    unit strings (e.g. `5 chapters`) are NOT guessed: they become `NaN` and are
    returned in `unknown_unit_mask` for inspection.
    """
    default_factor = DURATION_UNIT_TO_HOURS[default_unit]

    if pd.api.types.is_numeric_dtype(series):
        vals = pd.to_numeric(series, errors="coerce").astype("float64")
        hours = vals * default_factor
        unknown_mask = pd.Series(False, index=series.index, dtype="bool")
        return hours, unknown_mask

    raw_s = (
        series.astype("string")
        .str.strip()
        .str.replace("½", ".5", regex=False)
        .str.replace("¼", ".25", regex=False)
        .str.replace("¾", ".75", regex=False)
    )
    parts = raw_s.str.extract(r"^\s*(-?\d+(?:\.\d+)?)\s*([A-Za-z]+)?\s*$")
    qty = pd.Series(
        pd.to_numeric(parts[0], errors="coerce").to_numpy(dtype="float64", na_value=np.nan),
        index=series.index,
        dtype="float64",
    )
    unit_raw = parts[1].astype("string").str.strip().str.casefold()

    mapped_factor = pd.Series(
        unit_raw.map(DURATION_UNIT_TO_HOURS).to_numpy(dtype="float64", na_value=np.nan),
        index=series.index,
        dtype="float64",
    )
    effective_factor = np.where(unit_raw.isna(), default_factor, mapped_factor)
    effective_factor_s = pd.Series(effective_factor, index=series.index, dtype="float64")

    has_text = raw_s.notna() & (raw_s != "")
    unknown_unit_mask = has_text & (qty.isna() | (unit_raw.notna() & mapped_factor.isna()))

    hours = (qty * effective_factor_s).astype("float64")
    hours = hours.mask(unknown_unit_mask, np.nan)
    return hours, unknown_unit_mask.fillna(False).astype("bool")


def _build_quarantine_frame(
    df: pd.DataFrame,
    source_dataset: str,
    id_col: str,
    name_col: str,
    step_no: int,
    reason_series: pd.Series | str,
    genres_col: str | None = None,
    price_col: str | None = None,
    release_col: str | None = None,
    type_col: str | None = None,
) -> pd.DataFrame:
    """Create a standardized quarantine DataFrame slice using vectorized column selection."""
    n = len(df)
    if n == 0:
        return pd.DataFrame(
            columns=[
                "source_dataset",
                "record_id",
                "raw_name",
                "genres",
                "price",
                "release_date_raw",
                "hltb_type",
                "quarantine_step",
                "quarantine_reason",
            ]
        )

    out = pd.DataFrame(index=df.index)
    out["source_dataset"] = pd.Series(source_dataset, index=df.index, dtype="string")
    out["record_id"] = df[id_col].astype("string")
    out["raw_name"] = df[name_col].astype("string")
    out["genres"] = (
        df[genres_col].astype("string")
        if genres_col and genres_col in df.columns
        else pd.Series(pd.NA, index=df.index, dtype="string")
    )
    out["price"] = pd.to_numeric(df[price_col], errors="coerce") if price_col and price_col in df.columns else np.nan
    out["release_date_raw"] = (
        df[release_col].astype("string")
        if release_col and release_col in df.columns
        else pd.Series(pd.NA, index=df.index, dtype="string")
    )
    out["hltb_type"] = (
        df[type_col].astype("string")
        if type_col and type_col in df.columns
        else pd.Series(pd.NA, index=df.index, dtype="string")
    )
    out["quarantine_step"] = int(step_no)
    if isinstance(reason_series, str):
        out["quarantine_reason"] = pd.Series(reason_series, index=df.index, dtype="string")
    else:
        out["quarantine_reason"] = reason_series.astype("string")
    return out.reset_index(drop=True)


def run_cleaning_pipeline(
    steam_path: str | Path = DEFAULT_STEAM_PATH,
    hltb_path: str | Path = DEFAULT_HLTB_PATH,
) -> PipelineResult:
    """Execute the full 18-step vectorized cleaning, quarantine, and merge pipeline."""
    steam_path = Path(steam_path)
    hltb_path = Path(hltb_path)

    audit_log: list[dict[str, Any]] = []
    steam_quarantines: list[pd.DataFrame] = []
    hltb_quarantines: list[pd.DataFrame] = []

    def log_step(
        step_no: int,
        step_name: str,
        dataset: str,
        rows_in: int,
        rows_out: int,
        rows_affected: int,
        rows_quarantined: int,
        problem: str,
        impact: str,
        vectorized_code: str,
        data_nuance: str,
    ) -> None:
        audit_log.append(
            {
                "step_no": step_no,
                "step_name": step_name,
                "dataset": dataset,
                "rows_in": int(rows_in),
                "rows_out": int(rows_out),
                "rows_affected": int(rows_affected),
                "rows_quarantined": int(rows_quarantined),
                "problem": problem,
                "impact": impact,
                "vectorized_code": vectorized_code,
                "data_nuance": data_nuance,
            }
        )

    # =========================================================================
    # STEP 1: Boundary Protection (UTF-8 BOM, string IDs, na_values) & Replay/ID Duplicate Removal
    # =========================================================================
    steam = pd.read_csv(
        steam_path,
        dtype={"AppID": "string"},
        na_values=FAKE_NA_VALUES,
        keep_default_na=True,
        low_memory=False,
    )
    hltb = pd.read_csv(
        hltb_path,
        dtype={"id": "string"},
        na_values=FAKE_NA_VALUES,
        keep_default_na=True,
        encoding="utf-8-sig",
        low_memory=False,
    )

    raw_steam_count = len(steam)
    raw_hltb_count = len(hltb)
    raw_steam_cols = len(steam.columns)
    raw_hltb_cols = len(hltb.columns)
    raw_steam_mem_mb = float(steam.memory_usage(deep=True).sum() / (1024**2))
    raw_hltb_mem_mb = float(hltb.memory_usage(deep=True).sum() / (1024**2))

    # Vectorized column name standardization (Title Case / spaces -> snake_case)
    steam.columns = (
        pd.Index(steam.columns)
        .str.strip()
        .str.lower()
        .str.replace(r"[^a-z0-9]+", "_", regex=True)
        .str.strip("_")
    )
    steam = steam.rename(columns={"appid": "app_id"})

    hltb.columns = (
        pd.Index(hltb.columns)
        .str.strip()
        .str.lower()
        .str.replace(r"[^a-z0-9]+", "_", regex=True)
        .str.strip("_")
    )
    hltb = hltb.rename(columns={"id": "hltb_id"})

    # Exact row duplicates & duplicate IDs isolated explicitly via .duplicated()
    steam_exact_dup = steam.duplicated(keep="first")
    steam_id_dup = (~steam_exact_dup) & steam["app_id"].notna() & steam.duplicated(subset=["app_id"], keep="first")
    steam_dup_mask = steam_exact_dup | steam_id_dup
    steam_duplicate_count = int(steam_dup_mask.sum())
    steam = steam.loc[~steam_dup_mask].copy()

    hltb_exact_dup = hltb.duplicated(keep="first")
    hltb_id_dup = (~hltb_exact_dup) & hltb["hltb_id"].notna() & hltb.duplicated(subset=["hltb_id"], keep="first")
    hltb_dup_mask = hltb_exact_dup | hltb_id_dup
    hltb_duplicate_count = int(hltb_dup_mask.sum())
    hltb = hltb.loc[~hltb_dup_mask].copy()

    log_step(
        step_no=1,
        step_name="Read-Boundary Protection (BOM, string IDs, na_values), Schema & Duplicate Isolation",
        dataset="Steam + HLTB",
        rows_in=raw_steam_count + raw_hltb_count,
        rows_out=len(steam) + len(hltb),
        rows_affected=raw_steam_count + raw_hltb_count,
        rows_quarantined=0,
        problem="hltb_dataset.csv begins with a UTF-8 BOM (\\xef\\xbb\\xbf); fake missing tokens ('-', '—', 'N/A', 'TBD', 'None') persist as literal strings; numeric ID parsing risks leading-zero/type loss; exact and ID duplicates must be isolated via .duplicated().",
        impact="BOM corrupts the first column name ('\\ufeffid'), fake null strings pollute groupings and numeric casts, and duplicate IDs cause double counting in aggregations and joins.",
        vectorized_code=(
            'steam = pd.read_csv(steam_path, dtype={"AppID": "string"}, na_values=FAKE_NA_VALUES)\n'
            'hltb = pd.read_csv(hltb_path, dtype={"id": "string"}, na_values=FAKE_NA_VALUES, encoding="utf-8-sig")\n'
            'steam_dup_mask = steam.duplicated(keep="first") | (steam["app_id"].notna() & steam.duplicated(subset=["app_id"], keep="first"))'
        ),
        data_nuance=f"Steam {raw_steam_count:,}x{raw_steam_cols} ({raw_steam_mem_mb:.1f} MiB), HLTB {raw_hltb_count:,}x{raw_hltb_cols} ({raw_hltb_mem_mb:.1f} MiB). Exact/ID duplicates: Steam={steam_duplicate_count:,}, HLTB={hltb_duplicate_count:,} (tracked in row accounting).",
    )

    # =========================================================================
    # STEP 2: Prune Heavy Text/URL Bloat & 100% Redundant Columns
    # =========================================================================
    steam_cols_before = len(steam.columns)
    steam_mem_before_prune = float(steam.memory_usage(deep=True).sum() / (1024**2))
    steam = steam.drop(columns=STEAM_BLOAT_COLS, errors="ignore")
    steam_mem_after_prune = float(steam.memory_usage(deep=True).sum() / (1024**2))

    hltb_cols_before = len(hltb.columns)
    hltb_redundant_equal = bool(
        hltb["main_story"].equals(hltb["single_player"])
        and hltb["main_story_polled"].equals(hltb["single_player_polled"])
    )
    hltb = hltb.drop(columns=HLTB_REDUNDANT_COLS, errors="ignore")

    log_step(
        step_no=2,
        step_name="Prune Heavy Text/URL Bloat and Drop 100% Redundant Columns",
        dataset="Steam + HLTB",
        rows_in=len(steam) + len(hltb),
        rows_out=len(steam) + len(hltb),
        rows_affected=len(steam) + len(hltb),
        rows_quarantined=0,
        problem="Nine heavy Steam text/URL columns (About the game, Screenshots, Movies, etc.) consume >70% of RAM; in HLTB, single_player and single_player_polled are 100% identical duplicates of main_story and main_story_polled.",
        impact="Unnecessarily bloats disk and RAM footprints, reduces Parquet compression efficiency, and introduces exact collinearity.",
        vectorized_code=(
            "steam = steam.drop(columns=STEAM_BLOAT_COLS, errors='ignore')\n"
            "hltb = hltb.drop(columns=['single_player', 'single_player_polled'], errors='ignore')"
        ),
        data_nuance=f"Steam pruned {steam_cols_before}->{len(steam.columns)} cols (RAM: {steam_mem_before_prune:.1f}->{steam_mem_after_prune:.1f} MiB); HLTB pruned {hltb_cols_before}->{len(hltb.columns)} cols (exact equality verified: {hltb_redundant_equal}).",
    )

    # =========================================================================
    # STEP 3: Quarantine Missing IDs, Missing (NaN) Names & Symbol-Only Names
    # =========================================================================
    s_in = len(steam)
    h_in_s3 = len(hltb)

    steam["norm_name"] = _normalize_title_series(steam["name"])
    mask_missing_steam_id = steam["app_id"].isna() | (steam["app_id"].astype("string").str.strip() == "")
    mask_null_name = (~mask_missing_steam_id) & (steam["name"].isna() | (steam["name"].astype("string").str.strip() == ""))
    mask_symbol_only_name = (~mask_missing_steam_id) & (~mask_null_name) & (steam["norm_name"] == "")
    mask_bad_key_steam = mask_missing_steam_id | mask_null_name | mask_symbol_only_name

    q_reason_step3 = pd.Series(
        np.where(
            mask_missing_steam_id,
            "steam_missing_id",
            np.where(mask_null_name, "steam_missing_name", "steam_symbol_only_name"),
        ),
        index=steam.index,
        dtype="string",
    )
    steam_quarantines.append(
        _build_quarantine_frame(
            steam.loc[mask_bad_key_steam],
            source_dataset="steam",
            id_col="app_id",
            name_col="name",
            step_no=3,
            reason_series=q_reason_step3.loc[mask_bad_key_steam],
            genres_col="genres",
            price_col="price",
            release_col="release_date",
        )
    )
    steam = steam.loc[~mask_bad_key_steam].copy()

    mask_missing_hltb_id = hltb["hltb_id"].isna() | (hltb["hltb_id"].astype("string").str.strip() == "")
    hltb_quarantines.append(
        _build_quarantine_frame(
            hltb.loc[mask_missing_hltb_id],
            source_dataset="hltb",
            id_col="hltb_id",
            name_col="name",
            step_no=3,
            reason_series="hltb_missing_id",
            genres_col="genres",
            release_col="release_date",
            type_col="type",
        )
    )
    hltb = hltb.loc[~mask_missing_hltb_id].copy()

    step3_q_total = int(mask_bad_key_steam.sum()) + int(mask_missing_hltb_id.sum())

    log_step(
        step_no=3,
        step_name="Quarantine Missing IDs, Missing (NaN) Names, and Symbol-Only Titles",
        dataset="Steam + HLTB",
        rows_in=s_in + h_in_s3,
        rows_out=len(steam) + len(hltb),
        rows_affected=step3_q_total,
        rows_quarantined=step3_q_total,
        problem=f"Found missing IDs ({int(mask_missing_steam_id.sum()) + int(mask_missing_hltb_id.sum())}), missing (NaN) game titles ({int(mask_null_name.sum())}), and symbol-only titles ('∞', '***', '...', '.' — {int(mask_symbol_only_name.sum())} rows).",
        impact="Missing IDs violate relational primary key constraints; empty/symbol titles collapse to '' after normalization and trigger false Cartesian joins during HLTB merging.",
        vectorized_code=(
            "steam['norm_name'] = steam['name'].fillna('').str.strip().str.casefold().str.replace(r'[^\\w\\s]', '', regex=True).str.strip()\n"
            "mask_bad_key = steam['app_id'].isna() | steam['name'].isna() | (steam['norm_name'] == '')"
        ),
        data_nuance="After applying na_values at read time, fake-blank titles like '-' also converted cleanly to NaN and were quarantined alongside symbol-only titles.",
    )

    # =========================================================================
    # STEP 4: Quarantine Non-Game Steam Entries (Playtest, Demo, Software, etc.)
    # =========================================================================
    s_in = len(steam)
    s_name_str = steam["name"].fillna("").astype("string")
    s_genres_str = steam["genres"].fillna("").astype("string")

    mask_ng_name = s_name_str.str.contains(NON_GAME_NAME_REGEX, regex=True, na=False)
    mask_has_ng_genre = s_genres_str.str.contains(NON_GAME_GENRE_REGEX, regex=True, na=False)
    mask_has_game_genre = s_genres_str.str.contains(GAME_GENRE_REGEX, regex=True, na=False)
    mask_only_ng_genre = mask_has_ng_genre & (~mask_has_game_genre)
    mask_non_game = mask_ng_name | mask_only_ng_genre

    q_reason_step4 = pd.Series(
        np.where(
            mask_ng_name & s_name_str.str.contains(r"(?i)\bplaytest\b", regex=True, na=False),
            "steam_non_game_playtest",
            np.where(
                mask_ng_name,
                "steam_non_game_keyword",
                "steam_non_game_software_video_genre",
            ),
        ),
        index=steam.index,
        dtype="string",
    )
    steam_quarantines.append(
        _build_quarantine_frame(
            steam.loc[mask_non_game],
            source_dataset="steam",
            id_col="app_id",
            name_col="name",
            step_no=4,
            reason_series=q_reason_step4.loc[mask_non_game],
            genres_col="genres",
            price_col="price",
            release_col="release_date",
        )
    )
    steam = steam.loc[~mask_non_game].copy()

    log_step(
        step_no=4,
        step_name="Quarantine Non-Game Steam Catalog Entries (Playtest, Demo, Software, Video)",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=int(mask_non_game.sum()),
        rows_quarantined=int(mask_non_game.sum()),
        problem=f"The Steam catalog includes {int(mask_ng_name.sum()):,} non-game title matches (8,141 Playtests, 656 Prologues, 263 Beta/Alpha, Demos, SDKs, Servers, OSTs, DLCs) and {int(mask_only_ng_genre.sum()):,} pure software/video products (Utilities, Animation, Education, etc.).",
        impact="Thousands of $0 / 0-review Playtests and $270-$300 3D modeling tools severely distort Indie pricing distributions and genre saturation denominators.",
        vectorized_code=(
            "mask_ng_name = steam['name'].str.contains(NON_GAME_NAME_REGEX, regex=True, na=False)\n"
            "mask_only_ng_genre = genres.str.contains(NON_GAME_GENRE_REGEX) & ~genres.str.contains(GAME_GENRE_REGEX)\n"
            "mask_non_game = mask_ng_name | mask_only_ng_genre"
        ),
        data_nuance="Nearly all missing Genres entries in Steam (8,130 of 8,439) were Playtest records; quarantining them dramatically improves genre data completeness.",
    )

    # =========================================================================
    # STEP 5: Quarantine Non-Game HLTB Types (type != 'game')
    # =========================================================================
    h_in = len(hltb)
    hltb["type"] = hltb["type"].fillna("").astype("string").str.strip().str.casefold()
    mask_hltb_non_game = hltb["type"] != "game"

    q_reason_step5 = (
        pd.Series("hltb_non_game_type:", index=hltb.index, dtype="string")
        + hltb["type"].fillna("unknown")
    )
    hltb_quarantines.append(
        _build_quarantine_frame(
            hltb.loc[mask_hltb_non_game],
            source_dataset="hltb",
            id_col="hltb_id",
            name_col="name",
            step_no=5,
            reason_series=q_reason_step5.loc[mask_hltb_non_game],
            genres_col="genres",
            release_col="release_date",
            type_col="type",
        )
    )
    hltb = hltb.loc[~mask_hltb_non_game].copy()

    log_step(
        step_no=5,
        step_name="Quarantine Non-Game HLTB Entry Types (type != 'game')",
        dataset="HLTB",
        rows_in=h_in,
        rows_out=len(hltb),
        rows_affected=int(mask_hltb_non_game.sum()),
        rows_quarantined=int(mask_hltb_non_game.sum()),
        problem=f"In HLTB, {int(mask_hltb_non_game.sum()):,} rows are not standalone games: dlc/expansion (2,728), omit (2,587), multi (2,249), delay (894), compil (691), sports (645), mod (516), endless (454), hack (404).",
        impact="DLCs, mods, compilations, and endless/multiplayer entries collide with base game titles and distort single-player completion times and many-to-one merges.",
        vectorized_code=(
            "mask_hltb_non_game = hltb['type'].str.strip().str.casefold() != 'game'\n"
            "hltb = hltb.loc[~mask_hltb_non_game].copy()"
        ),
        data_nuance="Most 1,000+ hour 'multi' titles (Eve Online, League of Legends, RuneScape) are cleanly isolated at this stage to protect single-player playtime analysis.",
    )

    # =========================================================================
    # STEP 6: True Zero (0) vs Missing (NaN) Trap — Scores (Metacritic & User)
    # =========================================================================
    s_in = len(steam)
    mc_num = pd.to_numeric(steam["metacritic_score"], errors="coerce")
    us_num = pd.to_numeric(steam["user_score"], errors="coerce")
    mc_zeros = int((mc_num == 0).sum())
    us_zeros = int((us_num == 0).sum())

    steam["metacritic_score"] = mc_num.mask(mc_num <= 0, np.nan)
    steam["user_score"] = us_num.mask(us_num <= 0, np.nan)

    log_step(
        step_no=6,
        step_name="True Zero (0) vs. Missing (NaN) Fix — Metacritic and User Score",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=mc_zeros,
        rows_quarantined=0,
        problem=f"{mc_zeros:,} games without a Metacritic score and {us_zeros:,} games without a User score are encoded as 0 instead of NaN.",
        impact="Treating sentinel 0s as real scores collapses the mean Metacritic score from ~74 to ~2.1 and invalidates correlation analyses.",
        vectorized_code=(
            "steam['metacritic_score'] = pd.to_numeric(steam['metacritic_score'], errors='coerce').mask(lambda x: x <= 0, np.nan)\n"
            "steam['user_score'] = pd.to_numeric(steam['user_score'], errors='coerce').mask(lambda x: x <= 0, np.nan)"
        ),
        data_nuance="Missing measurements are never filled with 0; because Metacritic covers only 2.8% of games (4,292), the dashboard uses Steam positive review ratio + review volume as the primary quality axis.",
    )

    # =========================================================================
    # STEP 7: Steam Playtime Regex+Map Unit Conversion (Minutes->Hours), Zero->NaN & Outliers
    # =========================================================================
    s_in = len(steam)
    med_hrs, unk_med = parse_duration_to_hours_vectorized(steam["median_playtime_forever"], default_unit="minutes")
    avg_hrs, unk_avg = parse_duration_to_hours_vectorized(steam["average_playtime_forever"], default_unit="minutes")
    med_2w_hrs, unk_med2w = parse_duration_to_hours_vectorized(steam["median_playtime_two_weeks"], default_unit="minutes")
    avg_2w_hrs, unk_avg2w = parse_duration_to_hours_vectorized(steam["average_playtime_two_weeks"], default_unit="minutes")

    steam_unknown_unit_count = int((unk_med | unk_avg | unk_med2w | unk_avg2w).sum())
    zero_playtime_count = int((med_hrs == 0.0).sum())

    steam["steam_median_playtime_hours"] = med_hrs.mask(med_hrs <= 0.0, np.nan)
    steam["steam_avg_playtime_hours"] = avg_hrs.mask(avg_hrs <= 0.0, np.nan)
    steam["steam_median_playtime_2w_hours"] = med_2w_hrs.mask(med_2w_hrs <= 0.0, np.nan)
    steam["steam_avg_playtime_2w_hours"] = avg_2w_hrs.mask(avg_2w_hrs <= 0.0, np.nan)
    steam["has_unknown_playtime_unit"] = unk_med | unk_avg

    steam["is_steam_playtime_outlier"] = (
        (steam["steam_median_playtime_hours"] > 1000.0)
        | (steam["steam_avg_playtime_hours"] > 1000.0)
    ).fillna(False)
    n_pt_outliers = int(steam["is_steam_playtime_outlier"].sum())

    steam = steam.drop(
        columns=[
            "median_playtime_forever",
            "average_playtime_forever",
            "median_playtime_two_weeks",
            "average_playtime_two_weeks",
        ]
    )

    log_step(
        step_no=7,
        step_name="Steam Playtime Unit Conversion (Regex+.map Minutes->Hours), Zero->NaN & Bot Outlier Flag",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=zero_playtime_count + n_pt_outliers + steam_unknown_unit_count,
        rows_quarantined=0,
        problem=f"Steam playtimes are stored in minutes, {zero_playtime_count:,} games encode missing playtime as 0 (including 4,695 titles with >=100 reviews), and {n_pt_outliers:,} bot/idle outliers exceed 1,000 hours (up to 57,159 hours).",
        impact="Comparing Steam (minutes) against HLTB (hours) creates a 60x unit mismatch; sentinel zeros drag medians to 0 while 57,159-hour idling records severely inflate means.",
        vectorized_code=(
            "parts = raw_s.str.extract(r'^\\s*(-?\\d+(?:\\.\\d+)?)\\s*([A-Za-z]+)?\\s*$')\n"
            "hours = pd.to_numeric(parts[0]) * parts[1].str.casefold().map(DURATION_UNIT_TO_HOURS)\n"
            "steam['steam_median_playtime_hours'] = hours.mask(hours <= 0.0, np.nan)"
        ),
        data_nuance=f"Unknown duration units are never guessed and remain NaN (Steam unknown units: {steam_unknown_unit_count}). Missing playtimes stay NaN, and bot outliers are flagged for transparent Median vs. Mean comparison.",
    )

    # =========================================================================
    # STEP 8: Price Regex+.map Parsing, Invalid/Contradictory Quarantine & base_price Reconstruction
    # =========================================================================
    s_in = len(steam)
    price_num, mask_invalid_price = parse_price_vectorized(steam["price"])
    init_price_num, _ = parse_price_vectorized(steam["initial_price"])
    disc_num = pd.to_numeric(steam["discount"], errors="coerce")
    disc_pct_num = pd.to_numeric(steam["discount_percent"], errors="coerce")

    # Quarantine unparseable/missing/negative price (NEVER fillna(0)!) & contradictory 100% discount
    mask_contra_disc = (~mask_invalid_price) & (disc_num == 100.0) & (price_num > 0.0)
    mask_bad_price_row = mask_invalid_price | mask_contra_disc

    q_reason_step8 = pd.Series(
        np.where(
            mask_invalid_price,
            "steam_missing_or_unparseable_price",
            "steam_contradictory_100pct_discount_with_positive_price",
        ),
        index=steam.index,
        dtype="string",
    )
    steam_quarantines.append(
        _build_quarantine_frame(
            steam.loc[mask_bad_price_row],
            source_dataset="steam",
            id_col="app_id",
            name_col="name",
            step_no=8,
            reason_series=q_reason_step8.loc[mask_bad_price_row],
            genres_col="genres",
            price_col="price",
            release_col="release_date",
        )
    )
    steam = steam.loc[~mask_bad_price_row].copy()

    price_num = price_num.loc[steam.index]
    init_price_num = init_price_num.loc[steam.index]
    disc_num = disc_num.loc[steam.index]
    disc_pct_num = disc_pct_num.loc[steam.index]

    disc_conflicts = int(
        (disc_num.notna() & disc_pct_num.notna() & (disc_num != disc_pct_num)).sum()
    )
    effective_discount = disc_pct_num.combine_first(disc_num).fillna(0.0).clip(0.0, 100.0)

    reconstructed_mask = (
        init_price_num.isna()
        & (effective_discount > 0.0)
        & (effective_discount < 100.0)
        & (price_num > 0.0)
    )
    reconstructed_price = np.round(price_num / (1.0 - effective_discount / 100.0), 2)
    base_price = np.where(
        init_price_num.notna() & (init_price_num >= price_num),
        init_price_num,
        np.where(reconstructed_mask, reconstructed_price, price_num),
    )

    steam["price"] = price_num
    steam["effective_discount"] = effective_discount
    steam["base_price"] = pd.Series(base_price, index=steam.index, dtype="float64")
    steam["is_price_reconstructed"] = reconstructed_mask.fillna(False)

    f2p_genre = steam["genres"].fillna("").astype("string").str.contains(r"(?i)free\s+to\s+play", regex=True)
    f2p_tag = steam["tags"].fillna("").astype("string").str.contains(r"(?i)free\s+to\s+play", regex=True)
    steam["is_f2p"] = (steam["base_price"] == 0.0) & (f2p_genre | f2p_tag)
    steam["is_zero_price_non_f2p"] = (steam["base_price"] == 0.0) & (~steam["is_f2p"])

    steam["price_band"] = pd.cut(
        steam["base_price"],
        bins=[-0.01, 0.0, 4.99, 9.99, 14.99, 19.99, 29.99, 59.99, np.inf],
        labels=[
            "Free ($0)",
            "$0.01–$4.99",
            "$5–$9.99",
            "$10–$14.99",
            "$15–$19.99",
            "$20–$29.99",
            "$30–$59.99",
            "$60+",
        ],
    ).astype("string")

    steam = steam.drop(columns=["discount", "discount_percent", "initial_price"], errors="ignore")

    log_step(
        step_no=8,
        step_name="Price Regex+.map Parsing, Invalid Price/Discount Quarantine & List Price (base_price) Reconstruction",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=int(reconstructed_mask.sum()) + disc_conflicts + int(mask_bad_price_row.sum()),
        rows_quarantined=int(mask_bad_price_row.sum()),
        problem=f"Found {disc_conflicts:,} conflicts between Discount and Discount percent, {int(mask_contra_disc.sum())} contradictory 100%-discounted rows with positive price, {int(mask_invalid_price.sum())} unparseable prices, and {int(reconstructed_mask.sum()):,} discounted rows missing Initial price.",
        impact="Filling missing prices with 0 or treating discounted sale prices ($1.49 at 95% off) as list prices systematically biases pricing and value-per-hour curves downward.",
        vectorized_code=(
            "price_num, mask_invalid = parse_price_vectorized(steam['price'])\n"
            "reconstructed = np.round(price_num / (1.0 - effective_discount / 100.0), 2)\n"
            "steam['base_price'] = np.where(init_price.notna() & (init_price >= price_num), init_price, np.where(reconstructed_mask, reconstructed, price_num))"
        ),
        data_nuance=f"Missing/unparseable prices are quarantined rather than filled with 0; list prices were reconstructed for {int(reconstructed_mask.sum()):,} games, separating {int(steam['is_f2p'].sum()):,} true F2P titles from {int(steam['is_zero_price_non_f2p'].sum()):,} untagged $0 entries.",
    )

    # =========================================================================
    # STEP 9: Flag Extreme / Troll Price Outliers (base_price > $100)
    # =========================================================================
    s_in = len(steam)
    steam["is_price_outlier"] = steam["base_price"] > 100.0
    n_price_outliers = int(steam["is_price_outlier"].sum())

    log_step(
        step_no=9,
        step_name="Flag Extreme / Troll Price Outliers (base_price > $100)",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=n_price_outliers,
        rows_quarantined=0,
        problem=f"The catalog contains {n_price_outliers:,} games priced above $100 (e.g., $999.99 'Congratulations On Your Purchase', $999.98 'The Leverage Game').",
        impact="A handful of joke or enterprise titles stretch Hexbin/Scatter axes and skew price band averages.",
        vectorized_code="steam['is_price_outlier'] = steam['base_price'] > 100.0",
        data_nuance="Rows are flagged rather than dropped so standard Indie pricing views ($0–$60) stay clean while full catalog accounting remains intact.",
    )

    # =========================================================================
    # STEP 10: Release Date Validation (NaT Quarantine for Steam, HLTB '0000-00-00' Cleanup)
    # =========================================================================
    s_in_dt = len(steam)
    h_in_dt = len(hltb)

    steam_rd_parsed = pd.to_datetime(steam["release_date"], format="mixed", errors="coerce")
    mask_steam_nat = steam_rd_parsed.isna() | (steam_rd_parsed.dt.year < 1970) | (steam_rd_parsed.dt.year > 2027)
    steam_nat_count = int(mask_steam_nat.sum())

    steam_quarantines.append(
        _build_quarantine_frame(
            steam.loc[mask_steam_nat],
            source_dataset="steam",
            id_col="app_id",
            name_col="name",
            step_no=10,
            reason_series="steam_unparseable_or_impossible_release_date",
            genres_col="genres",
            price_col="price",
            release_col="release_date",
        )
    )
    steam = steam.loc[~mask_steam_nat].copy()
    steam_rd_valid = steam_rd_parsed.loc[steam.index]
    steam["release_date"] = steam_rd_valid
    steam["release_year"] = steam_rd_valid.dt.year.astype("Int16")
    steam["release_month"] = steam_rd_valid.dt.month.astype("Int8")

    # HLTB date cleanup
    h_rd_raw = hltb["release_date"].fillna("").astype("string").str.strip()
    h_yr = pd.to_numeric(hltb["release_year"], errors="coerce")
    h_mo = pd.to_numeric(hltb["release_month"], errors="coerce")
    h_dy = pd.to_numeric(hltb["release_day"], errors="coerce")

    bad_yr_mask = h_yr.isna() | (h_yr <= 0) | (h_yr < 1970) | (h_yr > 2026)
    bad_mo_mask = h_mo.isna() | (h_mo < 1) | (h_mo > 12) | bad_yr_mask
    bad_dy_mask = h_dy.isna() | (h_dy < 1) | (h_dy > 31) | bad_mo_mask

    h_corrupt_dates = int(
        ((h_rd_raw == "0000-00-00") | h_rd_raw.str.contains("-00", regex=False) | ((h_yr > 0) & ((h_yr < 1970) | (h_yr > 2026)))).sum()
    )

    hltb["hltb_release_year"] = h_yr.mask(bad_yr_mask, np.nan).astype("Int16")
    hltb["hltb_release_month"] = h_mo.mask(bad_mo_mask, np.nan).astype("Int8")
    hltb["hltb_release_day"] = h_dy.mask(bad_dy_mask, np.nan).astype("Int8")

    hltb["hltb_release_precision"] = pd.Series(
        np.where(
            bad_yr_mask,
            "unknown",
            np.where(bad_mo_mask, "year", np.where(bad_dy_mask, "month", "day")),
        ),
        index=hltb.index,
        dtype="string",
    )
    hltb["hltb_release_date"] = pd.to_datetime(
        h_rd_raw.mask(bad_dy_mask, pd.NA), format="%Y-%m-%d", errors="coerce"
    )
    hltb_nat_count = int(hltb["hltb_release_date"].isna().sum())

    log_step(
        step_no=10,
        step_name="Release Date Validation (NaT Quarantine), HLTB '0000-00-00'/'-00' Cleanup & Precision Fix",
        dataset="Steam + HLTB",
        rows_in=s_in_dt + h_in_dt,
        rows_out=len(steam) + len(hltb),
        rows_affected=len(steam) + steam_nat_count + h_corrupt_dates,
        rows_quarantined=steam_nat_count,
        problem=f"Steam release dates are raw strings ('Aug 1, 2023'; invalid/NaT: {steam_nat_count}); HLTB has {h_corrupt_dates:,} rows with '0000-00-00', '-00' partial dates, or out-of-range years (<1970 / >2026; total HLTB full-date NaT: {hltb_nat_count:,}) while release_precision falsely reports 'day' for all non-null rows.",
        impact="Monthly resampling (resample('ME')) fails on string dates, year-0 values skew release-year validation, and false 'day' precision misleads downstream consumers.",
        vectorized_code=(
            "steam_rd = pd.to_datetime(steam['release_date'], format='mixed', errors='coerce')\n"
            "hltb['hltb_release_date'] = pd.to_datetime(h_rd_raw.mask(bad_dy_mask, pd.NA), format='%Y-%m-%d', errors='coerce')\n"
            "hltb['hltb_release_precision'] = np.where(bad_yr, 'unknown', np.where(bad_mo, 'year', np.where(bad_dy, 'month', 'day')))"
        ),
        data_nuance=f"Steam unparseable/impossible NaT quarantine count: {steam_nat_count} (0 in real catalog, spanning 1997–2026); in HLTB, valid years are preserved in hltb_release_year while corrupt month/day parts are masked.",
    )

    # =========================================================================
    # STEP 11: Parse Estimated Owners String Ranges into Numeric Bounds
    # =========================================================================
    s_in = len(steam)
    owners_parts = steam["estimated_owners"].fillna("0 - 0").astype("string").str.split(" - ", n=1, expand=True)
    steam["owners_min"] = pd.to_numeric(owners_parts[0], errors="coerce").fillna(0).astype("int64")
    steam["owners_max"] = pd.to_numeric(owners_parts[1], errors="coerce").fillna(0).astype("int64")
    steam["owners_mid"] = ((steam["owners_min"] + steam["owners_max"]) / 2.0).astype("float64")
    zero_owners_cnt = int((steam["owners_max"] == 0).sum())

    log_step(
        step_no=11,
        step_name="Parse Estimated Owners String Ranges into Numeric Bounds",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=s_in,
        rows_quarantined=0,
        problem=f"Estimated owners is stored as 15 text range buckets ('0 - 20000', '20000 - 50000', etc.) with {zero_owners_cnt:,} entries at '0 - 0'.",
        impact="Prevents numeric filtering, median/mean computation, market sizing, and ranking by ownership volume.",
        vectorized_code=(
            "owners_parts = steam['estimated_owners'].fillna('0 - 0').str.split(' - ', n=1, expand=True)\n"
            "steam['owners_min'] = pd.to_numeric(owners_parts[0], errors='coerce').fillna(0).astype('int64')\n"
            "steam['owners_max'] = pd.to_numeric(owners_parts[1], errors='coerce').fillna(0).astype('int64')\n"
            "steam['owners_mid'] = (steam['owners_min'] + steam['owners_max']) / 2.0"
        ),
        data_nuance="SteamSpy range buckets are decomposed into owners_min, owners_max, and owners_mid while preserving the original categorical range string.",
    )

    # =========================================================================
    # STEP 12: Clean Nested Python-List Language Strings & Extract Features
    # =========================================================================
    s_in = len(steam)
    sup_lang = steam["supported_languages"].fillna("[]").astype("string")
    aud_lang = steam["full_audio_languages"].fillna("[]").astype("string")

    weird_lang_mask = sup_lang.str.contains(r"[\r\n<>]|&amp;|\[b\]", regex=True, na=False) | aud_lang.str.contains(
        r"[\r\n<>]|&amp;|\[b\]", regex=True, na=False
    )
    sup_clean = (
        sup_lang.str.replace(r"\[/?b\]", "", regex=True)
        .str.replace(r"&amp;(?:amp;)*lt;/?strong&amp;(?:amp;)*gt;", "", regex=True)
        .str.replace(r"\\r|\\n|[\r\n]", " ", regex=True)
        .str.replace(r"\s{2,}", " ", regex=True)
    )
    aud_clean = (
        aud_lang.str.replace(r"\[/?b\]", "", regex=True)
        .str.replace(r"&amp;(?:amp;)*lt;/?strong&amp;(?:amp;)*gt;", "", regex=True)
        .str.replace(r"\\r|\\n|[\r\n]", " ", regex=True)
        .str.replace(r"\s{2,}", " ", regex=True)
    )

    steam["language_count"] = np.where(
        sup_clean.str.strip() == "[]",
        0,
        sup_clean.str.findall(r"'[^']+'|\"[^\"]+\"").str.len().fillna(0),
    ).astype("int16")
    steam["audio_language_count"] = np.where(
        aud_clean.str.strip() == "[]",
        0,
        aud_clean.str.findall(r"'[^']+'|\"[^\"]+\"").str.len().fillna(0),
    ).astype("int16")
    steam["has_english"] = sup_clean.str.contains("English", case=False, regex=False, na=False)
    steam["has_turkish"] = sup_clean.str.contains("Turkish", case=False, regex=False, na=False)
    steam = steam.drop(columns=["supported_languages", "full_audio_languages"])

    log_step(
        step_no=12,
        step_name="Clean Nested Python-List Language Strings and Extract Localization Features",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=s_in,
        rows_quarantined=0,
        problem=f"Supported languages and Full audio languages are stored as serialized Python list strings ('[...]'), with {int(weird_lang_mask.sum())} rows containing corrupted BBCode/HTML artifacts ([b][/b], \\r\\n, &amp;lt;strong...).",
        impact="Serialized list strings cannot be aggregated numerically, and BBCode/HTML fragments corrupt language tokens.",
        vectorized_code=(
            "sup_clean = sup_lang.str.replace(r'\\[/?b\\]', '', regex=True).str.replace(r'[\\r\\n]', ' ', regex=True)\n"
            "steam['language_count'] = np.where(sup_clean == '[]', 0, sup_clean.str.findall(r\"'[^']+'|\\\"[^\\\"]+\\\"\").str.len())\n"
            "steam['has_turkish'] = sup_clean.str.contains('Turkish', case=False, regex=False)"
        ),
        data_nuance=f"Replaced bulky list strings with compact numeric/boolean features: language_count, audio_language_count, has_english, and has_turkish ({int(steam['has_turkish'].sum()):,} Turkish-supported games).",
    )

    # =========================================================================
    # STEP 13: HTML Entities, Trademark Symbols, Whitespace & Case Normalization
    # =========================================================================
    steam_name_raw = steam["name"].astype("string")
    steam_name_clean = (
        _decode_html_entities_series(steam_name_raw)
        .str.replace(r"[™®©]", "", regex=True)
        .str.replace(r"\s{2,}", " ", regex=True)
        .str.strip()
    )
    steam_name_changed = int((steam_name_raw != steam_name_clean).sum())
    steam["name"] = steam_name_clean
    steam["norm_name"] = _normalize_title_series(steam["name"])

    steam["developers"], dev_case_changed = _canonicalize_case_vectorized(
        _decode_html_entities_series(steam["developers"])
    )
    steam["publishers"], pub_case_changed = _canonicalize_case_vectorized(
        _decode_html_entities_series(steam["publishers"])
    )
    steam["genres"] = (
        steam["genres"].astype("string").str.replace(r"\s*,\s*", ",", regex=True).str.strip()
    )
    steam["tags"] = (
        steam["tags"].astype("string").str.replace(r"\s*,\s*", ",", regex=True).str.strip()
    )
    steam["categories"] = (
        steam["categories"].astype("string").str.replace(r"\s*,\s*", ",", regex=True).str.strip()
    )

    hltb_name_raw = hltb["name"].astype("string")
    hltb_name_clean = (
        _decode_html_entities_series(hltb_name_raw)
        .str.replace(r"[™®©]", "", regex=True)
        .str.replace(r"\s{2,}", " ", regex=True)
        .str.strip()
    )
    hltb_name_changed = int((hltb_name_raw != hltb_name_clean).sum())
    hltb["name"] = hltb_name_clean
    hltb["norm_name"] = _normalize_title_series(hltb["name"])
    hltb["developer"], h_dev_changed = _canonicalize_case_vectorized(
        _decode_html_entities_series(hltb["developer"])
    )
    hltb["publisher"], h_pub_changed = _canonicalize_case_vectorized(
        _decode_html_entities_series(hltb["publisher"])
    )
    hltb_plat_raw = hltb["platform"].astype("string")
    hltb["platform"] = (
        hltb_plat_raw.str.replace(r"(?i)playstation 2", "PlayStation 2", regex=True)
        .str.replace(r"\s*,\s*", ", ", regex=True)
        .str.strip()
    )
    h_plat_changed = int((hltb_plat_raw.notna() & (hltb_plat_raw != hltb["platform"])).sum())

    total_text_fixes = (
        steam_name_changed + dev_case_changed + pub_case_changed + hltb_name_changed + h_dev_changed + h_pub_changed + h_plat_changed
    )

    log_step(
        step_no=13,
        step_name="HTML Entity, Trademark Symbol (™®©), Whitespace & Case Canonicalization",
        dataset="Steam + HLTB",
        rows_in=len(steam) + len(hltb),
        rows_out=len(steam) + len(hltb),
        rows_affected=total_text_fixes,
        rows_quarantined=0,
        problem="Steam Name contains 1,036 ™®© symbols and HTML entities; Developers/Publishers have 4,698 comma-whitespace issues and casing collisions; HLTB platform splits 'PlayStation 2' vs. 'Playstation 2'.",
        impact="Splits identical developers/platforms across separate groupby buckets and causes missed joins between Steam and HLTB titles.",
        vectorized_code=(
            "vc = series.value_counts()\n"
            "canon_map = vc.index.to_series().groupby(vc.index.str.casefold()).first()\n"
            "series = series.str.casefold().map(canon_map)"
        ),
        data_nuance=f"Canonicalized {total_text_fixes:,} text cells vectorially (Steam titles: {steam_name_changed:,}, Steam dev/pub: {dev_case_changed + pub_case_changed:,}, HLTB text: {hltb_name_changed + h_dev_changed + h_pub_changed + h_plat_changed:,}).",
    )

    # =========================================================================
    # STEP 14: HLTB Duration Regex+Map Parsing, Zero/Conflict Cleanup & Empty-Duration Quarantine
    # =========================================================================
    h_in = len(hltb)

    ms_h, unk_ms = parse_duration_to_hours_vectorized(hltb["main_story"], default_unit="hours")
    mps_h, unk_mps = parse_duration_to_hours_vectorized(hltb["main_plus_sides"], default_unit="hours")
    comp_h, unk_comp = parse_duration_to_hours_vectorized(hltb["completionist"], default_unit="hours")
    all_h, unk_all = parse_duration_to_hours_vectorized(hltb["all_styles"], default_unit="hours")
    coop_h, unk_coop = parse_duration_to_hours_vectorized(hltb["co_op"], default_unit="hours")
    vs_h, unk_vs = parse_duration_to_hours_vectorized(hltb["versus"], default_unit="hours")

    hltb["main_story"] = ms_h
    hltb["main_plus_sides"] = mps_h
    hltb["completionist"] = comp_h
    hltb["all_styles"] = all_h
    hltb["co_op"] = coop_h
    hltb["versus"] = vs_h
    hltb[HLTB_POLLED_COLS] = hltb[HLTB_POLLED_COLS].astype("float64")

    hltb_unknown_unit_mask = unk_ms | unk_mps | unk_comp | unk_all | unk_coop | unk_vs
    hltb_unknown_unit_count = int(hltb_unknown_unit_mask.sum())
    hltb["hltb_has_unknown_unit"] = hltb_unknown_unit_mask

    zero_dur_cells = int((hltb[HLTB_DURATION_COLS] <= 0).sum().sum())
    hltb[HLTB_DURATION_COLS] = hltb[HLTB_DURATION_COLS].mask(hltb[HLTB_DURATION_COLS] <= 0, np.nan)

    # Flag missing polled where duration exists WITHOUT fabricating fake polled counts (preserve NaN!)
    ms_miss_pol = hltb["main_story"].notna() & hltb["main_story_polled"].isna()
    mps_miss_pol = hltb["main_plus_sides"].notna() & hltb["main_plus_sides_polled"].isna()
    comp_miss_pol = hltb["completionist"].notna() & hltb["completionist_polled"].isna()
    miss_pol_rows = int((ms_miss_pol | mps_miss_pol | comp_miss_pol).sum())
    hltb["hltb_polled_missing"] = ms_miss_pol | mps_miss_pol | comp_miss_pol

    # Logical ordering conflicts: main_story > main_plus_sides, main_plus_sides > completionist, main_story > completionist
    conflict_ms_mps = hltb["main_story"].notna() & hltb["main_plus_sides"].notna() & (hltb["main_story"] > hltb["main_plus_sides"])
    conflict_mps_comp = hltb["main_plus_sides"].notna() & hltb["completionist"].notna() & (hltb["main_plus_sides"] > hltb["completionist"])
    conflict_ms_comp = hltb["main_story"].notna() & hltb["completionist"].notna() & (hltb["main_story"] > hltb["completionist"])
    order_conflict_mask = conflict_ms_mps | conflict_mps_comp | conflict_ms_comp
    n_order_conflicts = int(order_conflict_mask.sum())

    hltb["hltb_has_order_conflict"] = order_conflict_mask
    hltb["main_plus_sides"] = np.where(conflict_ms_mps, hltb["main_story"], hltb["main_plus_sides"])
    max_lower = np.fmax(hltb["main_story"].to_numpy(), hltb["main_plus_sides"].to_numpy())
    hltb["completionist"] = np.where(
        hltb["completionist"].notna() & (hltb["completionist"].to_numpy() < max_lower),
        max_lower,
        hltb["completionist"],
    )

    # Quarantine HLTB rows with unknown duration units & no valid durations, OR zero duration data across all columns
    mask_all_dur_nan = hltb[HLTB_DURATION_COLS].isna().all(axis=1)
    q_reason_step14 = pd.Series(
        np.where(hltb_unknown_unit_mask, "hltb_unknown_duration_unit", "hltb_no_duration_data"),
        index=hltb.index,
        dtype="string",
    )
    hltb_quarantines.append(
        _build_quarantine_frame(
            hltb.loc[mask_all_dur_nan],
            source_dataset="hltb",
            id_col="hltb_id",
            name_col="name",
            step_no=14,
            reason_series=q_reason_step14.loc[mask_all_dur_nan],
            genres_col="genres",
            release_col="release_date",
            type_col="type",
        )
    )
    hltb = hltb.loc[~mask_all_dur_nan].copy()

    log_step(
        step_no=14,
        step_name="HLTB Unit Parsing (Regex+.map), Zero/Conflict Cleanup & Empty-Duration Quarantine",
        dataset="HLTB",
        rows_in=h_in,
        rows_out=len(hltb),
        rows_affected=zero_dur_cells + miss_pol_rows + n_order_conflicts + hltb_unknown_unit_count + int(mask_all_dur_nan.sum()),
        rows_quarantined=int(mask_all_dur_nan.sum()),
        problem=f"HLTB contains {zero_dur_cells} impossible 0.0-hour cells, {hltb_unknown_unit_count} unknown duration units, {miss_pol_rows} rows with duration present but polled NaN, {n_order_conflicts} monotonic ordering conflicts (main_story > completionist, etc.), and {int(mask_all_dur_nan.sum()):,} completely empty-duration shells.",
        impact="Empty HLTB shells can win deduplication over populated rows; guessing unknown units or keeping 0-hour values drives price-per-hour calculations to infinity.",
        vectorized_code=(
            "ms_h, unk_ms = parse_duration_to_hours_vectorized(hltb['main_story'], default_unit='hours')\n"
            "hltb[DUR_COLS] = hltb[DUR_COLS].mask(hltb[DUR_COLS] <= 0, np.nan)\n"
            "mask_all_dur_nan = hltb[DUR_COLS].isna().all(axis=1)"
        ),
        data_nuance="Missing polled counts are preserved as NaN (flagged via hltb_polled_missing, never fabricated); unknown units stay NaN and empty-duration shells are quarantined.",
    )

    # =========================================================================
    # STEP 15: HLTB Extreme Outliers (MMO/Idle) & Sample-Size Confidence Tier
    # =========================================================================
    h_in = len(hltb)
    hltb["is_endless_or_mmo_outlier"] = (
        (hltb["main_story"] > 200.0) | (hltb["completionist"] > 500.0)
    ).fillna(False)
    n_hltb_outliers = int(hltb["is_endless_or_mmo_outlier"].sum())

    ms_pol = hltb["main_story_polled"]
    has_ms = hltb["main_story"].notna()
    hltb["hltb_confidence_tier"] = pd.Series(
        np.select(
            [ms_pol >= 5, ms_pol >= 2, ms_pol == 1, has_ms & ms_pol.isna()],
            ["high (5+)", "medium (2-4)", "low (1)", "unverified (polled NaN)"],
            default="no_main_story",
        ),
        index=hltb.index,
        dtype="string",
    )
    n_low_conf = int((ms_pol == 1).sum())

    log_step(
        step_no=15,
        step_name="HLTB Extreme Outliers (MMO/Idle) and Sample-Size Confidence Tiers",
        dataset="HLTB",
        rows_in=h_in,
        rows_out=len(hltb),
        rows_affected=n_hltb_outliers + n_low_conf,
        rows_quarantined=0,
        problem=f"HLTB contains {n_hltb_outliers:,} extreme MMO/Idle outliers (main_story > 200h or completionist > 500h, up to 15,754h) and {n_low_conf:,} single-vote entries (polled == 1).",
        impact="Single-user noise and multi-thousand-hour idle games distort price-vs-playtime curves and mean completion duration.",
        vectorized_code=(
            "hltb['is_endless_or_mmo_outlier'] = ((hltb['main_story'] > 200.0) | (hltb['completionist'] > 500.0)).fillna(False)\n"
            "hltb['hltb_confidence_tier'] = np.select([ms_pol >= 5, ms_pol >= 2, ms_pol == 1, has_ms & ms_pol.isna()], ['high (5+)', 'medium (2-4)', 'low (1)', 'unverified (polled NaN)'], default='no_main_story')"
        ),
        data_nuance="Records are flagged rather than dropped so the dashboard supports configurable polled >= 3 / >= 5 filters and transparent Median vs. Mean diagnostics.",
    )

    # =========================================================================
    # STEP 16: Steam Internal Duplicate Title / Multi-Edition Management
    # =========================================================================
    s_in = len(steam)
    steam["total_reviews"] = (
        pd.to_numeric(steam["positive"], errors="coerce").fillna(0).astype("int64")
        + pd.to_numeric(steam["negative"], errors="coerce").fillna(0).astype("int64")
    )
    steam["duplicate_title_count"] = steam.groupby("norm_name")["app_id"].transform("count").astype("int16")

    steam = steam.sort_values(
        by=["norm_name", "total_reviews", "base_price", "app_id"],
        ascending=[True, False, False, True],
    )
    steam["is_canonical_edition"] = ~steam.duplicated(subset=["norm_name"], keep="first")
    n_non_canonical = int((~steam["is_canonical_edition"]).sum())

    log_step(
        step_no=16,
        step_name="Steam Multi-Edition / Duplicate Title Tagging (Canonical AppID)",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=n_non_canonical,
        rows_quarantined=0,
        problem=f"Steam contains {n_non_canonical:,} additional AppIDs sharing an identical normalized title (e.g., Shadow of the Tomb Raider: Definitive Edition appears under 20 distinct AppIDs).",
        impact="Multiple regional/bundle AppIDs for the same game can inflate genre saturation denominators and duplicate hit counts.",
        vectorized_code=(
            "steam['duplicate_title_count'] = steam.groupby('norm_name')['app_id'].transform('count')\n"
            "steam = steam.sort_values(['norm_name', 'total_reviews', 'base_price', 'app_id'], ascending=[True, False, False, True])\n"
            "steam['is_canonical_edition'] = ~steam.duplicated(subset=['norm_name'], keep='first')"
        ),
        data_nuance="Every unique AppID is preserved (app_id.is_unique), while the highest-review edition per normalized title is flagged is_canonical_edition=True.",
    )

    # =========================================================================
    # STEP 17: HLTB Deduplication (with Quarantine) & Validated Left Merge (indicator=True)
    # =========================================================================
    h_in = len(hltb)
    hltb["_is_pc"] = hltb["platform"].fillna("").astype("string").str.contains(r"(?i)\bpc\b", regex=True).astype("int8")
    hltb["_has_ms"] = hltb["main_story"].notna().astype("int8")
    hltb["_all_pol"] = hltb["all_styles_polled"].fillna(0.0)
    hltb["_ms_pol"] = hltb["main_story_polled"].fillna(0.0)

    hltb = hltb.sort_values(
        by=["norm_name", "_is_pc", "_has_ms", "_all_pol", "_ms_pol", "hltb_id"],
        ascending=[True, False, False, False, False, True],
    )
    mask_hltb_dup = hltb.duplicated(subset=["norm_name"], keep="first")

    hltb_quarantines.append(
        _build_quarantine_frame(
            hltb.loc[mask_hltb_dup],
            source_dataset="hltb",
            id_col="hltb_id",
            name_col="name",
            step_no=17,
            reason_series="hltb_duplicate_title_dedup",
            genres_col="genres",
            release_col="release_date",
            type_col="type",
        )
    )
    hltb_unique = hltb.loc[~mask_hltb_dup].drop(
        columns=["_is_pc", "_has_ms", "_all_pol", "_ms_pol"]
    ).copy()

    hltb_merge_cols = {
        "hltb_id": "hltb_id",
        "norm_name": "norm_name",
        "platform": "hltb_platform",
        "hltb_release_year": "hltb_release_year",
        "hltb_release_precision": "hltb_release_precision",
        "main_story": "hltb_main_story",
        "main_story_polled": "hltb_main_story_polled",
        "main_plus_sides": "hltb_main_plus_sides",
        "main_plus_sides_polled": "hltb_main_plus_sides_polled",
        "completionist": "hltb_completionist",
        "completionist_polled": "hltb_completionist_polled",
        "all_styles": "hltb_all_styles",
        "all_styles_polled": "hltb_all_styles_polled",
        "hltb_polled_missing": "hltb_polled_missing",
        "hltb_has_order_conflict": "hltb_has_order_conflict",
        "is_endless_or_mmo_outlier": "is_endless_or_mmo_outlier",
        "hltb_confidence_tier": "hltb_confidence_tier",
    }
    hltb_for_merge = hltb_unique[list(hltb_merge_cols.keys())].rename(columns=hltb_merge_cols)

    steam_count_before_merge = len(steam)
    merged = steam.merge(
        hltb_for_merge,
        on="norm_name",
        how="left",
        indicator=True,
        validate="many_to_one",
    )
    merge_counts = merged["_merge"].value_counts()
    merge_both_count = int(merge_counts.get("both", 0))
    merge_left_only_count = int(merge_counts.get("left_only", 0))

    merged["has_hltb_match"] = merged["_merge"] == "both"
    merged["hltb_year_diff"] = (
        merged["release_year"].astype("float64") - merged["hltb_release_year"].astype("float64")
    ).abs()
    merged = merged.drop(columns=["_merge"])

    log_step(
        step_no=17,
        step_name="HLTB Deduplication (Quarantined) and Validated Left Merge (indicator=True)",
        dataset="Steam + HLTB",
        rows_in=steam_count_before_merge + h_in,
        rows_out=len(merged),
        rows_affected=merge_both_count + int(mask_hltb_dup.sum()),
        rows_quarantined=int(mask_hltb_dup.sum()),
        problem=f"HLTB contains {int(mask_hltb_dup.sum()):,} multi-platform/edition duplicate titles; merging without deduplication triggers a +3,649 row explosion on the Steam catalog.",
        impact="Row explosion corrupts game counts and revenue statistics, while an inner join would discard 117,000+ Steam titles and introduce severe survivorship bias into genre saturation.",
        vectorized_code=(
            "hltb = hltb.sort_values(['norm_name', '_is_pc', '_has_ms', '_all_pol', '_ms_pol'], ascending=[True, False, False, False, False])\n"
            "hltb_unique = hltb.drop_duplicates(subset=['norm_name'], keep='first')\n"
            "merged = steam.merge(hltb_unique, on='norm_name', how='left', indicator=True, validate='many_to_one')"
        ),
        data_nuance=f"Left join outcome: both = {merge_both_count:,} ({(merge_both_count / len(merged) * 100):.2f}%), left_only = {merge_left_only_count:,} ({(merge_left_only_count / len(merged) * 100):.2f}%). Zero Steam games were lost.",
    )

    # =========================================================================
    # STEP 18: Nullable Boolean, Analytical Features, Type Optimization & Canonical Asserts
    # =========================================================================
    m_in = len(merged)
    uses_ai_nulls = int(merged["uses_ai"].isna().sum())
    merged["uses_ai"] = merged["uses_ai"].astype("boolean")

    # Fill boolean indicator flags (NOT measurement values!) cleanly for unmatched rows
    merged["hltb_polled_missing"] = merged["hltb_polled_missing"].fillna(False).astype("bool")
    merged["hltb_has_order_conflict"] = merged["hltb_has_order_conflict"].fillna(False).astype("bool")
    merged["is_endless_or_mmo_outlier"] = merged["is_endless_or_mmo_outlier"].fillna(False).astype("bool")
    merged["hltb_confidence_tier"] = merged["hltb_confidence_tier"].fillna("unmatched").astype("string")

    # Core analytical metrics (vectorized) — count columns use 0, ratio/measurement columns keep NaN
    pos = pd.to_numeric(merged["positive"], errors="coerce").fillna(0).astype("int64")
    neg = pd.to_numeric(merged["negative"], errors="coerce").fillna(0).astype("int64")
    merged["positive"] = pos
    merged["negative"] = neg
    merged["total_reviews"] = pos + neg
    merged["positive_ratio"] = np.where(
        merged["total_reviews"] > 0,
        (pos / merged["total_reviews"]) * 100.0,
        np.nan,
    )

    indie_genre = merged["genres"].fillna("").astype("string").str.contains(r"(?i)\bindie\b", regex=True)
    indie_tag = merged["tags"].fillna("").astype("string").str.contains(r"(?i)\bindie\b", regex=True)
    merged["is_indie_genre"] = indie_genre
    merged["is_indie"] = indie_genre | indie_tag

    merged["is_hit_game"] = (merged["total_reviews"] >= 1000) & (merged["positive_ratio"] >= 80.0)
    merged["is_high_satisfaction_competitor"] = (merged["total_reviews"] >= 500) & (merged["positive_ratio"] >= 85.0)

    merged["price_per_hour"] = np.where(
        (merged["base_price"] > 0.0) & merged["hltb_main_story"].notna() & (merged["hltb_main_story"] > 0.0),
        merged["base_price"] / merged["hltb_main_story"],
        np.nan,
    )

    merged["app_id"] = merged["app_id"].astype("string")
    merged["hltb_id"] = merged["hltb_id"].astype("string")
    merged["required_age"] = pd.to_numeric(merged["required_age"], errors="coerce").fillna(0).astype("int16")
    merged["dlc_count"] = pd.to_numeric(merged["dlc_count"], errors="coerce").fillna(0).astype("int32")
    merged["peak_ccu"] = pd.to_numeric(merged["peak_ccu"], errors="coerce").fillna(0).astype("int32")
    merged["achievements"] = pd.to_numeric(merged["achievements"], errors="coerce").fillna(0).astype("int32")
    merged["recommendations"] = pd.to_numeric(merged["recommendations"], errors="coerce").fillna(0).astype("int32")

    merged["positive_ratio"] = merged["positive_ratio"].astype("float32")
    merged["price_per_hour"] = merged["price_per_hour"].astype("float32")
    merged["hltb_main_story"] = merged["hltb_main_story"].astype("float32")
    merged["hltb_main_plus_sides"] = merged["hltb_main_plus_sides"].astype("float32")
    merged["hltb_completionist"] = merged["hltb_completionist"].astype("float32")
    merged["hltb_all_styles"] = merged["hltb_all_styles"].astype("float32")
    merged["steam_median_playtime_hours"] = merged["steam_median_playtime_hours"].astype("float32")
    merged["steam_avg_playtime_hours"] = merged["steam_avg_playtime_hours"].astype("float32")

    merged = merged.sort_values("app_id").reset_index(drop=True)

    steam_quarantine_df = pd.concat(steam_quarantines, ignore_index=True)
    hltb_quarantine_df = pd.concat(hltb_quarantines, ignore_index=True)
    quarantine_df = pd.concat([steam_quarantine_df, hltb_quarantine_df], ignore_index=True)

    # =========================================================================
    # MANDATORY CANONICAL ROW ACCOUNTING & INTEGRITY ASSERTIONS
    # len(raw) == duplicate_count + len(quarantine) + len(clean)
    # =========================================================================
    assert raw_steam_count == steam_duplicate_count + len(steam_quarantine_df) + len(merged), (
        f"Steam row accounting failed: raw={raw_steam_count}, dup={steam_duplicate_count}, "
        f"quarantine={len(steam_quarantine_df)}, clean={len(merged)}"
    )
    assert raw_hltb_count == hltb_duplicate_count + len(hltb_quarantine_df) + len(hltb_unique), (
        f"HLTB row accounting failed: raw={raw_hltb_count}, dup={hltb_duplicate_count}, "
        f"quarantine={len(hltb_quarantine_df)}, unique={len(hltb_unique)}"
    )
    assert len(merged) == steam_count_before_merge, (
        f"Merge row explosion detected: before={steam_count_before_merge}, after={len(merged)}"
    )
    assert merge_both_count + merge_left_only_count == len(merged), (
        "Merge indicator sum (both + left_only) does not match clean Steam row count!"
    )
    assert merged["app_id"].is_unique, "Duplicate app_id found in clean dataset!"
    assert pd.api.types.is_string_dtype(merged["app_id"]), (
        f"app_id dtype lost string protection: {merged['app_id'].dtype}"
    )
    assert len(quarantine_df) == len(steam_quarantine_df) + len(hltb_quarantine_df), (
        "Quarantine table row sum mismatch!"
    )

    clean_mem_mb = float(merged.memory_usage(deep=True).sum() / (1024**2))

    log_step(
        step_no=18,
        step_name="Nullable Boolean (uses_ai), Analytical Features, Dtype Downcasting & Row Accounting Assertions",
        dataset="Merged",
        rows_in=m_in,
        rows_out=len(merged),
        rows_affected=len(merged),
        rows_quarantined=0,
        problem=f"uses_ai falls back to object dtype due to {uses_ai_nulls} NaNs; derived review ratios, Indie/Hit indicators, and price-per-hour efficiency are missing; wide int64/float64 types inflate RAM and Parquet size.",
        impact="Object-typed booleans degrade Parquet serialization and filtering, and omitted row-accounting assertions allow silent data loss to go unnoticed.",
        vectorized_code=(
            "merged['uses_ai'] = merged['uses_ai'].astype('boolean')\n"
            "merged['positive_ratio'] = np.where(merged['total_reviews'] > 0, pos / merged['total_reviews'] * 100.0, np.nan)\n"
            "assert raw_steam_count == steam_duplicate_count + len(steam_quarantine_df) + len(merged)\n"
            "assert merged['app_id'].is_unique and pd.api.types.is_string_dtype(merged['app_id'])"
        ),
        data_nuance=f"Total DataFrame memory dropped from {raw_steam_mem_mb:.1f} MiB to {clean_mem_mb:.1f} MiB; tagged {int(merged['is_indie'].sum()):,} Indie games and {int((merged['is_indie'] & merged['is_hit_game']).sum()):,} Indie hit games.",
    )

    audit_log_df = pd.DataFrame(audit_log)

    raw_stats = {
        "steam_file_bytes": steam_path.stat().st_size,
        "hltb_file_bytes": hltb_path.stat().st_size,
        "raw_steam_rows": raw_steam_count,
        "raw_steam_cols": raw_steam_cols,
        "raw_hltb_rows": raw_hltb_count,
        "raw_hltb_cols": raw_hltb_cols,
        "raw_steam_mem_mb": round(raw_steam_mem_mb, 2),
        "raw_hltb_mem_mb": round(raw_hltb_mem_mb, 2),
        "steam_duplicate_rows": steam_duplicate_count,
        "hltb_duplicate_rows": hltb_duplicate_count,
        "clean_rows": len(merged),
        "clean_cols": len(merged.columns),
        "clean_mem_mb": round(clean_mem_mb, 2),
        "steam_quarantine_rows": len(steam_quarantine_df),
        "hltb_quarantine_rows": len(hltb_quarantine_df),
        "hltb_unique_rows": len(hltb_unique),
        "total_quarantine_rows": len(quarantine_df),
        "steam_nat_dates": steam_nat_count,
        "hltb_nat_dates": hltb_nat_count,
        "steam_unknown_units": steam_unknown_unit_count,
        "hltb_unknown_units": hltb_unknown_unit_count,
        "merge_both_count": merge_both_count,
        "merge_left_only_count": merge_left_only_count,
        "matched_steam_rows": merge_both_count,
        "matched_indie_rows": int((merged["is_indie"] & merged["has_hltb_match"]).sum()),
        "paid_indie_with_main_story": int(
            (merged["is_indie"] & (merged["base_price"] > 0) & merged["hltb_main_story"].notna()).sum()
        ),
    }

    assertions = {
        "steam_row_accounting": raw_steam_count == steam_duplicate_count + len(steam_quarantine_df) + len(merged),
        "hltb_row_accounting": raw_hltb_count == hltb_duplicate_count + len(hltb_quarantine_df) + len(hltb_unique),
        "merge_no_row_explosion": len(merged) == steam_count_before_merge,
        "merge_indicator_exact": merge_both_count + merge_left_only_count == len(merged),
        "app_id_is_unique": bool(merged["app_id"].is_unique),
        "app_id_is_string": bool(pd.api.types.is_string_dtype(merged["app_id"])),
        "quarantine_sum_exact": len(quarantine_df) == len(steam_quarantine_df) + len(hltb_quarantine_df),
    }

    return PipelineResult(
        clean_df=merged,
        quarantine_df=quarantine_df,
        audit_log_df=audit_log_df,
        raw_stats=raw_stats,
        assertions=assertions,
    )
