"""Steam Data Cleaning Pipeline (Stage 1: Steps 1-4, 6-9, 11-13, 16).

Implements boundary protection, duplicate isolation, non-game quarantine,
true-zero vs. NaN fixes, price reconstruction, owner/language feature extraction,
text canonicalization, and multi-edition tagging for Steam Games (`games.csv`).

Note: HLTB cleaning, duration unit parsing, left-merge, and full dual-dataset
assertions are integrated in Stage 2 (Mehmet Baha).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_STEAM_PATH = PROJECT_ROOT / "data" / "raw" / "games.csv"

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
    hltb_path: str | Path | None = None,
) -> PipelineResult:
    """Execute Stage 1 vectorized Steam cleaning steps (Steps 1-4, 6-9, 11-13, 16)."""
    del hltb_path  # Integrated in Stage 2 (HLTB & Merge pipeline)
    steam_path = Path(steam_path)

    audit_log: list[dict[str, Any]] = []
    steam_quarantines: list[pd.DataFrame] = []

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
    # STEP 1: Boundary Protection (string AppID, na_values), Schema & Duplicate Isolation
    # =========================================================================
    steam = pd.read_csv(
        steam_path,
        dtype={"AppID": "string"},
        na_values=FAKE_NA_VALUES,
        keep_default_na=True,
        low_memory=False,
    )

    raw_steam_count = len(steam)
    raw_steam_cols = len(steam.columns)
    raw_steam_mem_mb = float(steam.memory_usage(deep=True).sum() / (1024**2))

    steam.columns = (
        pd.Index(steam.columns)
        .str.strip()
        .str.lower()
        .str.replace(r"[^a-z0-9]+", "_", regex=True)
        .str.strip("_")
    )
    steam = steam.rename(columns={"appid": "app_id"})

    steam_exact_dup = steam.duplicated(keep="first")
    steam_id_dup = (~steam_exact_dup) & steam["app_id"].notna() & steam.duplicated(subset=["app_id"], keep="first")
    steam_dup_mask = steam_exact_dup | steam_id_dup
    steam_duplicate_count = int(steam_dup_mask.sum())
    steam = steam.loc[~steam_dup_mask].copy()

    log_step(
        step_no=1,
        step_name="Okuma Sınırı Koruması (string AppID, na_values), Şema ve Kopya Ayrımı",
        dataset="Steam",
        rows_in=raw_steam_count,
        rows_out=len(steam),
        rows_affected=raw_steam_count,
        rows_quarantined=0,
        problem="Sahte boşluklar ('-', '—', 'N/A', 'TBD', 'None') string olarak kalabiliyor; AppID sayısal okunduğunda tip/başta sıfır kaybı riski taşır ve tam/ID kopyalarının ayrılması gerekir.",
        impact="Sahte boşluklar grup ve sayısal analizleri kirletir, kopya ID'ler sayım ve birleştirmelerde çift sayım yaratır.",
        vectorized_code=(
            'steam = pd.read_csv(steam_path, dtype={"AppID": "string"}, na_values=FAKE_NA_VALUES)\n'
            'steam_dup_mask = steam.duplicated(keep="first") | (steam["app_id"].notna() & steam.duplicated(subset=["app_id"], keep="first"))'
        ),
        data_nuance=f"Steam {raw_steam_count:,}x{raw_steam_cols} ({raw_steam_mem_mb:.1f} MiB). Tam/ID kopyası: {steam_duplicate_count:,}.",
    )

    # =========================================================================
    # STEP 2: Prune Heavy Steam Text/URL Bloat Columns
    # =========================================================================
    steam_cols_before = len(steam.columns)
    steam_mem_before_prune = float(steam.memory_usage(deep=True).sum() / (1024**2))
    steam = steam.drop(columns=STEAM_BLOAT_COLS, errors="ignore")
    steam_mem_after_prune = float(steam.memory_usage(deep=True).sum() / (1024**2))

    log_step(
        step_no=2,
        step_name="Ağır Metin/URL Şişkinliğini Budama",
        dataset="Steam",
        rows_in=len(steam),
        rows_out=len(steam),
        rows_affected=len(steam),
        rows_quarantined=0,
        problem="About the game ve Screenshots gibi 9 ağır metin/URL sütunu Steam RAM'inin >%70'ini tüketiyor.",
        impact="Disk ve RAM tüketimi gereksiz şişer, Parquet sıkıştırma kazanımı düşer.",
        vectorized_code="steam = steam.drop(columns=STEAM_BLOAT_COLS, errors='ignore')",
        data_nuance=f"Steam {steam_cols_before}->{len(steam.columns)} sütun (RAM: {steam_mem_before_prune:.1f}->{steam_mem_after_prune:.1f} MiB).",
    )

    # =========================================================================
    # STEP 3: Quarantine Missing IDs, Missing (NaN) Names & Symbol-Only Names
    # =========================================================================
    s_in = len(steam)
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

    log_step(
        step_no=3,
        step_name="Eksik ID, Eksik (NaN) ve Sadece Sembol İçeren Steam İsimlerini Karantinaya Alma",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=int(mask_bad_key_steam.sum()),
        rows_quarantined=int(mask_bad_key_steam.sum()),
        problem=f"Eksik ID ({int(mask_missing_steam_id.sum())}), eksik oyun adı ({int(mask_null_name.sum())}) ve yalnızca sembol içeren ad ({int(mask_symbol_only_name.sum())}) bulundu.",
        impact="Boş/sembol anahtarlar birleştirme aşamasında sahte eşleşmelere yol açar.",
        vectorized_code="mask_bad_key = steam['app_id'].isna() | steam['name'].isna() | (steam['norm_name'] == '')",
        data_nuance="na_values sonrası sahte boşluk isimler de güvenli biçimde karantinaya ayrıldı.",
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
        step_name="Steam Oyun Dışı Katalog Kayıtlarını Karantinaya Alma",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=int(mask_non_game.sum()),
        rows_quarantined=int(mask_non_game.sum()),
        problem=f"Oyun olmayan {int(mask_ng_name.sum()):,} isim-desenli kayıt ve {int(mask_only_ng_genre.sum()):,} saf yazılım/video ürünü bulundu.",
        impact="Playtest ve pahalı 3D yazılımlar Indie fiyat dağılımını ve tür doygunluğu paydasını bozar.",
        vectorized_code="mask_non_game = mask_ng_name | (mask_has_ng_genre & ~mask_has_game_genre)",
        data_nuance="Eksik Genres kayıtlarının büyük bölümü Playtest kayıtlarından kaynaklanıyordu.",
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
        step_name="Gerçek Sıfır (0) vs. Eksik (NaN) Düzeltmesi — Metacritic ve User Score",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=mc_zeros,
        rows_quarantined=0,
        problem=f"Metacritic puanı olmayan {mc_zeros:,} ve User score'u olmayan {us_zeros:,} oyun 0 kodlanmış.",
        impact="Sahte 0 değerleri ortalama puanları yapay olarak çökertir.",
        vectorized_code="steam['metacritic_score'] = pd.to_numeric(steam['metacritic_score'], errors='coerce').mask(lambda x: x <= 0, np.nan)",
        data_nuance="Eksik ölçüm verilerine fillna(0) uygulanmaz; NaN olarak korunur.",
    )

    # =========================================================================
    # STEP 7: Steam Playtime Zero->NaN, Minutes->Hours Conversion & Bot Outliers
    # =========================================================================
    s_in = len(steam)
    med_min = pd.to_numeric(steam["median_playtime_forever"], errors="coerce")
    avg_min = pd.to_numeric(steam["average_playtime_forever"], errors="coerce")
    med_2w_min = pd.to_numeric(steam["median_playtime_two_weeks"], errors="coerce")
    avg_2w_min = pd.to_numeric(steam["average_playtime_two_weeks"], errors="coerce")

    zero_playtime_count = int((med_min == 0).sum())
    steam["steam_median_playtime_hours"] = med_min.mask(med_min <= 0, np.nan) / 60.0
    steam["steam_avg_playtime_hours"] = avg_min.mask(avg_min <= 0, np.nan) / 60.0
    steam["steam_median_playtime_2w_hours"] = med_2w_min.mask(med_2w_min <= 0, np.nan) / 60.0
    steam["steam_avg_playtime_2w_hours"] = avg_2w_min.mask(avg_2w_min <= 0, np.nan) / 60.0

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
        step_name="Steam Oynama Süresi Sıfır->NaN, Dakika->Saat Dönüşümü ve Bot Bayrağı",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=zero_playtime_count + n_pt_outliers,
        rows_quarantined=0,
        problem=f"Steam süreleri dakika cinsinden, {zero_playtime_count:,} satırda 0 kodlanmış ve {n_pt_outliers:,} bot/idle uç değeri (>1,000 saat) içeriyor.",
        impact="Dakika birimi saat verileriyle 60x hata yaratır; bot uç değerleri ortalamayı aşırı şişirir.",
        vectorized_code="steam['steam_median_playtime_hours'] = med_min.mask(med_min <= 0, np.nan) / 60.0",
        data_nuance="Eksik süreler NaN korundu; aşırı uç değerler bayraklandı.",
    )

    # =========================================================================
    # STEP 8: Price Regex+.map Parsing, Invalid/Contradictory Quarantine & base_price Reconstruction
    # =========================================================================
    s_in = len(steam)
    price_num, mask_invalid_price = parse_price_vectorized(steam["price"])
    init_price_num, _ = parse_price_vectorized(steam["initial_price"])
    disc_num = pd.to_numeric(steam["discount"], errors="coerce")
    disc_pct_num = pd.to_numeric(steam["discount_percent"], errors="coerce")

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

    disc_conflicts = int((disc_num.notna() & disc_pct_num.notna() & (disc_num != disc_pct_num)).sum())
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
            "Ücretsiz ($0)",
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
        step_name="Fiyat Regex+.map Ayrıştırma, Hatalı Fiyat/İndirim Karantinası ve Liste Fiyatı Rekonstrüksiyonu",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=int(reconstructed_mask.sum()) + disc_conflicts + int(mask_bad_price_row.sum()),
        rows_quarantined=int(mask_bad_price_row.sum()),
        problem=f"İndirim çelişkileri ({disc_conflicts:,}), çelişkili %100 indirim ({int(mask_contra_disc.sum())}) ve Initial price eksik indirimli kayıtlar ({int(reconstructed_mask.sum()):,}) bulundu.",
        impact="İndirimli anlık fiyat liste fiyatı gibi işlenirse fiyat analizleri aşağı sapar.",
        vectorized_code="reconstructed = np.round(price_num / (1.0 - effective_discount / 100.0), 2)",
        data_nuance="Eksik/bozuk fiyata 0 basılmadı, karantinaya alındı; F2P oyunlar ayrıştırıldı.",
    )

    # =========================================================================
    # STEP 9: Flag Extreme / Troll Price Outliers (base_price > $100)
    # =========================================================================
    s_in = len(steam)
    steam["is_price_outlier"] = steam["base_price"] > 100.0
    n_price_outliers = int(steam["is_price_outlier"].sum())

    log_step(
        step_no=9,
        step_name="Aşırı / Troll Fiyat Aykırı Değerlerini İşaretleme (base_price > $100)",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=n_price_outliers,
        rows_quarantined=0,
        problem=f"Liste fiyatı $100 üzerinde {n_price_outliers:,} uç kayıt mevcut.",
        impact="Grafik eksenlerini ve fiyat ortalamalarını bozar.",
        vectorized_code="steam['is_price_outlier'] = steam['base_price'] > 100.0",
        data_nuance="Satırlar silinmeden bayraklandı.",
    )

    # =========================================================================
    # STEP 11: Parse Estimated Owners String Ranges into Numeric Bounds
    # =========================================================================
    s_in = len(steam)
    owners_parts = steam["estimated_owners"].fillna("0 - 0").astype("string").str.split(" - ", n=1, expand=True)
    steam["owners_min"] = pd.to_numeric(owners_parts[0], errors="coerce").fillna(0).astype("int64")
    steam["owners_max"] = pd.to_numeric(owners_parts[1], errors="coerce").fillna(0).astype("int64")
    steam["owners_mid"] = ((steam["owners_min"] + steam["owners_max"]) / 2.0).astype("float64")

    log_step(
        step_no=11,
        step_name="Estimated Owners Metin Aralığını Sayısal Sütunlara Ayrıştırma",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=s_in,
        rows_quarantined=0,
        problem="Estimated owners sütunu sayısal değil, metin aralıklarından oluşuyor.",
        impact="Sahiplik tahminleri üzerinde sayısal istatistik yapılamaz.",
        vectorized_code="owners_parts = steam['estimated_owners'].fillna('0 - 0').str.split(' - ', n=1, expand=True)",
        data_nuance="Alt sınır, üst sınır ve orta nokta (owners_mid) sayısallaştırıldı.",
    )

    # =========================================================================
    # STEP 12: Clean Nested Python-List Language Strings & Extract Features
    # =========================================================================
    s_in = len(steam)
    sup_lang = steam["supported_languages"].fillna("[]").astype("string")
    aud_lang = steam["full_audio_languages"].fillna("[]").astype("string")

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
        step_name="İç İçe Python Listesi Dil Sütunlarını Temizleme ve Öznitelik Türetme",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=s_in,
        rows_quarantined=0,
        problem="Dil sütunları Python liste stringi biçiminde ve BBCode/HTML kaçışları içeriyor.",
        impact="Doğrudan sayısal dil analizi yapılamaz.",
        vectorized_code="steam['has_turkish'] = sup_clean.str.contains('Turkish', case=False, regex=False)",
        data_nuance="language_count, audio_language_count, has_english ve has_turkish üretildi.",
    )

    # =========================================================================
    # STEP 13: Steam HTML Entities, Trademark Symbols, Whitespace & Case Normalization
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
    steam["genres"] = steam["genres"].astype("string").str.replace(r"\s*,\s*", ",", regex=True).str.strip()
    steam["tags"] = steam["tags"].astype("string").str.replace(r"\s*,\s*", ",", regex=True).str.strip()
    steam["categories"] = steam["categories"].astype("string").str.replace(r"\s*,\s*", ",", regex=True).str.strip()

    total_text_fixes = steam_name_changed + dev_case_changed + pub_case_changed

    log_step(
        step_no=13,
        step_name="Steam HTML Entity, Marka Sembolü (™®©), Boşluk ve Büyük-Küçük Harf Standardizasyonu",
        dataset="Steam",
        rows_in=len(steam),
        rows_out=len(steam),
        rows_affected=total_text_fixes,
        rows_quarantined=0,
        problem="Steam Name, Developers ve Publishers sütunlarında ™®©, HTML entity ve büyük-küçük harf çakışmaları var.",
        impact="Aynı geliştirici/yayıncı farklı gruplara bölünür ve isim eşleşmeleri bozulur.",
        vectorized_code="canon_map = vc.index.to_series().groupby(vc.index.str.casefold()).first()",
        data_nuance=f"Toplam {total_text_fixes:,} Steam metin hücresi kanonikleştirildi.",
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
        step_name="Steam İçi Aynı İsimli Çoklu Sürüm/AppID Yönetimi",
        dataset="Steam",
        rows_in=s_in,
        rows_out=len(steam),
        rows_affected=n_non_canonical,
        rows_quarantined=0,
        problem=f"Steam'de aynı normalize oyun adına sahip {n_non_canonical:,} ek AppID kaydı bulunuyor.",
        impact="Çoklu sürüm AppID'leri tür doygunluğunda mükerrer sayıma yol açabilir.",
        vectorized_code="steam['is_canonical_edition'] = ~steam.duplicated(subset=['norm_name'], keep='first')",
        data_nuance="En yüksek incelemeli sürüm is_canonical_edition=True olarak işaretlendi.",
    )

    steam = steam.sort_values("app_id").reset_index(drop=True)
    steam_quarantine_df = pd.concat(steam_quarantines, ignore_index=True)
    audit_log_df = pd.DataFrame(audit_log)

    raw_stats = {
        "steam_file_bytes": steam_path.stat().st_size,
        "raw_steam_rows": raw_steam_count,
        "raw_steam_cols": raw_steam_cols,
        "raw_steam_mem_mb": round(raw_steam_mem_mb, 2),
        "steam_duplicate_rows": steam_duplicate_count,
        "clean_rows": len(steam),
        "clean_cols": len(steam.columns),
        "steam_quarantine_rows": len(steam_quarantine_df),
    }

    return PipelineResult(
        clean_df=steam,
        quarantine_df=steam_quarantine_df,
        audit_log_df=audit_log_df,
        raw_stats=raw_stats,
        assertions={},
    )
