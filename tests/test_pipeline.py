"""Automated pytest verification suite for the Indie Games Decision Support Pipeline.

Verifies:
1. Zero-Loop Pandas static AST check on `src/pipeline/cleaner.py`
2. Boundary protection (`dtype='string'`, `na_values`), exact/ID duplicate isolation (`.duplicated()`),
   canonical row accounting (`raw == dup + quarantine + clean`), `base_price` reconstruction,
   regex+map price & duration parsers (including unknown unit -> NaN), and no fake `fillna(0)` on measurements
3. Processed Parquet, SQLite DB, metadata JSON, and `CLEANING_REPORT.md` integrity
4. Selective Parquet column pruning & predicate pushdown (`parquet_reader.py`)
5. SQLite 5-table relational integrity & `TEXT` `app_id`
6. `ntfy.sh` notifier evaluation & SQLite `alert_history` logging
"""

from __future__ import annotations

import ast
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

PARQUET_PATH = PROJECT_ROOT / "data" / "processed" / "indie_games.parquet"
DB_PATH = PROJECT_ROOT / "data" / "processed" / "indie_games.db"
META_PATH = PROJECT_ROOT / "data" / "processed" / "pipeline_meta.json"
REPORT_PATH = PROJECT_ROOT / "CLEANING_REPORT.md"
PRESENTATION_PATH = PROJECT_ROOT / "PRESENTATION_NOTES.md"
CLEANER_PATH = PROJECT_ROOT / "src" / "pipeline" / "cleaner.py"

from src.analytics.parquet_reader import (
    read_genre_saturation,
    read_indie_distribution_stats,
    read_monthly_release_trend,
    read_price_vs_playtime,
    read_promised_vs_actual_playtime,
)
from src.pipeline.cleaner import (
    parse_duration_to_hours_vectorized,
    parse_price_vectorized,
    run_cleaning_pipeline,
)


def test_zero_loop_static_ast_check_on_cleaner() -> None:
    """Verify cleaner.py contains NO `for` loops, NO list comprehensions, NO `iterrows()`, and NO `.apply()`."""
    source = CLEANER_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)

    for node in ast.walk(tree):
        assert not isinstance(node, (ast.For, ast.AsyncFor)), (
            f"Forbidden `for` loop found in cleaner.py at line {getattr(node, 'lineno', '?')}"
        )
        assert not isinstance(node, ast.ListComp), (
            f"List comprehension loop found in cleaner.py at line {getattr(node, 'lineno', '?')}"
        )
        if isinstance(node, ast.Attribute):
            assert node.attr not in {"iterrows", "itertuples"}, (
                f"Forbidden row iteration `{node.attr}` found in cleaner.py at line {node.lineno}"
            )
            if node.attr == "apply":
                pytest.fail(f"Forbidden `.apply()` call found in cleaner.py at line {node.lineno}")


def test_regex_map_price_and_duration_parsers_preserve_unknown_as_nan() -> None:
    """Verify regex + .map() parsers handle currency, Free, half-hours, mins, and leave unknown units as NaN."""
    prices = pd.Series(["$14.99", "Free", "Free to Play", "9.99 USD", "-5.00", "TBA", "12.50"])
    parsed_p, invalid_p = parse_price_vectorized(prices)
    assert parsed_p.iloc[0] == pytest.approx(14.99)
    assert parsed_p.iloc[1] == pytest.approx(0.0)
    assert parsed_p.iloc[2] == pytest.approx(0.0)
    assert parsed_p.iloc[3] == pytest.approx(9.99)
    assert pd.isna(parsed_p.iloc[4]) and bool(invalid_p.iloc[4]) is True
    assert pd.isna(parsed_p.iloc[5]) and bool(invalid_p.iloc[5]) is True
    assert parsed_p.iloc[6] == pytest.approx(12.50)

    durs = pd.Series(["12½ Hours", "30 Mins", "45 sec", "2 Days", "10", "5 chapters", "N/A"])
    hours, unk = parse_duration_to_hours_vectorized(durs, default_unit="hours")
    assert hours.iloc[0] == pytest.approx(12.5)
    assert hours.iloc[1] == pytest.approx(0.5)
    assert hours.iloc[2] == pytest.approx(45.0 / 3600.0)
    assert hours.iloc[3] == pytest.approx(48.0)
    assert hours.iloc[4] == pytest.approx(10.0)
    # Unknown unit ("5 chapters") must NOT be guessed -> NaN + flagged!
    assert pd.isna(hours.iloc[5]) and bool(unk.iloc[5]) is True
    assert pd.isna(hours.iloc[6]) and bool(unk.iloc[6]) is True


def _make_steam_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "AppID": "001234",
        "Name": "Pixel Odyssey™",
        "Release date": "May 10, 2023",
        "Estimated owners": "20000 - 50000",
        "Peak CCU": 50,
        "Required age": 0,
        "Price": "5.00",
        "Discount": 50.0,
        "DLC count": 0,
        "About the game": "A great game",
        "Supported languages": "['English', 'Turkish']",
        "Full audio languages": "['English']",
        "Reviews": None,
        "Header image": "http://img",
        "Website": None,
        "Support url": None,
        "Support email": None,
        "Windows": True,
        "Mac": False,
        "Linux": False,
        "Metacritic score": 0,
        "Metacritic url": None,
        "User score": 0,
        "Positive": 1200,
        "Negative": 100,
        "Score rank": None,
        "Achievements": 20,
        "Recommendations": 1000,
        "Notes": None,
        "Average playtime forever": 300,
        "Average playtime two weeks": 0,
        "Median playtime forever": 240,
        "Median playtime two weeks": 0,
        "Developers": "Indie Dev",
        "Publishers": "Indie Pub",
        "Categories": "Single-player",
        "Genres": "Indie,Action",
        "Tags": "Indie,Action,2D",
        "Screenshots": "http://ss",
        "Movies": None,
        "Initial price": np.nan,
        "Discount percent": np.nan,
        "Content descriptors": None,
        "Last updated": None,
        "Uses AI": False,
        "AI disclosure": None,
    }
    base.update(overrides)
    return base


def _make_hltb_row(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "id": "101",
        "name": "Pixel Odyssey",
        "type": "game",
        "platform": "PC",
        "genres": "Action",
        "developer": "Indie Dev",
        "publisher": "Indie Pub",
        "release_date": "2023-05-10",
        "release_precision": "day",
        "release_year": 2023,
        "release_month": 5,
        "release_day": 10,
        "main_story_polled": 25.0,
        "main_story": "12½ Hours",
        "main_plus_sides_polled": 10.0,
        "main_plus_sides": "16 Hours",
        "completionist_polled": 5.0,
        "completionist": "24 Hours",
        "all_styles_polled": 40.0,
        "all_styles": "15 Hours",
        "single_player_polled": 25.0,
        "single_player": "12½ Hours",
        "co_op_polled": np.nan,
        "co_op": np.nan,
        "versus_polled": np.nan,
        "versus": np.nan,
        "source_url": "https://howlongtobeat.com/game/101",
        "crawled_at": "2026-03-27T10:00:00Z",
    }
    base.update(overrides)
    return base


def test_synthetic_pipeline_duplicates_na_values_quarantine_and_accounting(tmp_path: Path) -> None:
    """Test boundary na_values, duplicate isolation, missing ID/date/price quarantine, and canonical row accounting."""
    steam_csv = tmp_path / "steam_sample.csv"
    hltb_csv = tmp_path / "hltb_sample.csv"

    steam_rows = [
        # 1. Valid leading-zero AppID with $5.00 @ 50% discount -> base_price=$10.00
        _make_steam_row(AppID="001234", Name="Pixel Odyssey™", Price="$5.00", Discount=50.0),
        # 2. Exact replay duplicate of row 1 -> counted in steam_duplicate_rows!
        _make_steam_row(AppID="001234", Name="Pixel Odyssey™", Price="$5.00", Discount=50.0),
        # 3. Valid game with Initial price & fake missing developer "N/A" (caught by na_values) & left_only in merge
        _make_steam_row(
            AppID="005678",
            Name="Cozy Farm",
            Price="$11.99",
            Discount=20.0,
            **{"Initial price": 14.99, "Discount percent": 20.0, "Developers": "N/A", "Median playtime forever": 0, "Average playtime forever": 0},
        ),
        # 4. Missing AppID ("TBD" caught by na_values) -> quarantined (steam_missing_id)
        _make_steam_row(AppID="TBD", Name="Ghost Game"),
        # 5. Playtest -> quarantined (steam_non_game_playtest)
        _make_steam_row(AppID="990001", Name="Pixel Odyssey Playtest", Price="Free", Discount=0.0, Genres=None, Tags=None),
        # 6. Unparseable missing price ("—") -> MUST be quarantined, NEVER filled with 0!
        _make_steam_row(AppID="990002", Name="Missing Price Game", Price="—", Discount=0.0),
        # 7. Unparseable date ("Coming Soon") -> quarantined (steam_unparseable_or_impossible_release_date)
        _make_steam_row(AppID="990003", Name="Future Game", **{"Release date": "Coming Soon"}),
    ]
    pd.DataFrame(steam_rows).to_csv(steam_csv, index=False)

    hltb_rows = [
        # 1. Valid PC game with "12½ Hours" -> 12.5h
        _make_hltb_row(id="101", name="Pixel Odyssey"),
        # 2. Exact duplicate HLTB row -> hltb_duplicate_rows = 1
        _make_hltb_row(id="101", name="Pixel Odyssey"),
        # 3. Unknown duration unit ("5 chapters") & all other durations NaN -> quarantined (hltb_unknown_duration_unit)
        _make_hltb_row(
            id="104",
            name="Weird Unit Game",
            main_story="5 chapters",
            main_story_polled=np.nan,
            main_plus_sides=np.nan,
            main_plus_sides_polled=np.nan,
            completionist=np.nan,
            completionist_polled=np.nan,
            all_styles=np.nan,
            all_styles_polled=np.nan,
            single_player="5 chapters",
            single_player_polled=np.nan,
        ),
        # 4. Non-game DLC -> quarantined
        _make_hltb_row(id="103", name="Pixel Odyssey", type="dlc/expansion"),
    ]
    pd.DataFrame(hltb_rows).to_csv(hltb_csv, index=False, encoding="utf-8-sig")

    res = run_cleaning_pipeline(steam_path=steam_csv, hltb_path=hltb_csv)

    # All canonical assertions pass: len(raw) == dup + quarantine + clean
    assert all(res.assertions.values())
    assert res.raw_stats["steam_duplicate_rows"] == 1
    assert res.raw_stats["hltb_duplicate_rows"] == 1
    assert len(res.clean_df) == 2
    assert res.raw_stats["merge_both_count"] == 1
    assert res.raw_stats["merge_left_only_count"] == 1

    # Quarantine reasons verified
    q_reasons = set(res.quarantine_df["quarantine_reason"].tolist())
    assert "steam_missing_id" in q_reasons
    assert "steam_non_game_playtest" in q_reasons
    assert "steam_missing_or_unparseable_price" in q_reasons
    assert "steam_unparseable_or_impossible_release_date" in q_reasons
    assert "hltb_unknown_duration_unit" in q_reasons

    # Leading-zero string AppID preserved & na_values turned "N/A" into NaN
    assert pd.api.types.is_string_dtype(res.clean_df["app_id"])
    assert set(res.clean_df["app_id"].tolist()) == {"001234", "005678"}

    row_odyssey = res.clean_df.loc[res.clean_df["app_id"] == "001234"].iloc[0]
    assert row_odyssey["base_price"] == pytest.approx(10.00, rel=1e-4)
    assert row_odyssey["hltb_main_story"] == pytest.approx(12.5, rel=1e-4)
    assert row_odyssey["steam_median_playtime_hours"] == pytest.approx(4.0, rel=1e-4)

    row_cozy = res.clean_df.loc[res.clean_df["app_id"] == "005678"].iloc[0]
    assert pd.isna(row_cozy["developers"])  # "N/A" -> NaN via na_values
    assert pd.isna(row_cozy["hltb_main_story"])  # left_only preserved without fillna(0)


def test_processed_artifacts_exist_and_assertions_pass() -> None:
    """Verify full processed Parquet, SQLite DB, metadata JSON, and CLEANING_REPORT.md exist and pass assertions."""
    assert PARQUET_PATH.exists(), "indie_games.parquet missing"
    assert DB_PATH.exists(), "indie_games.db missing"
    assert META_PATH.exists(), "pipeline_meta.json missing"
    assert REPORT_PATH.exists(), "CLEANING_REPORT.md missing"

    meta = json.loads(META_PATH.read_text(encoding="utf-8"))
    assert all(meta["assertions"].values()), f"Pipeline assertions failed: {meta['assertions']}"

    rs = meta["raw_stats"]
    assert rs["raw_steam_rows"] == rs["steam_duplicate_rows"] + rs["steam_quarantine_rows"] + rs["clean_rows"]
    assert rs["raw_hltb_rows"] == rs["hltb_duplicate_rows"] + rs["hltb_quarantine_rows"] + rs["hltb_unique_rows"]
    assert rs["merge_both_count"] + rs["merge_left_only_count"] == rs["clean_rows"]

    report_text = REPORT_PATH.read_text(encoding="utf-8")
    assert "Step 1:" in report_text and "Step 18:" in report_text
    assert "`both`" in report_text and "`left_only`" in report_text
    assert "What Was the Problem?" in report_text
    assert "What Would It Break?" in report_text
    assert "Vectorized Code Snippet" in report_text
    assert "Data Nuance" in report_text


def test_parquet_app_id_string_and_selective_readers() -> None:
    """Verify Parquet preserves string app_id and selective readers return valid analytical frames."""
    df_id = pd.read_parquet(PARQUET_PATH, engine="pyarrow", columns=["app_id", "base_price", "is_price_reconstructed"])
    assert pd.api.types.is_string_dtype(df_id["app_id"])
    assert df_id["app_id"].is_unique
    assert int(df_id["is_price_reconstructed"].sum()) > 30000

    sat = read_genre_saturation(PARQUET_PATH)
    assert not sat.empty
    assert sat["rate_label"].str.contains(r"^\d+\.\d+% \(\d+/\d+\)$", regex=True).all()

    hex_df = read_price_vs_playtime(PARQUET_PATH, min_polled=3)
    assert len(hex_df) > 4000
    assert (hex_df["base_price"] > 0).all()
    assert (hex_df["hltb_main_story_polled"] >= 3).all()

    pva = read_promised_vs_actual_playtime(PARQUET_PATH, min_polled=3)
    assert not pva.empty

    dist = read_indie_distribution_stats(PARQUET_PATH)
    assert dist["count"] > 50000
    assert dist["price_median"] > 0

    trend = read_monthly_release_trend(PARQUET_PATH, start_year=2015)
    assert not trend.empty
    diffs = trend["month"].diff().dropna().dt.days
    assert (diffs <= 31).all() and (diffs >= 28).all()


def test_sqlite_five_tables_and_id_type() -> None:
    """Verify all 5 required SQLite tables exist with exact expected schema and row counts."""
    with sqlite3.connect(DB_PATH) as conn:
        tables = {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        expected = {"games", "game_genres", "quarantine_records", "cleaning_audit_log", "alert_history"}
        assert expected.issubset(tables), f"Missing tables: {expected - tables}"

        cols = {row[1]: row[2] for row in conn.execute("PRAGMA table_info(games)").fetchall()}
        assert cols["app_id"].upper() == "TEXT"

        audit_count = conn.execute("SELECT COUNT(*) FROM cleaning_audit_log").fetchone()[0]
        assert audit_count == 18

        genres_count = conn.execute("SELECT COUNT(*) FROM game_genres").fetchone()[0]
        games_count = conn.execute("SELECT COUNT(*) FROM games").fetchone()[0]
        assert genres_count > games_count


def test_notifier_evaluates_and_logs_to_sqlite(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify notifier evaluates genre metrics, calls ntfy.sh POST, and logs into alert_history."""
    from src.notifications import notifier

    class _DummyResp:
        status_code = 200
        text = '{"id":"test-alert-123"}'

    captured: dict[str, object] = {}

    def _fake_post(url: str, data: bytes, headers: dict[str, str], timeout: int) -> _DummyResp:
        captured["url"] = url
        captured["body"] = data.decode("utf-8")
        captured["headers"] = headers
        return _DummyResp()

    monkeypatch.setattr(notifier.requests, "post", _fake_post)

    tmp_db = tmp_path / "alerts.db"
    res = notifier.evaluate_and_send_alert(
        topic="unit-test-topic",
        genre="Action",
        saturation_threshold=1000,
        parquet_path=PARQUET_PATH,
        db_path=tmp_db,
    )
    assert res["success"] is True
    assert res["status_code"] == 200
    assert captured["url"] == "https://ntfy.sh/unit-test-topic"
    assert res["metrics"]["competitor_count"] > 0

    hist = notifier.fetch_alert_history(tmp_db)
    assert len(hist) == 1
    assert hist.iloc[0]["topic"] == "unit-test-topic"
    assert hist.iloc[0]["genre"] == "Action"
    assert int(hist.iloc[0]["success"]) == 1


def test_security_no_unsafe_calls_across_codebase() -> None:
    """Verify NO source file uses os.system, eval, exec, input(), or subprocess(..., shell=True)."""
    py_files = list((PROJECT_ROOT / "src").rglob("*.py")) + [PROJECT_ROOT / "app.py"]
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name):
                    assert node.func.id not in {"eval", "exec", "input"}, (
                        f"Forbidden call `{node.func.id}()` in {py_file}:{node.lineno}"
                    )
                elif isinstance(node.func, ast.Attribute):
                    assert not (
                        isinstance(node.func.value, ast.Name)
                        and node.func.value.id == "os"
                        and node.func.attr == "system"
                    ), f"Forbidden `os.system()` in {py_file}:{node.lineno}"
                for kw in node.keywords:
                    if kw.arg == "shell" and isinstance(kw.value, ast.Constant) and kw.value.value is True:
                        pytest.fail(f"Forbidden `shell=True` in {py_file}:{node.lineno}")


def test_business_rules_pricing_and_saturation() -> None:
    """Verify core pricing recommendation and genre saturation business rules execute cleanly."""
    from src.analytics.business_rules import evaluate_genre_saturation_decision, recommend_indie_pricing

    price_rec = recommend_indie_pricing(genre="Strategy", target_hours=10.0, min_polled=5, parquet_path=PARQUET_PATH)
    assert price_rec["peer_count"] > 10
    assert 2.99 <= price_rec["recommended_price_usd"] <= 59.99
    assert price_rec["expected_usd_per_hour"] > 0

    sat_dec = evaluate_genre_saturation_decision(
        genre="RPG", saturation_threshold=5000, since_date="2020-01-01", parquet_path=PARQUET_PATH
    )
    assert sat_dec["total_games"] > 0
    assert "%" in sat_dec["rate_label"] and "(" in sat_dec["rate_label"]
    assert sat_dec["saturation_tier"]


def test_cli_bad_inputs_path_traversal_and_ctrl_c_never_traceback(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify CLI handles missing file, negative/invalid number, bad date, path traversal, and Ctrl+C cleanly."""
    from src import cli

    # 1. Missing file -> FileNotFoundError handled cleanly
    code = cli.main(["price-check", "--genre", "Action", "--hours", "8", "--parquet", "data/processed/nonexistent.parquet"])
    err = capsys.readouterr().err
    assert code == 2
    assert "FILE ERROR" in err and "Traceback" not in err

    # 2. Negative number -> ValueError handled cleanly
    code = cli.main(["price-check", "--genre", "Action", "--hours", "-5"])
    err = capsys.readouterr().err
    assert code == 2
    assert "INPUT ERROR" in err and "Traceback" not in err

    # 3. Non-numeric input -> ValueError handled cleanly
    code = cli.main(["price-check", "--genre", "Action", "--hours", "notanumber"])
    err = capsys.readouterr().err
    assert code == 2
    assert "INPUT ERROR" in err and "Traceback" not in err

    # 4. Invalid date format -> ValueError handled cleanly
    code = cli.main(["saturation", "--genre", "RPG", "--since", "2024-99-99"])
    err = capsys.readouterr().err
    assert code == 2
    assert "INPUT ERROR" in err and "Traceback" not in err

    # 5. Path traversal ('..') & outside project directory -> PermissionError handled cleanly
    code = cli.main(["price-check", "--genre", "Action", "--hours", "8", "--parquet", "../../outside.parquet"])
    err = capsys.readouterr().err
    assert code == 2
    assert "SECURITY ERROR" in err and "Traceback" not in err

    code = cli.main(["price-check", "--genre", "Action", "--hours", "8", "--parquet", "C:\\Windows\\win.ini"])
    err = capsys.readouterr().err
    assert code == 2
    assert "SECURITY ERROR" in err and "Traceback" not in err

    # 6. Simulated Ctrl+C (KeyboardInterrupt) -> clean exit 130, zero traceback
    def _raise_kb(_args: object) -> int:
        raise KeyboardInterrupt()

    monkeypatch.setattr(cli, "_cmd_benchmark", _raise_kb)
    code = cli.main(["benchmark"])
    err = capsys.readouterr().err
    assert code == 130
    assert "CANCELLED" in err and "Traceback" not in err


def test_contributions_folder_exact_five_files() -> None:
    """Verify lowercase contributions/ directory contains all 5 exact required non-empty markdown files."""
    contrib_dir = PROJECT_ROOT / "contributions"
    assert contrib_dir.is_dir() and contrib_dir.name == "contributions"
    expected_files = {
        "MehmetAliSaray_2509011054_MehmetAliS480.md",
        "MehmetBahaTaskiran_2409011013_Bahataskiran.md",
        "MuhammetEminBakirci_2409111037_Eminbakircii.md",
        "SinanInan_2409011034_sinaninan.md",
        "YunusCerkezoglu_2409011003_yunuscerkezoglu.md",
    }
    actual_files = {p.name for p in contrib_dir.iterdir() if p.is_file()}
    assert actual_files == expected_files
    for fname in expected_files:
        text = (contrib_dir / fname).read_text(encoding="utf-8")
        assert len(text) > 800, f"Contribution file {fname} looks too short/template-like"

