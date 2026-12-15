# Contribution Report — Sinan İnan

- **Full Name:** Sinan İnan
- **Student ID:** `2409011034`
- **GitHub Username:** `sinaninan`
- **Project Role:** `argparse` CLI Architecture, Input/Path Security, Error Handling & Automated `pytest` Suite Lead

---

## 1. Owned Modules & Files

- `src/cli.py` — 5-subcommand parameterized `argparse` CLI (`pipeline`, `price-check`, `saturation`, `benchmark`, `alert`) with zero-traceback centralized error handling
- `tests/test_pipeline.py` — Unit, integration, Zero-Loop AST, security AST, and bad-input CLI `pytest` suite
- `pytest.ini` — Pytest `pythonpath` and test discovery configuration

---

## 2. Technical Contributions & Implemented Operations

1. **Parameterized `argparse` Command-Line Interface (`src/cli.py`):**
   - Replaced fragile `input()` loops and hard-coded queries with a clean `argparse` subparser architecture exposing 5 functional subcommands:
     - `pipeline`: Runs the full cleaning, storage, benchmark, and report workflow with configurable file paths.
     - `price-check`: Accepts `--genre`, `--hours`, and `--min-polled` to invoke `business_rules.recommend_indie_pricing()`.
     - `saturation`: Accepts `--genre`, `--threshold`, and optional `--since YYYY-MM-DD` to invoke `business_rules.evaluate_genre_saturation_decision()`.
     - `benchmark`: Benchmarks Raw CSV vs. Full Parquet vs. Selective Parquet latency and memory footprint.
     - `alert`: Evaluates competitors/saturation for `--genre` and dispatches a live `ntfy.sh` push notification to `--topic`.
2. **Traceback Prevention, Bad-Input Validation & Path-Traversal Defense (`src/cli.py`, `src/analytics/business_rules.py`):**
   - Wrapped `main()` to intercept `KeyboardInterrupt` (exit code `130`), `PermissionError`, `FileNotFoundError`, `ValueError` (exit code `2`), and unexpected `Exception`s (exit code `1`), printing clean English diagnostics to `stderr` with zero raw Python tracebacks.
   - Blocked path traversal (`..` segments) and out-of-root absolute paths (e.g., `C:\Windows\win.ini`, `../../outside.parquet`) via `validate_safe_path()`.
   - Verified strict rejection of negative numbers (`--hours -5`), non-numeric strings (`--hours notanumber`), malformed dates (`--since 2024-99-99`), and missing files with actionable clean-clone setup hints.
3. **Static Security Auditing & Automated Testing (`tests/test_pipeline.py`, `pytest.ini`):**
   - Authored `test_security_no_unsafe_calls_across_codebase` to prove via Python AST inspection that zero source files call `os.system`, `eval`, `exec`, `input()`, or `subprocess(..., shell=True)`.
   - Authored synthetic end-to-end tests covering `na_values`, `.duplicated()` replay isolation, missing ID/price/date quarantine, unknown duration units (`"5 chapters"` -> `NaN`), and canonical `len(raw) == dup + quarantine + clean` assertions.
   - Automated bad-input CLI tests (`test_cli_bad_inputs_path_traversal_and_ctrl_c_never_traceback`) and contribution folder verification (`test_contributions_folder_exact_five_files`).

---

## 3. Testing & Verification Contributions

- Executed and verified the full `pytest -v` test suite (`11/11 PASSED`) and `py_compile` syntax validation across all Python modules.
- Verified every CLI command documented in `README.md` under both normal and invalid-input conditions.
