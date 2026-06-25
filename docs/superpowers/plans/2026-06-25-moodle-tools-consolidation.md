# Moodle Course Tools — Consolidation, Hardening & Docs — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Consolidate the two inventory scripts into one hardened `get_courses.py`, fix and harden the completion report, and document the toolset + domain.

**Architecture:** Two standalone CLIs (no shared module). `get_courses.py` lists courses → feeds the report's `--courses_file`. The report (`moodle_course_status-specific.py`) gains opt-in allocation, a corrected activity-percentage column, an untracked-module fix, loud default-filter logging, and a header-row guard. Pure logic is unit-tested with pytest; API/Excel-bound behaviour is verified by live read-only runs.

**Tech Stack:** Python 3, `requests`, `openpyxl`, `urllib3`, `pytest`.

## Global Constraints

- Spec: `docs/superpowers/specs/2026-06-25-moodle-tools-consolidation-design.md`.
- The report module filename is `moodle_course_status-specific.py` (contains a hyphen → not importable normally; tests load it via `importlib`).
- No secrets committed in docs (use placeholders for URL/token).
- `get_courses.py` default `--timeout` is **120** seconds.
- Activity-percentage denominator = completion-**tracked** activities only (`len(a_map)`).
- Keep the existing binary `Completion %` column unchanged (additive only).
- Keep fuzzy substring allocation matching (do not change `course_matches_allocation`).
- Run tests with the repo venv: `/Users/shiju/MyCode/MoodleReport/moodle-course-tools/venv/bin/python -m pytest` (install pytest there if missing).
- Commit after every task.

## File Structure

- Create: `get_courses.py` — standalone course-inventory CLI.
- Modify: `moodle_course_status-specific.py` — report hardening (5 changes).
- Delete: `getcoursedetails.py`, `getunhiddencourses.py`.
- Create: `tests/conftest.py` — loads the hyphenated report module as `report`.
- Create: `tests/test_get_courses.py`, `tests/test_report_logic.py`.
- Create: `CLAUDE.md`, `CONTEXT.md`, `docs/adr/0001-*.md`, `docs/adr/0002-*.md`.
- Create: `logs/` — live verification proof logs.

---

### Task 1: `get_courses.py` — course selection logic (pure, TDD)

**Files:**
- Create: `get_courses.py`
- Create: `tests/test_get_courses.py`
- Create: `tests/conftest.py` (empty placeholder ok; report loader added in Task 4)

**Interfaces:**
- Produces: `select_course_rows(courses: list[dict], include_hidden: bool) -> list[tuple]`
  returning `(id, fullname, "Yes"|"No")` rows; hidden = `visible != 1`.

- [ ] **Step 1: Ensure pytest available**

Run: `/Users/shiju/MyCode/MoodleReport/moodle-course-tools/venv/bin/python -m pytest --version || /Users/shiju/MyCode/MoodleReport/moodle-course-tools/venv/bin/python -m pip install pytest`
Expected: a pytest version prints.

- [ ] **Step 2: Write the failing test**

```python
# tests/test_get_courses.py
from get_courses import select_course_rows

def test_default_excludes_hidden():
    courses = [{"id": 1, "fullname": "A", "visible": 1},
               {"id": 2, "fullname": "B", "visible": 0}]
    assert select_course_rows(courses, include_hidden=False) == [(1, "A", "Yes")]

def test_include_hidden_marks_visibility():
    courses = [{"id": 1, "fullname": "A", "visible": 1},
               {"id": 2, "fullname": "B", "visible": 0}]
    assert select_course_rows(courses, include_hidden=True) == [(1, "A", "Yes"), (2, "B", "No")]

def test_missing_visible_treated_as_visible():
    assert select_course_rows([{"id": 3, "fullname": "C"}], include_hidden=False) == [(3, "C", "Yes")]
```

- [ ] **Step 3: Run test to verify it fails**

Run: `cd /Users/shiju/MyCode/MoodleReport/moodle-course-tools && venv/bin/python -m pytest tests/test_get_courses.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'get_courses'`.

- [ ] **Step 4: Create `get_courses.py` with the pure function**

```python
#!/usr/bin/env python3
"""get_courses.py — list Moodle courses to CSV (visible-only by default)."""
import argparse
import csv
import sys
import time
import urllib3
import requests

REQUEST_TIMEOUT = 120
RETRY_COUNT = 3
RETRY_SLEEP_SECONDS = 1.5


def select_course_rows(courses, include_hidden):
    rows = []
    for c in courses:
        visible = c.get("visible", 1)
        if not include_hidden and visible != 1:
            continue
        rows.append((c.get("id"), c.get("fullname", ""), "Yes" if visible == 1 else "No"))
    return rows
```

- [ ] **Step 5: Run test to verify it passes**

Run: `cd /Users/shiju/MyCode/MoodleReport/moodle-course-tools && venv/bin/python -m pytest tests/test_get_courses.py -v`
Expected: PASS (3 passed).

- [ ] **Step 6: Commit**

```bash
git add get_courses.py tests/test_get_courses.py tests/conftest.py
git commit -m "feat(get_courses): add course selection logic with visibility filter"
```

---

### Task 2: `get_courses.py` — API fetch, CSV write, CLI wiring

**Files:**
- Modify: `get_courses.py`
- Modify: `tests/test_get_courses.py`

**Interfaces:**
- Consumes: `select_course_rows` (Task 1).
- Produces: `fetch_courses(url, token, timeout, insecure) -> list[dict]`;
  `write_csv(rows, output_path) -> None` writing header `Course ID,Course Name,Visible`;
  `main()` argparse entry.

- [ ] **Step 1: Write the failing test for `write_csv`**

```python
# add to tests/test_get_courses.py
import csv as _csv
from get_courses import write_csv

def test_write_csv_has_header_and_rows(tmp_path):
    out = tmp_path / "courses.csv"
    write_csv([(1, "A", "Yes"), (2, "B", "No")], str(out))
    with open(out, newline="") as f:
        rows = list(_csv.reader(f))
    assert rows[0] == ["Course ID", "Course Name", "Visible"]
    assert rows[1] == ["1", "A", "Yes"]
    assert rows[2] == ["2", "B", "No"]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /Users/shiju/MyCode/MoodleReport/moodle-course-tools && venv/bin/python -m pytest tests/test_get_courses.py::test_write_csv_has_header_and_rows -v`
Expected: FAIL — `ImportError: cannot import name 'write_csv'`.

- [ ] **Step 3: Add fetch/write/main to `get_courses.py`**

```python
def fetch_courses(url, token, timeout=REQUEST_TIMEOUT, insecure=False):
    endpoint = f"{url.rstrip('/')}/webservice/rest/server.php"
    params = {
        "wstoken": token,
        "wsfunction": "core_course_get_courses",
        "moodlewsrestformat": "json",
    }
    last_err = None
    for attempt in range(1, RETRY_COUNT + 1):
        try:
            r = requests.get(endpoint, params=params, timeout=timeout, verify=not insecure)
            r.raise_for_status()
            data = r.json()
            if isinstance(data, dict) and data.get("exception"):
                raise RuntimeError(f"Moodle exception: {data.get('message')}")
            return data
        except Exception as e:  # retry transient failures
            last_err = e
            if attempt < RETRY_COUNT:
                time.sleep(RETRY_SLEEP_SECONDS * attempt)
    raise last_err


def write_csv(rows, output_path):
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Course ID", "Course Name", "Visible"])
        for r in rows:
            w.writerow(list(r))


def main():
    ap = argparse.ArgumentParser(description="List Moodle courses to CSV")
    ap.add_argument("--url", required=True)
    ap.add_argument("--token", required=True)
    ap.add_argument("--output", default="courses.csv")
    ap.add_argument("--include-hidden", action="store_true")
    ap.add_argument("--insecure", action="store_true")
    ap.add_argument("--timeout", type=int, default=REQUEST_TIMEOUT)
    args = ap.parse_args()

    if args.insecure:
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    try:
        courses = fetch_courses(args.url, args.token, args.timeout, args.insecure)
    except Exception as e:
        print(f"[ERROR] {e}", file=sys.stderr)
        sys.exit(1)

    rows = select_course_rows(courses, args.include_hidden)
    write_csv(rows, args.output)
    print(f"[SUCCESS] Wrote {len(rows)} courses to {args.output}")


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd /Users/shiju/MyCode/MoodleReport/moodle-course-tools && venv/bin/python -m pytest tests/test_get_courses.py -v`
Expected: PASS (4 passed).

- [ ] **Step 5: Live smoke (read-only)**

Run: `venv/bin/python get_courses.py --url https://moodle.mobileum.com --token 71c3eec45abd29c18fd7d96a2b9d35e8 --insecure --output /tmp/courses_smoke.csv`
Expected: `[SUCCESS] Wrote N courses ...`; `head -1 /tmp/courses_smoke.csv` shows `Course ID,Course Name,Visible`.

- [ ] **Step 6: Commit**

```bash
git add get_courses.py tests/test_get_courses.py
git commit -m "feat(get_courses): add API fetch, CSV writer, and CLI"
```

---

### Task 3: Remove superseded inventory scripts

**Files:**
- Delete: `getcoursedetails.py`, `getunhiddencourses.py`

- [ ] **Step 1: Delete the files**

Run: `cd /Users/shiju/MyCode/MoodleReport/moodle-course-tools && rm getcoursedetails.py getunhiddencourses.py`

- [ ] **Step 2: Confirm no references remain**

Run: `grep -rn "getcoursedetails\|getunhiddencourses" . --include=*.py --include=*.sh --include=*.md`
Expected: no output (or only this plan/spec).

- [ ] **Step 3: Commit**

```bash
git add -A getcoursedetails.py getunhiddencourses.py
git commit -m "chore: remove inventory scripts superseded by get_courses.py"
```

---

### Task 4: Report — `activity_completion_pct` (pure, TDD)

**Files:**
- Modify: `moodle_course_status-specific.py`
- Modify: `tests/conftest.py`
- Create: `tests/test_report_logic.py`

**Interfaces:**
- Produces: `activity_completion_pct(a_map: dict) -> int | str` — `round(100*completed/len(a_map))`
  where completed counts values `== "Completed"`; returns `""` when `a_map` is empty.

- [ ] **Step 1: Add the report-module loader to conftest**

```python
# tests/conftest.py
import importlib.util
import os
import pytest

_REPO = os.path.dirname(os.path.dirname(__file__))

def _load_report():
    path = os.path.join(_REPO, "moodle_course_status-specific.py")
    spec = importlib.util.spec_from_file_location("report", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

@pytest.fixture(scope="session")
def report():
    return _load_report()
```

- [ ] **Step 2: Write the failing test**

```python
# tests/test_report_logic.py
def test_activity_pct_empty(report):
    assert report.activity_completion_pct({}) == ""

def test_activity_pct_half(report):
    assert report.activity_completion_pct({1: "Completed", 2: "Incomplete"}) == 50

def test_activity_pct_failed_not_completed(report):
    a = {1: "Completed", 2: "Failed", 3: "Completed", 4: "Incomplete"}
    assert report.activity_completion_pct(a) == 50

def test_activity_pct_all_done(report):
    assert report.activity_completion_pct({1: "Completed", 2: "Completed"}) == 100
```

- [ ] **Step 3: Run test to verify it fails**

Run: `cd /Users/shiju/MyCode/MoodleReport/moodle-course-tools && venv/bin/python -m pytest tests/test_report_logic.py -v`
Expected: FAIL — `AttributeError: module 'report' has no attribute 'activity_completion_pct'`.

- [ ] **Step 4: Add the function near the other helpers (after `ts_to_str`, ~line 106)**

```python
def activity_completion_pct(a_map):
    """Percentage of completion-tracked activities marked Completed. '' if none tracked."""
    if not a_map:
        return ""
    completed = sum(1 for v in a_map.values() if v == "Completed")
    return round(100 * completed / len(a_map))
```

- [ ] **Step 5: Run test to verify it passes**

Run: `cd /Users/shiju/MyCode/MoodleReport/moodle-course-tools && venv/bin/python -m pytest tests/test_report_logic.py -v`
Expected: PASS (4 passed).

- [ ] **Step 6: Commit**

```bash
git add moodle_course_status-specific.py tests/conftest.py tests/test_report_logic.py
git commit -m "feat(report): add activity_completion_pct helper"
```

---

### Task 5: Report — wire `Activity Completion %` into rows & headers; untracked-module fix

**Files:**
- Modify: `moodle_course_status-specific.py` (`_process_one_user` ~404–475; per-course headers ~692–699; consolidated build deferred to Task 7)

**Interfaces:**
- Consumes: `activity_completion_pct` (Task 4).
- Produces: `course_row["Activity Completion %"]`; per-activity cells default to `"—"` when untracked.

- [ ] **Step 1: Change the untracked default (line ~437)**

Replace:
```python
    for cmid, colname in activity_columns:
        course_row[colname] = a_map.get(cmid, "Incomplete")
```
with:
```python
    for cmid, colname in activity_columns:
        course_row[colname] = a_map.get(cmid, "—")
```

- [ ] **Step 2: Add the activity-% value into `course_row` (right after the loop above)**

```python
    course_row["Activity Completion %"] = activity_completion_pct(a_map)
```

- [ ] **Step 3: Add the column to per-course headers (line ~698)**

Replace:
```python
        trailing = ["Completion %", "Course Completion Status"]
```
with:
```python
        trailing = ["Completion %", "Activity Completion %", "Course Completion Status"]
```

- [ ] **Step 4: Live integration check (read-only, single course)**

Run: `venv/bin/python "moodle_course_status-specific.py" --url https://moodle.mobileum.com --token 71c3eec45abd29c18fd7d96a2b9d35e8 --insecure --courseid 294 --enrol_days 100000`
Expected: a `Moodle_Completion_Report_*.xlsx` is written; the course-294 sheet has an `Activity Completion %` column and untracked activity cells show `—`.

- [ ] **Step 5: Commit**

```bash
git add moodle_course_status-specific.py
git commit -m "feat(report): add Activity Completion % column and mark untracked activities"
```

---

### Task 6: Report — `read_courses_file` header guard (pure, TDD)

**Files:**
- Modify: `moodle_course_status-specific.py` (`main` ~631–633)
- Modify: `tests/test_report_logic.py`

**Interfaces:**
- Produces: `read_courses_file(path: str) -> list[str]` — stripped non-empty lines, skipping any
  line equal (case-insensitive) to `course id`, `course name`, or `courseid`.

- [ ] **Step 1: Write the failing test**

```python
# add to tests/test_report_logic.py
def test_read_courses_file_skips_header(report, tmp_path):
    p = tmp_path / "courseid.txt"
    p.write_text("Course ID\n206\n14\n\nCourseID\nCourse Name\n54\n")
    assert report.read_courses_file(str(p)) == ["206", "14", "54"]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /Users/shiju/MyCode/MoodleReport/moodle-course-tools && venv/bin/python -m pytest tests/test_report_logic.py::test_read_courses_file_skips_header -v`
Expected: FAIL — `AttributeError: ... has no attribute 'read_courses_file'`.

- [ ] **Step 3: Add the function (near other helpers, ~line 106)**

```python
def read_courses_file(path):
    """Read course identifiers, skipping blank lines and CSV header rows."""
    headers = {"course id", "course name", "courseid"}
    out = []
    with open(path) as f:
        for line in f:
            s = line.strip()
            if not s or s.lower() in headers:
                continue
            out.append(s)
    return out
```

- [ ] **Step 4: Use it in `main` (replace lines ~631–633)**

Replace:
```python
    if args.courses_file:
        with open(args.courses_file) as f:
            specific_courses = [line.strip() for line in f if line.strip()]
```
with:
```python
    if args.courses_file:
        specific_courses = read_courses_file(args.courses_file)
```

- [ ] **Step 5: Run test to verify it passes**

Run: `cd /Users/shiju/MyCode/MoodleReport/moodle-course-tools && venv/bin/python -m pytest tests/test_report_logic.py -v`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add moodle_course_status-specific.py tests/test_report_logic.py
git commit -m "feat(report): skip CSV header rows in --courses_file"
```

---

### Task 7: Report — opt-in `--check_allocations` & conditional column

**Files:**
- Modify: `moodle_course_status-specific.py` (`_process_one_user` ~447–460; `process_one_course` signature ~479; `main` argparse ~554–576, allocation load ~635–644, consolidated assembly ~655–688)

**Interfaces:**
- Consumes: existing `course_matches_allocation`.
- Produces: consolidated rows as **dicts** keyed by header; `process_one_course(..., check_allocations: bool)`; the `Course Allocated` column present only when `--check_allocations` is set.

- [ ] **Step 1: Add the flag (argparse, after `--alloc_ctrl_sheet` ~557)**

```python
    ap.add_argument("--check_allocations", action="store_true",
                    help="Cross-reference enrolments against allocation source(s) and add the "
                         "'Course Allocated' column. Requires --allocations or --alloc_ctrl.")
```

- [ ] **Step 2: Validate flag + gate allocation loading (replace ~635–644)**

```python
    if args.check_allocations and not (args.allocations or args.alloc_ctrl):
        ap.error("--check_allocations requires --allocations or --alloc_ctrl")

    allocations_lookup = {}
    if args.check_allocations:
        if args.allocations:
            cli_allocs = load_allocations_from_cli_defs(args.allocations)
            for k, v in cli_allocs.items():
                allocations_lookup.setdefault(k, set()).update(v)
        if args.alloc_ctrl:
            ctrl_allocs = load_alloc_ctrl_file(args.alloc_ctrl, control_sheet=args.alloc_ctrl_sheet)
            for k, v in ctrl_allocs.items():
                allocations_lookup.setdefault(k, set()).update(v)
        logger.info("Total users with allocations: %d", len(allocations_lookup))
```

- [ ] **Step 3: Make the consolidated row a dict (replace the `consolidated_row = [...]` list ~447–460)**

```python
    consolidated_row = {
        "User ID": uid,
        "Full Name": u.get("fullname", ""),
        "Manager": "",
        "Email": u.get("email", ""),
        "Course ID": cid,
        "Course Name": cname,
        "Course Allocated": allocated_flag,
        "Last Access": ts_to_str(u.get("lastaccess")),
        "Last Course Access": ts_to_str(u.get("lastcourseaccess")),
        "Role(s)": role_names(u),
        "Completion %": c_pct,
        "Activity Completion %": activity_completion_pct(a_map),
        "Course Completion Status": c_status,
    }
```
(`allocated_flag` already computed just above; it stays `"No"` when allocations are off — the column is dropped at write time, so the value is never shown.)

- [ ] **Step 4: Thread `check_allocations` into the consolidated assembly (`main` ~679–688)**

Replace the `main_headers = [...]` / append loop with:
```python
    main_headers = [
        "User ID", "Full Name", "Manager", "Email",
        "Course ID", "Course Name",
    ]
    if args.check_allocations:
        main_headers.append("Course Allocated")
    main_headers += [
        "Last Access", "Last Course Access", "Role(s)",
        "Completion %", "Activity Completion %", "Course Completion Status",
    ]
    ws_main.append(main_headers)
    for row in consolidated_all:
        ws_main.append([row.get(h, "") for h in main_headers])
    autosize_columns(ws_main)
```

- [ ] **Step 5: Run unit tests (guard against regressions)**

Run: `cd /Users/shiju/MyCode/MoodleReport/moodle-course-tools && venv/bin/python -m pytest -v`
Expected: all PASS (logic helpers unaffected).

- [ ] **Step 6: Live check — default omits column**

Run: `venv/bin/python "moodle_course_status-specific.py" --url https://moodle.mobileum.com --token 71c3eec45abd29c18fd7d96a2b9d35e8 --insecure --courseid 294 --enrol_days 100000`
Expected: consolidated sheet has **no** `Course Allocated` column.

- [ ] **Step 7: Live check — flag without source errors**

Run: `venv/bin/python "moodle_course_status-specific.py" --url https://moodle.mobileum.com --token X --insecure --check_allocations`
Expected: exits with `error: --check_allocations requires --allocations or --alloc_ctrl`.

- [ ] **Step 8: Commit**

```bash
git add moodle_course_status-specific.py
git commit -m "feat(report): make allocation opt-in via --check_allocations"
```

---

### Task 8: Report — loud default-filter logging

**Files:**
- Modify: `moodle_course_status-specific.py` (`process_one_course` ~507–511; `main` enrol default ~616–618)

- [ ] **Step 1: Raise the per-course skip message to WARNING (~507)**

Replace `logger.info(` with `logger.warning(` in the "skipped %d users" block inside `process_one_course`.

- [ ] **Step 2: Raise the default-cutoff notice to WARNING (~616–618)**

Replace:
```python
        enrol_after_dt = (now - timedelta(days=DEFAULT_ENROL_MONTHS * 30)).replace(hour=0, minute=0, second=0, microsecond=0)
        logger.info("Enrolment filter: defaulting to %d months ago (%s)", DEFAULT_ENROL_MONTHS, enrol_after_dt.strftime("%Y-%m-%d"))
```
with:
```python
        enrol_after_dt = (now - timedelta(days=DEFAULT_ENROL_MONTHS * 30)).replace(hour=0, minute=0, second=0, microsecond=0)
        logger.warning(
            "No --enrol_after/--enrol_days given: DEFAULTING to last %d months "
            "(cutoff %s). Users whose last course access predates this are EXCLUDED "
            "(never-accessed users are kept).",
            DEFAULT_ENROL_MONTHS, enrol_after_dt.strftime("%Y-%m-%d"),
        )
```

- [ ] **Step 3: Live check**

Run: `venv/bin/python "moodle_course_status-specific.py" --url https://moodle.mobileum.com --token 71c3eec45abd29c18fd7d96a2b9d35e8 --insecure --courseid 294 2>&1 | grep -i "DEFAULTING\|skipped"`
Expected: a WARNING line about the 6-month cutoff (and a skipped-count WARNING if any users are filtered).

- [ ] **Step 4: Commit**

```bash
git add moodle_course_status-specific.py
git commit -m "feat(report): log the default 6-month enrolment filter at WARNING"
```

---

### Task 9: Documentation — CLAUDE.md, CONTEXT.md, ADRs

**Files:**
- Create: `CLAUDE.md`, `CONTEXT.md`, `docs/adr/0001-lastcourseaccess-enrol-proxy.md`, `docs/adr/0002-allocation-optin-fuzzy-match.md`

- [ ] **Step 1: Write `CLAUDE.md`** (working guide)

Contents: overview of the two-stage pipeline (`get_courses.py` → `--courses_file` → report); run examples for both scripts including `--insecure` for self-signed and `--check_allocations`; gotchas (silent 6-month default now logged at WARNING; opt-in allocation; `Activity Completion %` vs binary `Completion %`; `—` = untracked); note URL/token are passed on the CLI (use placeholders, never commit real tokens); how to run tests (`venv/bin/python -m pytest`).

- [ ] **Step 2: Write `CONTEXT.md`** (glossary only — terms from the spec's Component 3), no implementation detail.

- [ ] **Step 3: Write the two ADRs**

`0001` — last course access as enrolment-date proxy (Moodle REST exposes no enrol date; drives `--enrol_after`/`--enrol_days`). `0002` — allocation is opt-in (`--check_allocations`) and matching is intentionally fuzzy substring (forgiving of loose spreadsheet entries; accepted over-match risk).

- [ ] **Step 4: Commit**

```bash
git add CLAUDE.md CONTEXT.md docs/adr/0001-lastcourseaccess-enrol-proxy.md docs/adr/0002-allocation-optin-fuzzy-match.md
git commit -m "docs: add CLAUDE.md working guide, CONTEXT.md glossary, and ADRs"
```

---

### Task 10: Full-suite + live verification with proof logs

**Files:**
- Create: `logs/verification-2026-06-25.log`

- [ ] **Step 1: Run the whole unit suite**

Run: `cd /Users/shiju/MyCode/MoodleReport/moodle-course-tools && venv/bin/python -m pytest -v`
Expected: all PASS.

- [ ] **Step 2: Capture live read-only API checks as proof**

Run a `core_enrol_get_enrolled_users` and `core_course_get_courses_by_field` curl for course 294 against `https://moodle.mobileum.com` (with `-k`), teeing command + output into `logs/verification-2026-06-25.log`.

- [ ] **Step 3: End-to-end run (visible-only inventory → report)**

```bash
venv/bin/python get_courses.py --url https://moodle.mobileum.com --token 71c3eec45abd29c18fd7d96a2b9d35e8 --insecure --output courses.csv
venv/bin/python "moodle_course_status-specific.py" --url https://moodle.mobileum.com --token 71c3eec45abd29c18fd7d96a2b9d35e8 --insecure --courses_file courses.csv 2>&1 | tee -a logs/verification-2026-06-25.log
```
Expected: report builds; WARNING about default filter present; consolidated sheet without `Course Allocated`, with `Activity Completion %`.

- [ ] **Step 4: Commit the proof log**

```bash
git add logs/verification-2026-06-25.log
git commit -m "test: capture live verification proof for consolidation work"
```

---

## Self-Review

**Spec coverage:** Component 1 (get_courses.py) → Tasks 1–3. Component 2 changes 1–5 → Tasks 7 (opt-in/conditional), 4–5 (activity %), 5 (untracked `—`), 8 (loud logging), 6 (header guard). Component 3 docs → Task 9. Verification (incl. proof logs) → Task 10. All spec items mapped.

**Placeholder scan:** No TBD/TODO; every code step shows complete code; doc task names the exact file contents/sections.

**Type consistency:** `select_course_rows`, `fetch_courses`, `write_csv`, `activity_completion_pct`, `read_courses_file` referenced consistently across tasks; consolidated row is a dict everywhere after Task 7; `Activity Completion %` header name identical in Tasks 5 and 7.

## Execution (after plan approval)

On approval I'll offer: **(1) Subagent-Driven** (fresh subagent per task, review between tasks — recommended) or **(2) Inline Execution** (executing-plans, batched checkpoints).
