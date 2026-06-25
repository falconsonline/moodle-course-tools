# Moodle Course Tools — Consolidation, Hardening & Documentation

**Date:** 2026-06-25
**Status:** Approved (brainstorming) — ready for implementation plan

## Context

`moodle-course-tools` has grown into a two-stage pipeline:

1. **Course inventory** — two recently added, untracked helper scripts list courses and write
   CSVs that feed the report:
   - `getcoursedetails.py` → all courses (`core_course_get_courses`) → `allcourses.csv`
   - `getunhiddencourses.py` → visible courses only (`visible == 1`) → `unhidden-courses.csv`
   - Both hardcode URL/token, are HTTP-only, use a plain `requests.get` with no retry, and emit a
     `Course ID,Course Name` header row.
2. **Completion report** — `moodle_course_status-specific.py` reads a `--courses_file` list and
   produces `Moodle_Completion_Report_*.xlsx`.

A grilling / domain-modeling session (and live read-only API checks against
`https://moodle.mobileum.com`) established the ground truth and the changes below. The goals:
**consolidate** the two inventory scripts, **harden** the report's correctness/observability, and
**document** the toolset and domain.

### Verified domain facts (live API)
- Enrolment is definitive from `core_enrol_get_enrolled_users(courseid=…)`, but the response
  exposes **no enrol method and no enrol date** (only profile fields, `lastaccess`,
  `lastcourseaccess`, `roles`, `groups`, and on some hosts `enrolledcourses`).
- **All enrolment in this environment is self-enrolment;** there is no active allocation process,
  so a blanket `Course Allocated = No` on every user is misleading noise.
- Moodle cannot distinguish self-vs-allocated per user, so an external allocation spreadsheet
  must remain the only allocation signal → allocation checking is opt-in.
- The report does **not** filter hidden courses; visibility filtering is done upstream.
- `core_course_get_contents` can return **more modules than the completion API tracks** (live: 11
  modules vs 10 tracked statuses), so any "% of activities" must use the tracked count.
- `core_course_get_courses_by_field` also exposes `visible`, `enablecompletion`,
  `enrollmentmethods` per course (course-level only — still no per-user enrol method).

## Decisions

| Topic | Decision |
|---|---|
| Inventory scripts | Consolidate the two helpers into one **standalone** `get_courses.py`. |
| Shared code | **No** shared module; `get_courses.py` is self-contained with its own API call. |
| Hidden courses | Default visible-only; `--include-hidden` adds them; always emit a `Visible` column. |
| Transport | `get_courses.py` supports HTTP & HTTPS, `--insecure` for self-signed, retry, 120s timeout. |
| Allocation | Opt-in via explicit `--check_allocations`; default omits the column entirely. |
| Activity % | Add `Activity Completion %`; denominator = completion-tracked activities (`len(a_map)`). |
| Untracked modules | Show `—` instead of `Incomplete` for modules with no completion tracking. |
| Match strictness | Keep fuzzy substring allocation matching (deliberate trade-off → ADR). |
| Default filter | Keep 6-month last-course-access default, but log it **loudly** (WARNING + counts). |
| Header-row leak | Skip header lines in the report's `--courses_file` reader. |
| Docs | Separate `CLAUDE.md` (how to work) and `CONTEXT.md` (glossary) + two ADRs. |

## Component 1 — `get_courses.py` (new, standalone)

Replaces and deletes `getcoursedetails.py` and `getunhiddencourses.py`.

- **CLI:** `--url` (required), `--token` (required), `--output` (default `courses.csv`),
  `--include-hidden` (flag), `--insecure` (flag), `--timeout` (default **120**).
- **Behaviour:** call `core_course_get_courses`; default emit only `visible == 1`; with
  `--include-hidden`, emit all. Always write columns `Course ID, Course Name, Visible`.
- **Transport:** no hardcoded URL/token; HTTP & HTTPS; `--insecure` toggles TLS verify and
  suppresses urllib3 `InsecureRequestWarning`; small retry loop; non-zero exit on API error.

## Component 2 — `moodle_course_status-specific.py` (harden)

1. **`--check_allocations` (opt-in allocation).** `store_true`. When unset, do not build
   `allocations_lookup` and **omit the `Course Allocated` column** from the consolidated sheet.
   When set without `--allocations`/`--alloc_ctrl`, `ap.error(...)`.
2. **Conditional `Course Allocated` column.** Refactor the consolidated row (currently a positional
   `list` with `allocated_flag` at index 6, `_process_one_user` ~lines 447–460; headers
   ~lines 679–684) into a **header-keyed dict**, and drive `ws_main` output from a header list that
   includes `"Course Allocated"` only when the flag is on. Thread a `check_allocations` boolean
   `main()` → `process_one_course` → `_process_one_user`.
3. **`Activity Completion %` (additive).** In `_process_one_user`, from the tracked map `a_map`:
   `completed = sum(1 for v in a_map.values() if v == "Completed")`;
   `pct = round(100*completed/len(a_map)) if a_map else ""`. Add the column to the per-course
   `trailing` (~line 698) and consolidated headers. Leave binary `Completion %` untouched.
4. **Untracked-module fix.** Replace the `a_map.get(cmid, "Incomplete")` default (~line 437) so
   modules absent from completion tracking render as `—`, distinguishable from real `Incomplete`.
5. **Loud default-filter logging.** Keep the 6-month default cutoff, but raise the default-cutoff
   notice and the per-course "skipped N users" message (~lines 507–511, 616–618) to **WARNING**,
   including the cutoff date and counts.
6. **Header-row guard.** In the `--courses_file` reader (~lines 632–633), skip lines that
   case-insensitively equal `course id`, `course name`, or `courseid`.

## Component 3 — Documentation

- **`CLAUDE.md`** — working guide: the two-stage pipeline, how to run each script with example
  commands, gotchas (silent 6-month default, opt-in allocation, `--insecure` for self-signed),
  and the API base-URL/token pattern (no secrets committed).
- **`CONTEXT.md`** — glossary only: Enrolment, Self-enrolment, Allocation, Course Allocated,
  Allocation matching, Last Access vs Last Course Access, Course Completion Status, Completion %,
  Activity Completion %, Activity completion state, Visible/Hidden course, Course inventory.
- **`docs/adr/`** —
  - **0001** Last course access used as enrolment-date proxy (API exposes no enrol date).
  - **0002** Allocation is opt-in; matching is intentionally fuzzy substring.

## Testing / Verification

1. **Inventory default:** `python3 get_courses.py --url … --token …` → `courses.csv` lists only
   visible courses with a `Visible` column.
2. **Inventory hidden + TLS:** add `--include-hidden` (hidden rows appear) and run against an
   `https://` host with `--insecure` → succeeds without cert errors.
3. **Report default (no allocation):** run as in `getcoursereport.sh` → consolidated sheet has
   **no** `Course Allocated` column and **does** have `Activity Completion %`; a WARNING reports
   the 6-month cutoff and dropped counts.
4. **Flag without source:** `--check_allocations` alone → errors out.
5. **Flag with source:** `--check_allocations --allocations "File.xlsx,Sheet,Email,Courses"` →
   `Course Allocated` column returns; substring matches resolve to `Yes`.
6. **Activity %/untracked spot-check:** pick a user with known completions; verify
   `Activity Completion %` = completed ÷ tracked, and an untracked module shows `—`.
7. **Header guard:** confirm a `Course ID` header line in `courseid.txt` is skipped (no spurious
   lookup in logs).
8. Re-run the live read-only API checks and capture commands + output to a log file as proof.
