# Moodle Course Tools — Working Guide

## Overview

This project is a two-stage pipeline for generating per-user activity-completion reports from a Moodle instance.

**Stage 1 — Course inventory** (`get_courses.py`): Queries the Moodle REST API and writes a CSV of course IDs and names. By default it returns only visible courses.

**Stage 2 — Completion report** (`moodle_course_status-specific.py`): Reads the CSV produced in Stage 1 via `--courses_file`, then queries enrolments, activity completion, and (optionally) allocation data for each course, and writes a timestamped Excel workbook.

---

## Running Stage 1: get_courses.py

Visible courses only (default):

```bash
venv/bin/python get_courses.py \
  --url https://your-moodle-instance.example.com \
  --token YOUR_TOKEN_HERE \
  --output courses.csv
```

Include hidden courses:

```bash
venv/bin/python get_courses.py \
  --url https://your-moodle-instance.example.com \
  --token YOUR_TOKEN_HERE \
  --output courses.csv \
  --include-hidden
```

Self-signed certificate (skip SSL verification):

```bash
venv/bin/python get_courses.py \
  --url https://your-moodle-instance.example.com \
  --token YOUR_TOKEN_HERE \
  --output courses.csv \
  --insecure
```

---

## Running Stage 2: moodle_course_status-specific.py

Basic run (processes courses listed in courses.csv):

```bash
venv/bin/python moodle_course_status-specific.py \
  --url https://your-moodle-instance.example.com \
  --token YOUR_TOKEN_HERE \
  --courses_file courses.csv
```

With self-signed cert and allocation checking:

```bash
venv/bin/python moodle_course_status-specific.py \
  --url https://your-moodle-instance.example.com \
  --token YOUR_TOKEN_HERE \
  --courses_file courses.csv \
  --insecure \
  --check_allocations \
  --alloc_ctrl AllocControl.xlsx
```

Limit to users who have accessed a course within the last 90 days:

```bash
venv/bin/python moodle_course_status-specific.py \
  --url https://your-moodle-instance.example.com \
  --token YOUR_TOKEN_HERE \
  --courses_file courses.csv \
  --enrol_days 90
```

---

## Running Tests

```bash
venv/bin/python -m pytest
```

---

## Gotchas

### Default 6-month last-course-access filter is active and logged at WARNING

When neither `--enrol_after` nor `--enrol_days` is passed, the script defaults to a 6-month rolling cutoff based on `lastcourseaccess`. This is now logged at WARNING level so it is visible in standard output. The filter **excludes** users whose last course access predates the cutoff. Users who have never accessed the course (`lastcourseaccess = 0`) are **always kept** — they are not excluded by this filter.

To suppress the filter entirely, pass a date far in the past, for example `--enrol_after 2000-01-01`.

### --check_allocations is opt-in

Without `--check_allocations`, the `Course Allocated` column is omitted entirely from the output. No "No" values appear; the column simply does not exist. This is intentional: allocation data comes from an external spreadsheet, not from the Moodle API, so absence of the flag means no allocation inference is made.

### Activity Completion % vs Completion %

- **Completion %** — binary: 100 if the course is marked Completed in Moodle, 0 otherwise. This mirrors `Course Completion Status` and is kept for continuity with earlier reports.
- **Activity Completion %** — ratio of completed tracked activities to total tracked activities for that user in that course (rounded to nearest integer, e.g. 67 for 2 of 3). Blank (`""`) when no tracked activities exist for the course.

### Untracked activities show `—`, not "Incomplete"

If an activity has completion tracking disabled in Moodle, its per-activity column in the per-course sheet shows `—` (an em dash), not "Incomplete". "Incomplete" is reserved for tracked activities where the user has not yet met the completion criterion.

---

## URL and Token

URL and token must be supplied as CLI arguments on every run. Never commit real tokens or real Moodle URLs to this repository. Use placeholder values in documentation and scripts:

- URL placeholder: `https://your-moodle-instance.example.com`
- Token placeholder: `YOUR_TOKEN_HERE`
