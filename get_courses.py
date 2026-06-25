#!/usr/bin/env python3
"""get_courses.py — list Moodle courses to CSV (visible-only by default)."""

import argparse
import csv
import sys
import time

import requests
import urllib3

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
REQUEST_TIMEOUT = 120          # seconds
RETRY_COUNT = 3
RETRY_SLEEP_SECONDS = 1.5


# ---------------------------------------------------------------------------
# Core logic
# ---------------------------------------------------------------------------

def select_course_rows(courses, include_hidden):
    rows = []
    for c in courses:
        visible = c.get("visible", 1)
        if not include_hidden and visible != 1:
            continue
        rows.append((c.get("id"), c.get("fullname", ""), "Yes" if visible == 1 else "No"))
    return rows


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
