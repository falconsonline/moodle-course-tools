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
