#!/usr/bin/env python3
"""
Moodle Course Status Script
---------------------------

Filename: moodle_course_status-specific.py
Version: 1.3.0
Author: testuser
Created: 2025-11-19 (updated 2026-06-23)
Description:
    Baseline script plus enhancements:
    - Embedded version metadata
    - Structured logging (console + file)
    - Support for allocation control Excel (alloc_ctrl) listing multiple allocation sources
    - Support for old-style --allocations CLI entries
    - Support for multiple course columns per row and multiple rows per user
    - Matching Option C: match by course fullname, shortname, course id, case-insensitive partial matches
    - Per-thread requests.Session for connection reuse (SSL handshake amortised)
    - Inner thread pool for per-user API parallelism within each course
    - --enrol_after filter (uses lastcourseaccess as proxy; Moodle REST API does not expose enrolment dates)
    - --insecure flag for self-signed certificates
"""

__version__ = "1.3.0"

import argparse
import logging
import re
import threading
import time
import urllib3
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta

import requests
from requests.adapters import HTTPAdapter
from urllib.parse import urlparse, urlunparse
from openpyxl import Workbook, load_workbook
from openpyxl.utils import get_column_letter, column_index_from_string

# ----------------- Settings -----------------
DEFAULT_MAX_THREADS = 8
DEFAULT_USER_THREADS = 20
REQUEST_TIMEOUT = 120
RETRY_COUNT = 3
RETRY_SLEEP_SECONDS = 1.5
DEFAULT_ENROL_MONTHS = 6
MAX_CONCURRENT_API = 30  # global cap on simultaneous Moodle API calls
# --------------------------------------------

# Per-thread session (avoids SSL handshake on every request)
_thread_local = threading.local()
_ssl_verify = True   # set once by main() before any threads start
_base_netloc = ""    # e.g. "10.10.19.237" — set by main(); redirects to other hosts are rewritten to this
_api_semaphore: threading.Semaphore = threading.Semaphore(MAX_CONCURRENT_API)


def _get_session():
    if not hasattr(_thread_local, "session"):
        s = requests.Session()
        s.verify = _ssl_verify
        adapter = HTTPAdapter(pool_connections=10, pool_maxsize=DEFAULT_USER_THREADS + 5)
        s.mount("https://", adapter)
        s.mount("http://", adapter)
        _thread_local.session = s
    return _thread_local.session


# ---------- Logging setup helper ----------
def setup_logging(level="INFO", logfile=None):
    level_obj = getattr(logging, level.upper(), logging.INFO)
    handlers = [logging.StreamHandler()]
    if logfile:
        handlers.append(logging.FileHandler(logfile))
    for h in handlers:
        h.setLevel(level_obj)
    logging.basicConfig(
        level=level_obj,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=handlers,
    )


logger = logging.getLogger(__name__)


# ---------- Helpers ----------
def sanitize_sheet_name(name):
    cleaned = re.sub(r"[^A-Za-z0-9]", "", str(name or ""))
    return cleaned[:31]


def col_to_index(col_spec):
    if col_spec is None:
        raise ValueError("Column spec is None")
    s = str(col_spec).strip()
    if not s:
        raise ValueError("Empty column spec")
    if s.isdigit():
        return int(s)
    return column_index_from_string(s.upper())


def ts_to_str(ts):
    return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S") if ts else ""


def read_courses_file(path):
    """Read course identifiers from a file, one per line or CSV first-column."""
    headers = {"course id", "course name", "courseid", "visible"}
    out = []
    with open(path) as f:
        for line in f:
            s = line.strip()
            if not s:
                continue
            # Support CSV: take only the first comma-separated field
            token = s.split(",")[0].strip()
            if not token or token.lower() in headers:
                continue
            out.append(token)
    return out


def activity_completion_pct(a_map):
    """Percentage of completion-tracked activities marked Completed. '' if none tracked."""
    if not a_map:
        return ""
    completed = sum(1 for v in a_map.values() if v == "Completed")
    return round(100 * completed / len(a_map))


# ---------- Moodle API helpers ----------
def _follow_redirects(session, r):
    """
    Follow redirects manually.
    For redirects to an external hostname, attempt the request via the command-line IP
    with a Host header set to the external name (avoids slow/unreliable external DNS path).
    Falls back to the external URL directly if the IP still redirects (infinite-loop guard).
    """
    seen = set()
    for _ in range(10):
        if not r.is_redirect:
            return r
        loc = r.headers.get("Location", "")
        if not loc:
            break
        p = urlparse(loc)
        if _base_netloc and p.netloc and p.netloc != _base_netloc:
            # Try internal IP with Host header to avoid going out to external network
            ip_loc = urlunparse(p._replace(netloc=_base_netloc))
            if ip_loc not in seen:
                seen.add(ip_loc)
                logger.debug("Redirect via IP: %s  Host: %s", ip_loc, p.netloc)
                r = session.get(ip_loc, timeout=REQUEST_TIMEOUT, allow_redirects=False,
                                headers={"Host": p.netloc})
                continue
            # IP still redirects — fall back to external URL and let requests handle it
            logger.debug("IP redirect loop; falling back to external URL: %s", loc)
            return session.get(loc, timeout=REQUEST_TIMEOUT, allow_redirects=True)
        else:
            if loc in seen:
                break
            seen.add(loc)
            r = session.get(loc, timeout=REQUEST_TIMEOUT, allow_redirects=False)
    return r


def call_moodle(url, token, function, params=None):
    """Generic Moodle REST call with retries, using a per-thread session."""
    if params is None:
        params = {}
    full = f"{url}/webservice/rest/server.php"
    base = {
        "wstoken": token,
        "wsfunction": function,
        "moodlewsrestformat": "json",
        **params,
    }
    session = _get_session()
    for attempt in range(1, RETRY_COUNT + 1):
        try:
            with _api_semaphore:
                r = session.post(full, params=base, timeout=REQUEST_TIMEOUT, allow_redirects=False)
                r = _follow_redirects(session, r)
            r.raise_for_status()
            data = r.json()
            if isinstance(data, dict) and data.get("exception"):
                raise RuntimeError(
                    f"Moodle exception: {data.get('message')} | {data.get('errorcode')}"
                )
            return data
        except Exception as e:
            logger.debug("Moodle call failed (attempt %s): %s", attempt, e)
            if attempt == RETRY_COUNT:
                raise
            time.sleep(RETRY_SLEEP_SECONDS * attempt)
    return None


def get_all_courses(url, token, specific_courses=None):
    data = call_moodle(url, token, "core_course_get_courses_by_field")
    courses = data.get("courses", [])
    if specific_courses:
        specific_lower = [c.lower() for c in specific_courses]
        courses = [
            c for c in courses
            if str(c["id"]) in specific_lower or c["fullname"].lower() in specific_lower
        ]
    return courses


def get_course_users(url, token, course_id):
    return call_moodle(url, token, "core_enrol_get_enrolled_users", {"courseid": course_id})


def get_course_activities(url, token, course_id):
    sections = call_moodle(url, token, "core_course_get_contents", {"courseid": course_id})
    activities = {}
    for sec in sections:
        for mod in sec.get("modules", []):
            if mod.get("uservisible", True) and not mod.get("deletioninprogress", False):
                cmid = mod.get("id")
                activities[cmid] = {"name": mod.get("name"), "modname": mod.get("modname")}
    return activities


def get_course_completion(url, token, course_id, user_id):
    try:
        resp = call_moodle(
            url, token, "core_completion_get_course_completion_status",
            {"courseid": course_id, "userid": user_id},
        )
        if isinstance(resp, dict) and "completionstatus" in resp:
            completed = resp["completionstatus"].get("completed", None)
            return (100, "Completed") if completed else (0, "Incomplete")
    except Exception:
        pass
    return 0, "N/A"


def get_activity_completion(url, token, course_id, user_id):
    out = {}
    try:
        data = call_moodle(
            url, token, "core_completion_get_activities_completion_status",
            {"courseid": course_id, "userid": user_id},
        )
        for s in data.get("statuses", []):
            cmid = s.get("cmid")
            state = s.get("state", 0)
            if state in (1, 2):
                out[cmid] = "Completed"
            elif state == 3:
                out[cmid] = "Failed"
            else:
                out[cmid] = "Incomplete"
    except Exception:
        pass
    return out


def role_names(user):
    try:
        return ", ".join(
            r.get("name", str(r.get("roleid", ""))) for r in user.get("roles", [])
        )
    except Exception:
        return ""


def flatten_custom_fields(user):
    d = {}
    for f in user.get("customfields", []) or []:
        key = f.get("shortname") or f.get("name")
        d[key] = f.get("value", "")
    return d


# ---------- Allocation loading (control Excel + CLI style) ----------
def parse_course_cols_spec(spec):
    if not spec:
        return []
    spec = str(spec)
    if "|" in spec:
        return [p.strip() for p in spec.split("|") if p.strip()]
    if "," in spec:
        return [p.strip() for p in spec.split(",") if p.strip()]
    return [spec.strip()]


def load_alloc_from_definition(filename, sheet_name, email_col_spec, course_cols_spec_list, start_row=2):
    allocations = {}
    try:
        wb = load_workbook(filename=filename, data_only=True)
    except Exception as e:
        logger.error("Failed to open workbook %s: %s", filename, e)
        return allocations

    if sheet_name not in wb.sheetnames:
        logger.error("Sheet %s not found in %s (available: %s)", sheet_name, filename, wb.sheetnames)
        return allocations

    ws = wb[sheet_name]
    try:
        email_col_idx = col_to_index(email_col_spec)
        course_col_idx_list = [col_to_index(c) for c in course_cols_spec_list]
    except Exception as e:
        logger.error("Invalid column spec for %s:%s - %s", filename, sheet_name, e)
        return allocations

    for row in ws.iter_rows(min_row=start_row, values_only=True):
        email_val = row[email_col_idx - 1] if len(row) >= email_col_idx else None
        if not email_val:
            continue
        email = str(email_val).strip().lower()
        if not email:
            continue
        for cc in course_col_idx_list:
            course_val = row[cc - 1] if len(row) >= cc else None
            if not course_val:
                continue
            course_l = str(course_val).strip().lower()
            if course_l:
                allocations.setdefault(email, set()).add(course_l)

    logger.info("Loaded %d users from %s:%s", len(allocations), filename, sheet_name)
    return allocations


def load_allocations_from_cli_defs(definitions):
    merged = {}
    for entry in definitions or []:
        parts = [p.strip() for p in entry.split(",", 3)]
        if len(parts) != 4:
            logger.error("Invalid allocation definition (expected 4 comma-separated values): %s", entry)
            continue
        filename, sheet, email_col, course_cols = parts
        alloc = load_alloc_from_definition(filename, sheet, email_col, parse_course_cols_spec(course_cols))
        for email, courses in alloc.items():
            merged.setdefault(email, set()).update(courses)
    logger.info("Total unique users loaded via --allocations: %d", len(merged))
    return merged


def load_alloc_ctrl_file(control_file, control_sheet=None):
    merged = {}
    try:
        wb = load_workbook(filename=control_file, data_only=True)
    except Exception as e:
        logger.error("Failed to open control workbook %s: %s", control_file, e)
        return merged

    sheet = control_sheet or wb.sheetnames[0]
    if sheet not in wb.sheetnames:
        logger.error("Control sheet %s not found in %s (available: %s)", sheet, control_file, wb.sheetnames)
        return merged

    ws = wb[sheet]
    header = [
        str(c).strip() if c is not None else ""
        for c in next(ws.iter_rows(min_row=1, max_row=1, values_only=True))
    ]
    hmap = {idx: h.lower().replace(" ", "") for idx, h in enumerate(header)}
    col_idx_input = col_idx_sheet = col_idx_email = col_idx_coursecols = None
    for idx, h in hmap.items():
        if h in ("inputfilename", "filename", "file"):
            col_idx_input = idx + 1
        elif h in ("sheet", "sheetname"):
            col_idx_sheet = idx + 1
        elif h in ("emailcol", "email", "emailcolumn"):
            col_idx_email = idx + 1
        elif h in ("coursecols", "coursecolumns", "courses"):
            col_idx_coursecols = idx + 1
    if not all([col_idx_input, col_idx_sheet, col_idx_email, col_idx_coursecols]):
        logger.warning("Control file %s header not fully recognised; falling back to column order 1,2,3,4", control_file)
        col_idx_input = col_idx_input or 1
        col_idx_sheet = col_idx_sheet or 2
        col_idx_email = col_idx_email or 3
        col_idx_coursecols = col_idx_coursecols or 4

    for row in ws.iter_rows(min_row=2, values_only=True):
        try:
            fname = row[col_idx_input - 1] if len(row) >= col_idx_input else None
            sname = row[col_idx_sheet - 1] if len(row) >= col_idx_sheet else None
            ecol = row[col_idx_email - 1] if len(row) >= col_idx_email else None
            ccols = row[col_idx_coursecols - 1] if len(row) >= col_idx_coursecols else None
        except Exception as e:
            logger.debug("Skipping malformed control row: %s (%s)", row, e)
            continue
        if not all([fname, sname, ecol, ccols]):
            continue
        alloc = load_alloc_from_definition(str(fname), str(sname), str(ecol), parse_course_cols_spec(ccols))
        for email, courses in alloc.items():
            merged.setdefault(email, set()).update(courses)

    logger.info("Total unique users loaded via control file %s: %d", control_file, len(merged))
    return merged


# ---------- Course matching (Option C) ----------
def course_matches_allocation(course_obj, alloc_value):
    if not alloc_value:
        return False
    alloc_val = str(alloc_value).strip().lower()

    try:
        num = int(re.sub(r"\D", "", alloc_val)) if re.search(r"\d", alloc_val) else None
    except Exception:
        num = None
    course_id = course_obj.get("id")
    if num is not None and course_id is not None:
        try:
            if int(course_id) == int(num):
                return True
        except Exception:
            pass

    fullname = (course_obj.get("fullname") or "").strip().lower()
    shortname = (course_obj.get("shortname") or "").strip().lower()
    if alloc_val in (fullname, shortname):
        return True
    if alloc_val in fullname or alloc_val in shortname:
        return True
    return False


# ---------- Per-user processing (runs in inner thread pool) ----------
def _process_one_user(u, course, url, token, activity_columns, allocations_lookup):
    uid = u.get("id")
    cid = course.get("id")
    cname = course.get("fullname", "") or ""
    cshort = course.get("shortname", "") or ""

    base_user = {
        "User ID": uid,
        "Full Name": u.get("fullname", ""),
        "Username": u.get("username", ""),
        "Email": u.get("email", ""),
        "Department": u.get("department", ""),
        "Institution": u.get("institution", ""),
        "City": u.get("city", ""),
        "Country": u.get("country", ""),
        "Last Access": ts_to_str(u.get("lastaccess")),
        "Last Course Access": ts_to_str(u.get("lastcourseaccess")),
        "Role(s)": role_names(u),
    }
    base_user.update(flatten_custom_fields(u))

    c_pct, c_status = get_course_completion(url, token, cid, uid)
    a_map = get_activity_completion(url, token, cid, uid)

    course_row = {
        "Course ID": cid,
        "Course Name": cname,
        "Course Shortname": cshort,
        **base_user,
        "Course Completion Status": c_status,
        "Completion %": c_pct,
    }
    for cmid, colname in activity_columns:
        course_row[colname] = a_map.get(cmid, "—")
    course_row["Activity Completion %"] = activity_completion_pct(a_map)

    email_lower = (u.get("email") or "").strip().lower()
    allocated_flag = "No"
    if email_lower and allocations_lookup:
        for alloc_val in allocations_lookup.get(email_lower, set()):
            if course_matches_allocation(course, alloc_val):
                allocated_flag = "Yes"
                break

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

    enrollment_row = {
        "User ID": uid,
        "Full Name": u.get("fullname", ""),
        "Username": u.get("username", ""),
        "Email": u.get("email", ""),
        "Course ID": cid,
        "Course Name": cname,
        "Course Shortname": cshort,
        "Role(s)": role_names(u),
        "Last Access": ts_to_str(u.get("lastaccess")),
        "Last Course Access": ts_to_str(u.get("lastcourseaccess")),
    }

    return course_row, consolidated_row, enrollment_row


# ---------- Processing single course ----------
def process_one_course(course, url, token, allocations_lookup, enrol_after_ts, user_threads):
    cid = course.get("id")
    cname = course.get("fullname", "") or ""

    logger.info("Processing course: %s (ID=%s)", cname, cid)

    activities = get_course_activities(url, token, cid)
    activity_columns = [
        (cmid, f"{meta['modname'].capitalize()}: {meta['name']}")
        for cmid, meta in activities.items()
    ]

    try:
        users = get_course_users(url, token, cid)
    except Exception as e:
        logger.error("Failed to get users for course %s: %s", cname, e)
        return [], [], [], [col for _, col in activity_columns]

    # Filter by last course access date (proxy for enrolment date).
    # Users who have never accessed (lastcourseaccess=0) are always included.
    if enrol_after_ts:
        total = len(users)
        users = [
            u for u in users
            if not u.get("lastcourseaccess") or u.get("lastcourseaccess", 0) >= enrol_after_ts
        ]
        skipped = total - len(users)
        if skipped:
            logger.warning(
                "Course %s: skipped %d users whose last course access predates %s",
                cname, skipped,
                datetime.fromtimestamp(enrol_after_ts).strftime("%Y-%m-%d"),
            )

    per_course_rows, consolidated_rows, enrollment_rows = [], [], []

    with ThreadPoolExecutor(max_workers=user_threads) as ex:
        futures = {
            ex.submit(_process_one_user, u, course, url, token, activity_columns, allocations_lookup): u
            for u in users
        }
        for fut in as_completed(futures):
            try:
                cr, consr, enrr = fut.result()
                per_course_rows.append(cr)
                consolidated_rows.append(consr)
                enrollment_rows.append(enrr)
            except Exception as e:
                u = futures[fut]
                logger.warning("Error processing user %s in %s: %s", u.get("email", u.get("id")), cname, e)

    return per_course_rows, consolidated_rows, enrollment_rows, [col for _, col in activity_columns]


def autosize_columns(ws):
    for col_idx in range(1, ws.max_column + 1):
        col_letter = get_column_letter(col_idx)
        max_len = max(
            (len(str(row[0])) for row in ws.iter_rows(min_col=col_idx, max_col=col_idx, values_only=True) if row[0] is not None),
            default=0,
        )
        ws.column_dimensions[col_letter].width = min(max(12, max_len + 2), 60)


# ---------- Main ----------
def main():
    ap = argparse.ArgumentParser(description="Moodle: per-activity completion report (single or all courses)")
    ap.add_argument("--url", required=True, help="Moodle base URL")
    ap.add_argument("--token", required=True, help="Moodle web service token")
    ap.add_argument("--threads", type=int, default=DEFAULT_MAX_THREADS,
                    help="Max concurrent courses (default: %(default)s)")
    ap.add_argument("--user_threads", type=int, default=DEFAULT_USER_THREADS,
                    help="Max concurrent users per course (default: %(default)s)")
    ap.add_argument("--courseid", type=int, help="Process only this course ID")
    ap.add_argument("--courses_file", help="File with course IDs or names, one per line")
    ap.add_argument("--allocations", nargs="*",
                    help='Allocation definitions: "File.xlsx,Sheet,EmailCol,CourseCols"')
    ap.add_argument("--alloc_ctrl", help="Control Excel listing allocation sources")
    ap.add_argument("--alloc_ctrl_sheet", help="Sheet name inside alloc_ctrl workbook")
    ap.add_argument("--check_allocations", action="store_true",
                    help="Cross-reference enrolments against allocation source(s) and add the "
                         "'Course Allocated' column. Requires --allocations or --alloc_ctrl.")
    ap.add_argument("--enrol_after", metavar="YYYY-MM-DD",
                    help=(
                        "Only include users whose last course access is on or after this date (YYYY-MM-DD). "
                        f"Default when neither flag is set: {DEFAULT_ENROL_MONTHS} months before today. "
                        "If used together with --enrol_days, the flag covering the lesser period is applied. "
                        "NOTE: Moodle REST API does not expose enrolment dates; last course access is used as a proxy."
                    ))
    ap.add_argument("--enrol_days", type=int, metavar="DAYS",
                    help=(
                        "Only include users whose last course access is within the last N days "
                        "(e.g. --enrol_days 90 = today minus 90 days). "
                        "If used together with --enrol_after, the flag covering the lesser period is applied."
                    ))
    ap.add_argument("--logfile", help="Log file path (optional)")
    ap.add_argument("--loglevel", default="INFO", help="Log level (DEBUG, INFO, WARNING, ERROR)")
    ap.add_argument("--insecure", action="store_true",
                    help="Disable SSL certificate verification (for self-signed certs)")

    args = ap.parse_args()

    setup_logging(level=args.loglevel, logfile=args.logfile)
    logger.info("Moodle Course Status Script v%s starting at %s", __version__, datetime.now().strftime("%Y-%m-%d %H:%M:%S"))

    global _ssl_verify
    _ssl_verify = not args.insecure
    if not _ssl_verify:
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        logger.warning("SSL certificate verification disabled (--insecure)")

    # Resolve enrol_after threshold
    now = datetime.now()
    if args.enrol_days is not None and args.enrol_after:
        try:
            dt_after = datetime.strptime(args.enrol_after, "%Y-%m-%d")
        except ValueError:
            ap.error(f"--enrol_after must be YYYY-MM-DD, got: {args.enrol_after}")
        dt_days = (now - timedelta(days=args.enrol_days)).replace(hour=0, minute=0, second=0, microsecond=0)
        if dt_days >= dt_after:
            enrol_after_dt = dt_days
            logger.info(
                "Enrolment filter: both flags provided; using --enrol_days %d (%s) as it covers a lesser period than --enrol_after %s",
                args.enrol_days, dt_days.strftime("%Y-%m-%d"), args.enrol_after,
            )
        else:
            enrol_after_dt = dt_after
            logger.info(
                "Enrolment filter: both flags provided; using --enrol_after %s as it covers a lesser period than --enrol_days %d (%s)",
                args.enrol_after, args.enrol_days, dt_days.strftime("%Y-%m-%d"),
            )
    elif args.enrol_days is not None:
        enrol_after_dt = (now - timedelta(days=args.enrol_days)).replace(hour=0, minute=0, second=0, microsecond=0)
        logger.info("Enrolment filter: using --enrol_days %d (cutoff: %s)", args.enrol_days, enrol_after_dt.strftime("%Y-%m-%d"))
    elif args.enrol_after:
        try:
            enrol_after_dt = datetime.strptime(args.enrol_after, "%Y-%m-%d")
        except ValueError:
            ap.error(f"--enrol_after must be YYYY-MM-DD, got: {args.enrol_after}")
        logger.info("Enrolment filter: using --enrol_after %s", enrol_after_dt.strftime("%Y-%m-%d"))
    else:
        enrol_after_dt = (now - timedelta(days=DEFAULT_ENROL_MONTHS * 30)).replace(hour=0, minute=0, second=0, microsecond=0)
        logger.warning(
            "No --enrol_after/--enrol_days given: DEFAULTING to last %d months "
            "(cutoff %s). Users whose last course access predates this are EXCLUDED "
            "(never-accessed users are kept).",
            DEFAULT_ENROL_MONTHS, enrol_after_dt.strftime("%Y-%m-%d"),
        )
    enrol_after_ts = int(enrol_after_dt.timestamp())

    url = args.url.rstrip("/")
    token = args.token
    max_threads = max(1, args.threads)
    user_threads = max(1, args.user_threads)

    global _base_netloc
    _base_netloc = urlparse(url).netloc
    logger.info("Base URL netloc for redirect rewriting: %s", _base_netloc)

    specific_courses = None
    if args.courses_file:
        specific_courses = read_courses_file(args.courses_file)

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

    if args.courseid:
        courses = get_all_courses(url, token, [str(args.courseid)])
        logger.info("Processing only course ID=%s (%d found)", args.courseid, len(courses))
    else:
        courses = get_all_courses(url, token, specific_courses)
        logger.info("Found %d courses.", len(courses))

    consolidated_all, enrollment_all, per_course_results = [], [], []

    with ThreadPoolExecutor(max_workers=max_threads) as ex:
        fut_map = {
            ex.submit(process_one_course, c, url, token, allocations_lookup, enrol_after_ts, user_threads): c
            for c in courses
        }
        for fut in as_completed(fut_map):
            course = fut_map[fut]
            cname = course.get("fullname", "")
            cshort = course.get("shortname", f"course_{course.get('id')}")
            try:
                per_course_rows, consolidated_rows, enrollment_rows, act_cols = fut.result()
                per_course_results.append((cshort, per_course_rows, act_cols))
                consolidated_all.extend(consolidated_rows)
                enrollment_all.extend(enrollment_rows)
                logger.info("Done: %s (%d user rows)", cname, len(per_course_rows))
            except Exception as e:
                logger.exception("Error processing %s: %s", cname, e)

    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"Moodle_Completion_Report_{ts}.xlsx"
    wb = Workbook()
    ws_main = wb.active
    ws_main.title = "All Courses – Consolidated"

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

    for cshort, rows, act_cols in sorted(per_course_results, key=lambda x: x[0].lower()):
        ws = wb.create_sheet(title=sanitize_sheet_name(cshort) or "Course")
        base_headers = [
            "Course ID", "Course Name", "Course Shortname",
            "User ID", "Full Name", "Username", "Email",
            "Department", "Institution", "City", "Country",
            "Last Access", "Last Course Access", "Role(s)",
        ]
        trailing = ["Completion %", "Activity Completion %", "Course Completion Status"]
        headers = base_headers + list(act_cols) + trailing
        ws.append(headers)
        for r in rows:
            ws.append([r.get(h, "") for h in headers])
        autosize_columns(ws)

    ws_en = wb.create_sheet(title="Enrollments")
    en_headers = [
        "User ID", "Full Name", "Username", "Email",
        "Course ID", "Course Name", "Course Shortname",
        "Role(s)", "Last Access", "Last Course Access",
    ]
    ws_en.append(en_headers)
    for r in enrollment_all:
        ws_en.append([r.get(h, "") for h in en_headers])
    autosize_columns(ws_en)

    wb.save(filename)
    logger.info("Report saved: %s", filename)
    print(f"\n✅ Report saved: {filename}")


if __name__ == "__main__":
    main()
