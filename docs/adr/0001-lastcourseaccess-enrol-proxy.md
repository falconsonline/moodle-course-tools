# ADR 0001: Use lastcourseaccess as enrolment-date proxy

**Status:** Accepted

---

## Context

The Moodle REST API endpoint `core_enrol_get_enrolled_users` returns information about users enrolled in a course, but it does not include an enrolment date per user. There is no other standard REST API call that reliably surfaces when a user was enrolled in a specific course.

The report needs to support filtering by a notional enrolment date, so that operators can restrict output to users who enrolled recently (via `--enrol_after` and `--enrol_days`). Without an enrolment date, some proxy field must be used.

---

## Decision

Use `lastcourseaccess` — the timestamp of the user's most recent access to the specific course — as the proxy for enrolment date. When either `--enrol_after` or `--enrol_days` is supplied (or when the default 6-month filter is applied), the script compares each enrolled user's `lastcourseaccess` value against the computed cutoff timestamp and excludes users whose last course access predates it.

Users whose `lastcourseaccess` is zero (i.e. they enrolled but have never accessed the course) are always included, regardless of the cutoff.

---

## Consequences

- Users who enrolled recently but have not yet accessed the course are always included, which is the desired behaviour.
- Users who enrolled a long time ago but accessed the course recently (for example, returning learners) are also included, even if their original enrolment predates the cutoff. The filter cannot distinguish a recent re-visit from a recent enrolment.
- Users who enrolled recently but whose only access was before the cutoff date are incorrectly excluded. This is an accepted inaccuracy given the API limitation.
- The filter is explicitly labelled an approximation in log output. When the default 6-month cutoff applies (neither flag supplied), the script logs a WARNING to make the implicit exclusion visible.
- If Moodle's REST API is extended in future to expose an enrolment date, this proxy can be replaced without changing the filter interface.
