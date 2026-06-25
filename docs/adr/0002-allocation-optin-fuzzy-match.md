# ADR 0002: Allocation checking is opt-in with intentionally fuzzy matching

**Status:** Accepted

---

## Context

All enrolment in this Moodle environment is self-enrolment: users enrol themselves in courses without an administrative allocation step. There is no active allocation process that assigns courses to users before they enrol. The Moodle REST API returns no field that distinguishes self-enrolled users from administratively enrolled users, so allocation cannot be inferred from API data alone.

Allocation data comes from external spreadsheets maintained by the organisation. These spreadsheets may contain course identifiers that are abbreviated, informally worded, or inconsistently formatted relative to the course names in Moodle. Requiring exact matches would produce many false negatives.

---

## Decision

Allocation checking is off by default and enabled only when the `--check_allocations` flag is passed. This flag requires `--allocations` or `--alloc_ctrl` to supply the external allocation data.

When allocation checking is on, matching between an allocation entry and a Moodle course is intentionally fuzzy. An allocation value is treated as matching a course if any of the following conditions holds (all comparisons are case-insensitive):

1. The allocation value, after stripping non-digit characters, equals the numeric course ID.
2. The allocation value exactly equals the course full name or short name.
3. The allocation value appears as a substring of the course full name or short name.

When allocation checking is off, the `Course Allocated` column is omitted entirely from the output. No "No" values are written; the column does not exist in the report.

---

## Consequences

- Reports run without `--check_allocations` contain no allocation information, which is the correct behaviour when no allocation data is available or relevant.
- The omission of the column (rather than populating it with "No") avoids misleading readers into thinking a definitive allocation check was performed.
- The fuzzy substring match is forgiving of loose spreadsheet entries, reducing false negatives.
- A short or generic allocation value (for example, "excel") could match multiple courses, producing silent over-matching. This is an accepted trade-off: over-matching is less harmful than under-matching in this context, and operators are expected to use sufficiently specific allocation values.
- The matching logic (course ID, exact name, substring) is applied uniformly regardless of how the allocation data is supplied (via `--allocations` or `--alloc_ctrl`).
