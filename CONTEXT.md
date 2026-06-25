# Domain Glossary

This file defines the key terms used across the Moodle Course Tools project. It contains domain definitions only — no implementation detail, command examples, or file paths.

---

**Course inventory** — A listing of courses available on the Moodle platform, produced by querying the Moodle course API. The inventory is the input that drives course selection for the completion report; it is supplied to the report via the `--courses_file` argument. The inventory pre-filters courses (for example, to visible-only) so that the report itself does not need to apply course-level visibility logic.

**Visible / Hidden course** — A Moodle course is visible when its `visible` field equals 1, meaning it appears in the course catalogue to students. A hidden course has `visible` equal to 0 and is not shown to students, though it may still have active enrolments. Because the report processes whatever courses are in the inventory, visibility filtering is the inventory's responsibility, not the report's.

**Enrolment** — Membership of a user in a specific Moodle course. Enrolment is the definitive record that a user has access to a course, as returned by Moodle's enrolled-users API (`core_enrol_get_enrolled_users`). The API does not expose the date on which enrolment occurred.

**Self-enrolment** — A form of enrolment in which a user joins a course themselves, without being enrolled by an administrator or instructor. In this environment, self-enrolment is the prevailing method by which users access courses. Because the Moodle API does not distinguish self-enrolled users from administratively enrolled users, self-enrolment cannot be identified programmatically from API data alone.

**Allocation** — An externally maintained assignment that states a particular user should complete a particular course. Allocation data originates from a spreadsheet outside Moodle and cannot be derived from the Moodle API. It represents an organisational expectation rather than an enrolment fact. Allocation checking is an opt-in feature of the report.

**Course Allocated** — A per-enrolment Yes/No indicator that records whether a user's email address matched an entry in the allocation data for the relevant course. This field is only present in the report output when allocation checking is enabled. Its absence from the report does not imply that a user is unallocated; it simply means allocation checking was not performed for that run.

**Allocation matching** — The process of determining whether an allocation entry corresponds to a given course. Matching is intentionally fuzzy: an allocation value is considered to match a course if it equals the course ID, equals the course full name or short name (case-insensitive), or appears as a substring within the course full name or short name. This approach is forgiving of loose or abbreviated entries in allocation spreadsheets.

**Last Access** — The timestamp of the user's most recent login to the Moodle platform, regardless of which course or activity they accessed. This is a platform-wide field (`lastaccess`) on the user record.

**Last Course Access** — The timestamp of the user's most recent access to a specific course (`lastcourseaccess`). This is a per-enrolment field returned by the enrolled-users API. Because the API does not expose an enrolment date, last course access is used as a proxy for enrolment date when applying date-based enrolment filters. Users who have enrolled but never accessed the course have a last course access of zero and are always retained by the filter.

**Course Completion Status** — The Moodle-level completion state for a user in a course: Completed, Incomplete, or N/A. A status of N/A indicates that completion tracking is not configured for the course or that the API returned no data. This field reflects the course-level completion criterion set in Moodle, not the proportion of activities completed.

**Completion %** — A binary numeric mirror of Course Completion Status: 100 when the status is Completed, 0 otherwise. This column is retained in the report for continuity with earlier versions; it is not a progress percentage and should not be interpreted as one.

**Activity Completion %** — The percentage of completion-tracked activities in a course that a user has completed, calculated as completed tracked activities divided by total tracked activities, rounded to the nearest integer. This field is blank when the course has no activities with completion tracking enabled in Moodle. It provides a progress indicator that the binary Completion % does not.

**Activity completion state** — The per-activity completion state for a user, as reported by Moodle's activity-completion API. Possible states are: Completed (Moodle state 1 or 2), Failed (state 3), Incomplete (state 0), or `—` (an em dash, used when the activity has no completion tracking enabled in Moodle — i.e., the activity is untracked).
