import csv as _csv

from get_courses import select_course_rows, write_csv


def test_write_csv_has_header_and_rows(tmp_path):
    out = tmp_path / "courses.csv"
    write_csv([(1, "A", "Yes"), (2, "B", "No")], str(out))
    with open(out, newline="") as f:
        rows = list(_csv.reader(f))
    assert rows[0] == ["Course ID", "Course Name", "Visible"]
    assert rows[1] == ["1", "A", "Yes"]
    assert rows[2] == ["2", "B", "No"]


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
