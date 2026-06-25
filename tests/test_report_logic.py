def test_activity_pct_empty(report):
    assert report.activity_completion_pct({}) == ""

def test_activity_pct_half(report):
    assert report.activity_completion_pct({1: "Completed", 2: "Incomplete"}) == 50

def test_activity_pct_failed_not_completed(report):
    a = {1: "Completed", 2: "Failed", 3: "Completed", 4: "Incomplete"}
    assert report.activity_completion_pct(a) == 50

def test_activity_pct_all_done(report):
    assert report.activity_completion_pct({1: "Completed", 2: "Completed"}) == 100

def test_read_courses_file_skips_header(report, tmp_path):
    p = tmp_path / "courseid.txt"
    p.write_text("Course ID\n206\n14\n\nCourseID\nCourse Name\n54\n")
    assert report.read_courses_file(str(p)) == ["206", "14", "54"]

def test_read_courses_file_handles_csv_rows(report, tmp_path):
    """get_courses.py produces multi-column CSV; only the first column (ID) should be extracted."""
    p = tmp_path / "courses.csv"
    p.write_text("Course ID,Course Name,Visible\n206,Intro to Python,Yes\n14,Advanced SQL,No\n")
    assert report.read_courses_file(str(p)) == ["206", "14"]
