def test_activity_pct_empty(report):
    assert report.activity_completion_pct({}) == ""

def test_activity_pct_half(report):
    assert report.activity_completion_pct({1: "Completed", 2: "Incomplete"}) == 50

def test_activity_pct_failed_not_completed(report):
    a = {1: "Completed", 2: "Failed", 3: "Completed", 4: "Incomplete"}
    assert report.activity_completion_pct(a) == 50

def test_activity_pct_all_done(report):
    assert report.activity_completion_pct({1: "Completed", 2: "Completed"}) == 100
