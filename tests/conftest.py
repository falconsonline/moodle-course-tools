import importlib.util
import os
import pytest

_REPO = os.path.dirname(os.path.dirname(__file__))

def _load_report():
    path = os.path.join(_REPO, "moodle_course_status-specific.py")
    spec = importlib.util.spec_from_file_location("report", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

@pytest.fixture(scope="session")
def report():
    return _load_report()
