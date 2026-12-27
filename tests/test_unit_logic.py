"""Unit tests for the pure business logic (no AWS needed)."""
import importlib.util
import pathlib

from reglib import schedule as sched

ROOT = pathlib.Path(__file__).resolve().parent.parent


def _load(folder):
    spec = importlib.util.spec_from_file_location(f"unit_{folder}", ROOT / "src" / "functions" / folder / "app.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_meetings_overlap_rules():
    a = {"day": "MON", "start": "09:00", "end": "11:50"}
    assert sched.meetings_overlap(a, {"day": "MON", "start": "10:00", "end": "12:50"})
    assert not sched.meetings_overlap(a, {"day": "TUE", "start": "10:00", "end": "12:50"})
    assert not sched.meetings_overlap(a, {"day": "MON", "start": "11:50", "end": "13:00"})  # back-to-back is fine


def _check(index, course, credits, day, start="09:00", end="11:50", status="ELIGIBLE", reason=None):
    return {"index": index, "courseId": course, "sectionId": "01", "credits": credits, "status": status,
            "reason": reason, "detail": None, "courseName": course,
            "schedule": [{"day": day, "start": start, "end": end}]}


def test_resolve_request_order_is_priority_for_conflicts_and_credits():
    resolve = _load("resolve_conflicts").resolve
    checks = [_check(0, "A", 4, "MON"), _check(1, "B", 3, "MON", "10:00", "12:00"),  # conflicts with A
              _check(2, "C", 4, "TUE"), _check(3, "D", 3, "WED"), _check(4, "A", 4, "THU")]
    out = resolve("REG-X", checks, {"enrollments": [], "registeredCredits": 0}, max_credits=10)
    by_index = {d["index"]: (d["status"], d.get("reason")) for d in out["decisions"]}
    assert by_index == {0: ("CANDIDATE", None), 1: ("REJECTED", "TIME_CONFLICT"), 2: ("CANDIDATE", None),
                        3: ("REJECTED", "CREDIT_LIMIT_EXCEEDED"), 4: ("REJECTED", "DUPLICATE_COURSE_IN_REQUEST")}
    assert out["plannedCredits"] == 8


def test_resolve_existing_enrolment_conflict_and_already_enrolled():
    resolve = _load("resolve_conflicts").resolve
    context = {"registeredCredits": 4, "enrollments": [
        {"courseId": "A", "sectionId": "01", "credits": 4, "registrationId": "REG-OLD",
         "schedule": [{"day": "MON", "start": "09:00", "end": "11:50"}]}]}
    out = resolve("REG-NEW", [_check(0, "A", 4, "THU"), _check(1, "B", 3, "MON", "10:00", "12:00")], context, 18)
    assert [d["reason"] for d in out["decisions"]] == ["ALREADY_ENROLLED", "TIME_CONFLICT"]
    assert out["hasCandidates"] is False


def test_resolve_is_idempotent_for_own_earlier_enrolments():
    resolve = _load("resolve_conflicts").resolve
    context = {"registeredCredits": 4, "enrollments": [
        {"courseId": "A", "sectionId": "01", "credits": 4, "registrationId": "REG-1",
         "schedule": [{"day": "MON", "start": "09:00", "end": "11:50"}]}]}
    out = resolve("REG-1", [_check(0, "A", 4, "MON"), _check(1, "B", 3, "TUE")], context, 18)
    assert [(d["courseId"], d["status"], d.get("alreadyEnrolled")) for d in out["decisions"]] == \
        [("A", "CANDIDATE", True), ("B", "CANDIDATE", False)]
    assert out["plannedCredits"] == 7


def test_validate_document_rejects_bad_input():
    validate = _load("validate_request").validate_document
    _, problems = validate({"registrationId": "REG-1", "studentId": "STU-1", "semester": "2026-FALL",
                            "courses": [{"courseId": "SE4458", "sectionId": "01"}]})
    assert problems == []
    _, problems = validate({"registrationId": "X", "studentId": "STU-1", "semester": "FALL", "courses": []})
    assert len(problems) == 3
    _, problems = validate({"registrationId": "REG-1", "studentId": "STU-1", "semester": "2026-FALL",
                            "courses": [{"courseId": "se4458", "sectionId": "1"}]})
    assert len(problems) == 2


def test_compute_outcome_statuses():
    compute = _load("finalize_registration").compute_outcome
    base = {"validation": {"valid": True, "registrationId": "REG-1",
                           "request": {"studentId": "STU-1", "semester": "2026-FALL",
                                       "courses": [{"courseId": "A", "sectionId": "01"},
                                                   {"courseId": "B", "sectionId": "01"}]}},
            "studentChecks": {"eligibility": {"eligible": True}, "tuition": {"cleared": True}},
            "resolution": {"decisions": [{"index": 0, "courseId": "A", "sectionId": "01", "status": "CANDIDATE"},
                                         {"index": 1, "courseId": "B", "sectionId": "01", "status": "REJECTED",
                                          "reason": "TIME_CONFLICT"}]},
            "enrollmentResults": [{"index": 0, "courseId": "A", "sectionId": "01", "credits": 4,
                                   "status": "APPROVED"}]}
    out = compute(base)
    assert out["status"] == "PARTIALLY_APPROVED" and out["approvedCredits"] == 4

    rejected = {**base, "studentChecks": {"eligibility": {"eligible": True},
                                          "tuition": {"cleared": False, "reason": "OUTSTANDING_TUITION"}}}
    out = compute(rejected)
    assert out["status"] == "REJECTED"
    assert [i["reason"] for i in out["items"]] == ["OUTSTANDING_TUITION", "OUTSTANDING_TUITION"]
