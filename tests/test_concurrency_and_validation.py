"""Concurrency (check-then-act) and input-validation tests."""
import json
import pathlib
import sys
import threading

import pytest
from boto3.dynamodb.conditions import Key

from workflow_runner import make_interpreter, registration_record, s3_object_created_event

ROOT = pathlib.Path(__file__).resolve().parent.parent
EXEC_A = "arn:aws:states:eu-central-1:123456789012:execution:wf:exec-a"
EXEC_B = "arn:aws:states:eu-central-1:123456789012:execution:wf:exec-b"


def _put_request(aws, key, body):
    aws["s3"].put_object(Bucket="test-incoming", Key=key, Body=json.dumps(body).encode())
    return key


def _request(reg_id, student, courses, semester="2026-FALL"):
    return {"registrationId": reg_id, "studentId": student, "semester": semester,
            "courses": [{"courseId": c, "sectionId": s} for c, s in courses]}


def _enrollments(aws, student):
    return aws["dynamodb"].Table(aws["tables"]["ENROLLMENTS"]).query(
        KeyConditionExpression=Key("pk").eq(student))["Items"]


# --------------------------------------------------------------- student lock

def test_lock_serialises_one_student_and_is_reentrant(aws):
    from reglib import locks
    assert locks.acquire("STU-101", "2026-FALL", EXEC_A)["locked"]
    assert locks.acquire("STU-101", "2026-FALL", EXEC_A)["locked"]          # retry of same execution
    with pytest.raises(locks.StudentBusyError):
        locks.acquire("STU-101", "2026-FALL", EXEC_B)                       # other execution waits
    assert locks.acquire("STU-102", "2026-FALL", EXEC_B)["locked"]          # other student: no wait
    assert locks.release("STU-101", "2026-FALL", EXEC_B) is False           # not the holder
    assert locks.release("STU-101", "2026-FALL", EXEC_A) is True
    assert locks.acquire("STU-101", "2026-FALL", EXEC_B)["locked"]


def test_expired_lock_can_be_taken(aws):
    from reglib import locks
    locks.acquire("STU-101", "2026-FALL", EXEC_A, now=1_000)
    assert locks.acquire("STU-101", "2026-FALL", EXEC_B, now=1_000 + locks.LOCK_SECONDS + 1)["locked"]


def test_lock_of_dead_execution_is_taken(aws, monkeypatch):
    from reglib import executions, locks
    locks.acquire("STU-101", "2026-FALL", EXEC_A)
    monkeypatch.setattr(executions, "execution_status", lambda arn: "ABORTED")
    assert locks.acquire("STU-101", "2026-FALL", EXEC_B)["locked"]


def test_concurrent_requests_of_one_student_cannot_create_a_timetable_clash(aws):
    """Two requests of the SAME student run at the same time, each asking for a
    course that clashes with the other one (Mon 09:00-11:50 vs Mon 10:00-12:50).
    Without serialisation both could pass the conflict check. With the lock,
    exactly one is enrolled and the other gets TIME_CONFLICT."""
    a = _put_request(aws, "incoming/race-a.json", _request("REG-RA", "STU-106", [("SE4458", "01")]))
    b = _put_request(aws, "incoming/race-b.json", _request("REG-RB", "STU-106", [("SE3301", "01")]))
    results = {}

    def run(name, key):
        interp = make_interpreter("registration.asl.json", aws, retry_sleep=0.02)
        results[name] = interp.run(s3_object_created_event("test-incoming", key))

    threads = [threading.Thread(target=run, args=("A", a)), threading.Thread(target=run, args=("B", b))]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    assert results["A"]["status"] == results["B"]["status"] == "SUCCEEDED", results
    outcomes = sorted([registration_record(aws, "REG-RA")[1]["SE4458-01"],
                       registration_record(aws, "REG-RB")[1]["SE3301-01"]])
    assert outcomes == ["APPROVED", "TIME_CONFLICT"]
    assert len(_enrollments(aws, "STU-106")) == 1
    # lock released at the end
    assert "Item" not in aws["dynamodb"].Table(aws["tables"]["STUDENTS"]).get_item(
        Key={"pk": "STU-106", "sk": "LOCK#2026-FALL"})


def test_request_waiting_too_long_for_the_lock_fails_cleanly(aws):
    from reglib import locks
    locks.acquire("STU-106", "2026-FALL", EXEC_A)   # held by a live execution that never finishes
    key = _put_request(aws, "incoming/waiting.json", _request("REG-W", "STU-106", [("SE4458", "01")]))
    run = make_interpreter("registration.asl.json", aws).run(s3_object_created_event("test-incoming", key))
    assert run["status"] == "FAILED" and run["error"] == "StudentBusyError"
    assert sum(":retry:StudentBusyError" in t for t in run["trace"]) == 8
    meta, courses = registration_record(aws, "REG-W")
    assert meta["status"] == "FAILED" and courses == {"SE4458-01": "PROCESSING_FAILED"}
    assert _enrollments(aws, "STU-106") == []
    # the other execution's lock was NOT released by the failed one
    assert aws["dynamodb"].Table(aws["tables"]["STUDENTS"]).get_item(
        Key={"pk": "STU-106", "sk": "LOCK#2026-FALL"})["Item"]["lockedBy"] == EXEC_A


# ------------------------------------------------ commit-time re-validation

def _enroll(aws, student="STU-106", course="SE4402", section="01", prereqs=("SE2001",), execution_id=None):
    event = {"item": {"index": 0, "courseId": course, "sectionId": section, "credits": 3, "schedule": [],
                      "prerequisites": list(prereqs)},
             "registrationId": "REG-T", "studentId": student, "semester": "2026-FALL", "maxCredits": 18}
    if execution_id:
        event["executionId"] = execution_id
    return aws["handlers"]["EnrollCourseFunction"](event, None)


def _section_count(aws, course, section):
    return int(aws["dynamodb"].Table(aws["tables"]["COURSES"]).get_item(
        Key={"pk": course, "sk": f"SECTION#2026-FALL#{section}"})["Item"]["enrolledCount"])


def test_student_suspended_after_the_check_is_not_enrolled(aws):
    aws["dynamodb"].Table(aws["tables"]["STUDENTS"]).update_item(
        Key={"pk": "STU-106", "sk": "PROFILE"}, UpdateExpression="SET #s = :s",
        ExpressionAttributeNames={"#s": "status"}, ExpressionAttributeValues={":s": "SUSPENDED"})
    result = _enroll(aws)
    assert (result["status"], result["reason"]) == ("REJECTED", "ELIGIBILITY_CHANGED")
    assert _section_count(aws, "SE4402", "01") == 0 and _enrollments(aws, "STU-106") == []


def test_tuition_debt_added_after_the_check_is_not_enrolled(aws):
    aws["dynamodb"].Table(aws["tables"]["STUDENTS"]).update_item(
        Key={"pk": "STU-106", "sk": "PROFILE"}, UpdateExpression="SET tuitionStatus = :t, outstandingBalance = :b",
        ExpressionAttributeValues={":t": "OUTSTANDING", ":b": 500})
    assert _enroll(aws)["reason"] == "ELIGIBILITY_CHANGED"


def test_prerequisite_changed_after_the_check_is_not_enrolled(aws):
    aws["dynamodb"].Table(aws["tables"]["ACADEMIC_HISTORY"]).update_item(
        Key={"pk": "STU-106", "sk": "SE2001"}, UpdateExpression="SET completionStatus = :f",
        ExpressionAttributeValues={":f": "FAILED"})
    assert _enroll(aws)["reason"] == "PREREQUISITE_NOT_MET"
    assert _section_count(aws, "SE4402", "01") == 0


def test_enrolment_without_the_lock_is_refused(aws):
    from reglib import locks
    from reglib.errors import PermanentError
    locks.acquire("STU-106", "2026-FALL", EXEC_B)
    with pytest.raises(PermanentError):
        _enroll(aws, execution_id=EXEC_A)
    assert _section_count(aws, "SE4402", "01") == 0
    assert _enroll(aws, execution_id=EXEC_B)["status"] == "APPROVED"


def test_finalize_does_not_overwrite_a_registration_it_does_not_own(aws):
    tbl = aws["dynamodb"].Table(aws["tables"]["REGISTRATIONS"])
    tbl.put_item(Item={"pk": "REG-O", "sk": "META", "status": "PROCESSING", "executionId": EXEC_B,
                       "semester": "2026-FALL", "receivedAt": "t"})
    state = {"validation": {"registrationId": "REG-O", "valid": True, "request": {
        "studentId": "STU-106", "semester": "2026-FALL", "courses": []}},
        "error": {"Error": "X", "Cause": ""}}
    aws["handlers"]["FinalizeRegistrationFunction"]({"mode": "FAILED", "state": state, "executionId": EXEC_A}, None)
    assert tbl.get_item(Key={"pk": "REG-O", "sk": "META"})["Item"]["status"] == "PROCESSING"


# ----------------------------------------------------------- input validation

def _validate(aws, key, execution_id=EXEC_A):
    return aws["handlers"]["ValidateRequestFunction"](
        {"bucket": "test-incoming", "key": key, "executionId": execution_id}, None)


def test_utf8_bom_is_accepted(aws):
    body = b"\xef\xbb\xbf" + json.dumps(_request("REG-BOM", "STU-101", [("SE3301", "02")])).encode()
    aws["s3"].put_object(Bucket="test-incoming", Key="incoming/bom.json", Body=body)
    assert _validate(aws, "incoming/bom.json")["valid"] is True


@pytest.mark.parametrize("delivered_key", ["incoming/my file+v2.json", "incoming/my+file%2Bv2.json"])
def test_key_works_raw_or_url_encoded(aws, delivered_key):
    _put_request(aws, "incoming/my file+v2.json", _request("REG-KEY", "STU-101", [("SE3301", "02")]))
    out = _validate(aws, delivered_key)
    assert out["valid"] is True and out["s3"]["key"] == "incoming/my file+v2.json"


def test_semester_not_open_is_rejected(aws):
    key = _put_request(aws, "incoming/n.json", _request("REG-N", "STU-101", [("SE3301", "02")], "2027-SPRING"))
    out = _validate(aws, key)
    assert out["valid"] is False and out["reason"] == "REGISTRATION_NOT_OPEN"


def test_different_broken_files_with_the_same_name_are_not_duplicates(aws):
    aws["s3"].put_object(Bucket="test-incoming", Key="incoming/broken.json", Body=b"{ not json")
    first = _validate(aws, "incoming/broken.json", EXEC_A)
    aws["s3"].put_object(Bucket="test-incoming", Key="incoming/broken.json", Body=b"[1, 2")
    second = _validate(aws, "incoming/broken.json", EXEC_B)
    assert first["registrationId"] != second["registrationId"] and second["isDuplicate"] is False
    aws["s3"].put_object(Bucket="test-incoming", Key="incoming/broken.json", Body=b"[1, 2")
    third = _validate(aws, "incoming/broken.json", "arn:other")
    assert third["registrationId"] == second["registrationId"] and third["isDuplicate"] is True


@pytest.mark.parametrize("doc,problem", [
    ({"registrationId": "REG-1", "studentId": "STU-1", "semester": "2026-FALL",
      "courses": [{"courseId": "SE4458", "sectionId": 1}]}, "sectionId"),
    ({"registrationId": "REG-1", "studentId": "STU-1", "semester": "2026-FALL",
      "courses": [{"courseId": "SE4458", "sectionId": "01"}] * 11}, "At most 10"),
    ({"registrationId": "REG-1", "studentId": "STU-1", "semester": "2026-FALL",
      "courses": ["SE4458-01"]}, "must be an object"),
    ({"registrationId": "REG-1", "studentId": 101, "semester": "2026-FALL",
      "courses": [{"courseId": "SE4458", "sectionId": "01"}]}, "studentId"),
    ({"registrationId": "REG-1", "studentId": "STU-1", "semester": "2026-FALL",
      "courses": [{"courseId": "SE4458", "sectionId": "01"}], "simulateFailure": "BOOM"}, "simulateFailure"),
])
def test_validation_problems_are_reported(aws, doc, problem):
    from fn_validate_request import validate_document  # loaded by the aws fixture in other tests
    _, problems = validate_document(doc)
    assert any(problem in p for p in problems), problems


def test_report_rejects_invalid_semester_input(aws):
    run = make_interpreter("reporting.asl.json", aws).run({"semester": "FALL"})
    assert run["status"] == "FAILED" and run["error"] == "PermanentError"


def test_inconsistent_seed_data_is_rejected():
    import seed_data
    seed = json.loads((ROOT / "data" / "seed_data.json").read_text())
    seed["sections"][0]["schedule"] = [{"day": "MON", "start": "12:00", "end": "10:00"}]
    seed["existingEnrollments"].append(dict(seed["existingEnrollments"][0], studentId="STU-101"))
    with pytest.raises(ValueError) as err:
        seed_data.build_items(seed)
    assert "invalid meeting" in str(err.value) and "over capacity" in str(err.value)
