"""Regression tests for the idempotency claim and for persisting failures."""
import json
import pathlib

from boto3.dynamodb.conditions import Key

from workflow_runner import make_interpreter, registration_record, s3_object_created_event

ROOT = pathlib.Path(__file__).resolve().parent.parent
EXEC_A = "arn:aws:states:eu-central-1:123456789012:execution:wf:exec-a"
EXEC_B = "arn:aws:states:eu-central-1:123456789012:execution:wf:exec-b"


def _upload(aws, file_name, key=None):
    key = key or f"incoming/{file_name}"
    aws["s3"].put_object(Bucket="test-incoming", Key=key, Body=(ROOT / "test-data" / file_name).read_bytes())
    return key


def _validate(aws, key, execution_id):
    return aws["handlers"]["ValidateRequestFunction"](
        {"bucket": "test-incoming", "key": key, "executionId": execution_id}, None)


def _validate_module(aws):
    import sys
    return sys.modules["fn_validate_request"]


def test_retry_of_same_execution_is_not_a_duplicate(aws):
    """Lambda succeeded in writing the claim but the invocation failed (e.g. timeout)
    and Step Functions retried it: the retry must NOT be treated as a duplicate."""
    key = _upload(aws, "T01-valid-registration.json")
    assert _validate(aws, key, EXEC_A)["isDuplicate"] is False
    retry = _validate(aws, key, EXEC_A)
    assert retry["isDuplicate"] is False and retry["valid"] is True


def test_other_execution_while_first_is_running_is_a_duplicate(aws, monkeypatch):
    key = _upload(aws, "T01-valid-registration.json")
    _validate(aws, key, EXEC_A)
    monkeypatch.setattr(_validate_module(aws), "_execution_status", lambda arn: "RUNNING")
    second = _validate(aws, key, EXEC_B)
    assert second["isDuplicate"] is True and second["existingStatus"] == "PROCESSING"


def test_stale_processing_claim_is_taken_over(aws, monkeypatch):
    """First execution was aborted while PROCESSING: a re-upload processes it."""
    key = _upload(aws, "T01-valid-registration.json")
    _validate(aws, key, EXEC_A)
    monkeypatch.setattr(_validate_module(aws), "_execution_status", lambda arn: "ABORTED")
    second = _validate(aws, key, EXEC_B)
    assert second["isDuplicate"] is False
    meta, _ = registration_record(aws, "REG-1001")
    assert meta["executionId"] == EXEC_B and meta["takenOverFrom"] == EXEC_A


def test_unknown_execution_status_is_treated_as_duplicate(aws):
    key = _upload(aws, "T01-valid-registration.json")
    _validate(aws, key, EXEC_A)
    # moto has no such execution -> status unknown -> safe default is "duplicate"
    assert _validate(aws, key, EXEC_B)["isDuplicate"] is True


def test_unreadable_file_failure_is_persisted(aws):
    run = make_interpreter("registration.asl.json", aws).run(
        s3_object_created_event("test-incoming", "incoming/missing-file.json"))
    assert run["status"] == "FAILED" and run["error"] == "PermanentError"
    meta, courses = registration_record(aws, "FAILED-missing-file")
    assert meta["status"] == "FAILED" and meta["errorType"] == "PermanentError"
    assert meta["processedAt"] and meta["s3Key"] == "incoming/missing-file.json"


def test_failed_request_has_processed_at_and_items(aws):
    key = _upload(aws, "T10-permanent-failure.json")
    run = make_interpreter("registration.asl.json", aws).run(s3_object_created_event("test-incoming", key))
    assert run["status"] == "FAILED"
    meta, courses = registration_record(aws, "REG-10001")
    assert meta["status"] == "FAILED" and meta["processedAt"] and "Simulated permanent" in meta["errorMessage"]
    assert courses == {"SE3355-02": "PROCESSING_FAILED"}


def test_failed_request_marks_courses_enrolled_before_the_failure(aws):
    """If the failure happens after enrolment (e.g. in Finalize), the items say so."""
    enroll = aws["handlers"]["EnrollCourseFunction"]
    enroll({"item": {"index": 0, "courseId": "SE3355", "sectionId": "02", "credits": 3, "schedule": []},
            "registrationId": "REG-X", "studentId": "STU-110", "semester": "2026-FALL", "maxCredits": 18}, None)
    aws["dynamodb"].Table(aws["tables"]["REGISTRATIONS"]).put_item(
        Item={"pk": "REG-X", "sk": "META", "status": "PROCESSING", "semester": "2026-FALL", "receivedAt": "t"})
    state = {"validation": {"registrationId": "REG-X", "request": {
                 "studentId": "STU-110", "semester": "2026-FALL",
                 "courses": [{"courseId": "SE3355", "sectionId": "02"}, {"courseId": "MATH2001", "sectionId": "01"}]}},
             "error": {"Error": "States.Timeout", "Cause": ""}}
    aws["handlers"]["FinalizeRegistrationFunction"]({"mode": "FAILED", "state": state}, None)
    meta, courses = registration_record(aws, "REG-X")
    assert courses == {"SE3355-02": "APPROVED", "MATH2001-01": "PROCESSING_FAILED"}
    assert int(meta["approvedCount"]) == 1


def test_resubmitting_a_failed_request_reprocesses_it(aws, monkeypatch):
    monkeypatch.setenv("ALLOW_FAILURE_SIMULATION", "false")  # the hook is off -> second run succeeds
    key = _upload(aws, "T10-permanent-failure.json")
    monkeypatch.setenv("ALLOW_FAILURE_SIMULATION", "true")
    first = make_interpreter("registration.asl.json", aws).run(s3_object_created_event("test-incoming", key))
    assert first["status"] == "FAILED"
    monkeypatch.setenv("ALLOW_FAILURE_SIMULATION", "false")
    second = make_interpreter("registration.asl.json", aws).run(
        s3_object_created_event("test-incoming", key))
    assert second["status"] == "SUCCEEDED"
    meta, courses = registration_record(aws, "REG-10001")
    assert meta["status"] == "APPROVED" and courses == {"SE3355-02": "APPROVED"}
