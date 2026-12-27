"""ValidateRequest

Responsibility:
  1. Read the uploaded registration JSON file from S3.
  2. Validate its structure (required fields, formats, limits).
  3. Claim the registrationId in the Registrations table with a conditional
     write. This is the idempotency gate: a second upload of the same
     registrationId (or a duplicate S3/EventBridge delivery) is detected here
     and the workflow ends without touching enrolments or capacity.
     A Retry of this same execution re-claims its own record (it is not a
     duplicate), and a record stuck in PROCESSING by an aborted/timed-out
     execution can be taken over by a new upload.

Input  (from Step Functions): {"bucket", "key", "executionId"}
Output: {"registrationId", "valid", "reason", "details", "isDuplicate",
         "existingStatus", "request", "simulateFailure", "s3"}
"""
import json
import os
import re
import urllib.parse
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

from reglib import db, executions
from reglib.errors import PermanentError, lambda_handler, log, simulation_enabled

s3 = boto3.client("s3")

MAX_FILE_BYTES = 64 * 1024
MAX_COURSES_PER_REQUEST = 10
REGISTRATION_ID_RE = re.compile(r"^REG-[A-Za-z0-9-]{1,40}$")
STUDENT_ID_RE = re.compile(r"^STU-[A-Za-z0-9]{1,20}$")
SEMESTER_RE = re.compile(r"^\d{4}-(FALL|SPRING|SUMMER)$")
COURSE_ID_RE = re.compile(r"^[A-Z]{2,5}\d{3,4}$")
SECTION_ID_RE = re.compile(r"^\d{2}$")
SIMULATION_VALUES = {"TRANSIENT", "PERMANENT", "NOTIFICATION"}


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _read_object(bucket, raw_key):
    """Read the uploaded file with ONE GetObject call (no head-then-get race:
    size, ETag and body always belong to the same object version).

    The key is tried exactly as delivered by EventBridge first and, if that
    object does not exist, URL-decoded, so names with spaces or '+' work
    whichever way the key is encoded.

    Returns (key, body, etag, problem)."""
    candidates = [raw_key]
    decoded = urllib.parse.unquote_plus(raw_key)
    if decoded != raw_key:
        candidates.append(decoded)
    last_code = ""
    for key in candidates:
        try:
            resp = s3.get_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            last_code = exc.response.get("Error", {}).get("Code", "")
            if last_code in ("NoSuchKey", "404", "NotFound"):
                continue
            if last_code in ("AccessDenied", "403"):
                raise PermanentError(f"Cannot read s3://{bucket}/{key}: {last_code}") from exc
            raise
        etag = resp.get("ETag", "").strip('"')
        if resp.get("ContentLength", 0) > MAX_FILE_BYTES:
            resp["Body"].close()
            return key, None, etag, f"File is larger than {MAX_FILE_BYTES} bytes"
        return key, resp["Body"].read(), etag, None
    raise PermanentError(f"Cannot read s3://{bucket}/{raw_key}: {last_code or 'NoSuchKey'}")


def _decode_json(body):
    """Parse JSON, accepting a UTF-8 byte-order mark (Windows Notepad adds one)."""
    return json.loads(body.decode("utf-8-sig"))


def validate_document(doc):
    """Return (normalised_request, list_of_problems)."""
    problems = []
    if not isinstance(doc, dict):
        return {}, ["Request body must be a JSON object"]

    reg_id = doc.get("registrationId")
    student_id = doc.get("studentId")
    semester = doc.get("semester")
    courses = doc.get("courses")

    if not isinstance(reg_id, str) or not REGISTRATION_ID_RE.match(reg_id):
        problems.append("registrationId is missing or malformed (expected REG-xxxx)")
    if not isinstance(student_id, str) or not STUDENT_ID_RE.match(student_id):
        problems.append("studentId is missing or malformed (expected STU-xxx)")
    if not isinstance(semester, str) or not SEMESTER_RE.match(semester):
        problems.append("semester is missing or malformed (expected YYYY-FALL|SPRING|SUMMER)")

    normalised_courses = []
    if not isinstance(courses, list) or not courses:
        problems.append("courses must be a non-empty list")
    elif len(courses) > MAX_COURSES_PER_REQUEST:
        problems.append(f"At most {MAX_COURSES_PER_REQUEST} courses per request")
    else:
        for i, course in enumerate(courses):
            if not isinstance(course, dict):
                problems.append(f"courses[{i}] must be an object")
                continue
            cid, sid = course.get("courseId"), course.get("sectionId")
            if not isinstance(cid, str) or not COURSE_ID_RE.match(cid):
                problems.append(f"courses[{i}].courseId is missing or malformed")
            if not isinstance(sid, str) or not SECTION_ID_RE.match(sid):
                problems.append(f"courses[{i}].sectionId is missing or malformed (expected two digits)")
            normalised_courses.append({"courseId": cid, "sectionId": sid})

    simulate = doc.get("simulateFailure")
    if simulate is not None and simulate not in SIMULATION_VALUES:
        problems.append(f"simulateFailure must be one of {sorted(SIMULATION_VALUES)}")

    request = {
        "registrationId": reg_id if isinstance(reg_id, str) else None,
        "studentId": student_id if isinstance(student_id, str) else None,
        "semester": semester if isinstance(semester, str) else None,
        "courses": normalised_courses if not problems else [],
    }
    return request, problems


def _fallback_registration_id(key, etag):
    """Requests without a usable registrationId still get a record so that the
    rejection is persisted and visible. The id combines the file name with the
    first characters of the object's ETag (content hash): re-uploading the same
    broken file is a duplicate, a different broken file with the same name is not."""
    safe = re.sub(r"[^A-Za-z0-9-]", "-", key.rsplit("/", 1)[-1].rsplit(".", 1)[0])[:40]
    suffix = re.sub(r"[^A-Za-z0-9]", "", etag)[:8] or "noetag"
    return f"INVALID-{safe}-{suffix}"


def _execution_status(execution_arn):
    """Status of an earlier workflow execution, or None if it cannot be read."""
    return executions.execution_status(execution_arn)


def claim_registration(registration_id, request, key, execution_id):
    """Conditional put that makes this execution the owner of registrationId.

    The claim succeeds when:
      * the registrationId is new, or
      * its earlier attempt ended in FAILED (re-submission after a failure), or
      * it is already owned by THIS execution (a Retry of this Lambda after the
        put succeeded but the invocation still failed, e.g. a timeout), or
      * it is stuck in PROCESSING because its execution was aborted, timed out
        or failed without reaching the Catch (stale claim takeover).
    Anything else is a duplicate.

    Returns (claimed: bool, existing_status: str | None)."""
    table = db.table("REGISTRATIONS")
    item = {
        "pk": registration_id,
        "sk": "META",
        "registrationId": registration_id,
        "studentId": request.get("studentId") or "UNKNOWN",
        "semester": request.get("semester") or "UNKNOWN",
        "status": "PROCESSING",
        "receivedAt": _now(),
        "s3Key": key,
        "executionId": execution_id,
        "requestedCourses": request.get("courses", []),
    }
    try:
        table.put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(pk) OR #s = :failed OR executionId = :me",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":failed": "FAILED", ":me": execution_id},
        )
        return True, None
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise

    existing = table.get_item(Key={"pk": registration_id, "sk": "META"}, ConsistentRead=True).get("Item", {})
    previous = existing.get("executionId")
    if existing.get("status") == "PROCESSING" and previous and \
            _execution_status(previous) in executions.DEAD_STATUSES:
        try:
            # Only take over if nobody else has taken it over in the meantime.
            table.put_item(
                Item={**item, "takenOverFrom": previous},
                ConditionExpression="#s = :processing AND executionId = :previous",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={":processing": "PROCESSING", ":previous": previous},
            )
            log("stale_claim_taken_over", registrationId=registration_id, previousExecution=previous)
            return True, None
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            existing = table.get_item(Key={"pk": registration_id, "sk": "META"}).get("Item", {})
    return False, existing.get("status")


@lambda_handler
def handler(event, context):
    bucket = event["bucket"]
    execution_id = event.get("executionId", "local")
    active_semester = os.environ.get("ACTIVE_SEMESTER")

    key, body, etag, size_problem = _read_object(bucket, event["key"])
    doc, problems = None, []
    if size_problem:
        problems = [size_problem]
    else:
        try:
            doc = _decode_json(body)
        except (ValueError, UnicodeDecodeError):
            problems = ["File is not valid JSON (UTF-8 expected)"]

    request, doc_problems = validate_document(doc) if doc is not None else ({}, [])
    problems.extend(doc_problems)
    reason = "INVALID_REQUEST" if problems else None

    # Registration is only open for the configured semester. Checked after the
    # structural checks so that a malformed semester is reported as such.
    if not problems and active_semester and request["semester"] != active_semester:
        problems.append(f"Registration is not open for {request['semester']} "
                        f"(open semester: {active_semester})")
        reason = "REGISTRATION_NOT_OPEN"
        request["courses"] = []

    registration_id = request.get("registrationId")
    if not registration_id or not REGISTRATION_ID_RE.match(registration_id):
        registration_id = _fallback_registration_id(key, etag)
    request["registrationId"] = registration_id
    request.setdefault("studentId", None)
    request.setdefault("semester", None)
    request.setdefault("courses", [])

    simulate = doc.get("simulateFailure") if isinstance(doc, dict) else None
    if not simulation_enabled() or simulate not in SIMULATION_VALUES:
        simulate = None

    claimed, existing_status = claim_registration(registration_id, request, key, execution_id)
    result = {
        "registrationId": registration_id,
        "executionId": execution_id,
        "valid": not problems,
        "reason": reason,
        "details": problems,
        "isDuplicate": not claimed,
        "existingStatus": existing_status,
        "request": request,
        "simulateFailure": simulate,
        "s3": {"bucket": bucket, "key": key, "etag": etag},
    }
    log("request_validated", registrationId=registration_id, valid=result["valid"], reason=reason,
        duplicate=result["isDuplicate"], problems=problems)
    return result
