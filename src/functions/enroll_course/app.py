"""EnrollCourse  (runs once per accepted course inside a Map state)

Responsibility: atomically enrol the student in ONE course section.

Everything checked earlier in the workflow was read at an earlier moment
("check"); this function is the moment of "act". To avoid check-then-act
races, every rule that could have changed in between is checked AGAIN inside
the same DynamoDB TransactWriteItems call that writes the enrolment. Either
all of the following hold and all writes happen, or nothing is written:

  writes
  1. Put the enrolment         - condition: no enrolment for (student, semester, course)
                                 -> no duplicate enrolment / no second section
  2. Increment section count   - condition: section exists AND enrolledCount < capacity
                                 -> two students can never both take the last seat
  3. Add to the term credits   - condition: registeredCredits <= maxCredits - credits
                                 -> requests together cannot exceed the credit limit
  condition checks (no write)
  4. Student profile           - still ACTIVE, tuition PAID, no outstanding balance
  5. Student lock              - this execution still holds the student's lock
  6. Each prerequisite         - still PASSED in the academic history

So rejected courses never consume capacity, and a student who is suspended,
gets a tuition debt or has a grade corrected while the request is running is
not enrolled. The ClientRequestToken makes a retried call idempotent for 10
minutes; after that, an existing enrolment with the same registrationId is
recognised and reported as APPROVED.

Input : {"item": <decision from ResolveConflictsAndCredits>, "registrationId",
         "studentId", "semester", "maxCredits", "executionId"}
Output: {"index","courseId","sectionId","credits","status": "APPROVED"|"REJECTED","reason","detail"}
"""
import uuid
from datetime import datetime, timezone

from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import ClientError

from reglib import db
from reglib.errors import PermanentError, TransientError, lambda_handler, log

TOKEN_NAMESPACE = uuid.UUID("6f1c1d3e-6a53-4c0e-9b8e-5e4458000000")
_ser = TypeSerializer().serialize

# What to report when a given part of the transaction fails its condition.
FAILURE_REASONS = {
    "ENROLLMENT": ("ALREADY_ENROLLED", None),
    "SECTION": ("SECTION_FULL", "No seats left when the enrolment was committed"),
    "CREDITS": ("CREDIT_LIMIT_EXCEEDED", "Credit limit reached when the enrolment was committed"),
    "PROFILE": ("ELIGIBILITY_CHANGED", "Student status or tuition changed while the request was processed"),
    "PREREQUISITE": ("PREREQUISITE_NOT_MET", "A prerequisite is no longer recorded as PASSED"),
}


def _result(item, status, reason=None, detail=None):
    return {"index": item["index"], "courseId": item["courseId"], "sectionId": item["sectionId"],
            "credits": int(item.get("credits", 0)), "status": status, "reason": reason, "detail": detail}


def build_transaction(event, now):
    """Return (transact_items, kinds) where kinds[i] names the purpose of item i."""
    item = event["item"]
    registration_id, student_id, semester = event["registrationId"], event["studentId"], event["semester"]
    max_credits = int(event["maxCredits"])
    credits = int(item.get("credits", 0))
    enrollment = {
        "pk": student_id, "sk": db.enrollment_sk(semester, item["courseId"]), "studentId": student_id,
        "semester": semester, "courseId": item["courseId"], "sectionId": item["sectionId"],
        "courseName": item.get("courseName"), "credits": credits, "schedule": item.get("schedule", []),
        "registrationId": registration_id, "enrolledAt": now,
    }
    tx, kinds = [], []

    tx.append({"Put": {
        "TableName": db.table_name("ENROLLMENTS"),
        "Item": {k: _ser(v) for k, v in enrollment.items()},
        "ConditionExpression": "attribute_not_exists(pk)",
    }}); kinds.append("ENROLLMENT")

    tx.append({"Update": {
        "TableName": db.table_name("COURSES"),
        "Key": {"pk": _ser(item["courseId"]), "sk": _ser(db.section_sk(semester, item["sectionId"]))},
        "UpdateExpression": "SET enrolledCount = enrolledCount + :one, lastEnrollmentAt = :now",
        "ConditionExpression": "attribute_exists(pk) AND enrolledCount < #capacity",
        "ExpressionAttributeNames": {"#capacity": "capacity"},  # reserved word
        "ExpressionAttributeValues": {":one": _ser(1), ":now": _ser(now)},
    }}); kinds.append("SECTION")

    tx.append({"Update": {
        "TableName": db.table_name("STUDENTS"),
        "Key": {"pk": _ser(student_id), "sk": _ser(db.term_sk(semester))},
        "UpdateExpression": "ADD registeredCredits :c SET semester = :sem, updatedAt = :now",
        "ConditionExpression": "attribute_not_exists(registeredCredits) OR registeredCredits <= :limit",
        "ExpressionAttributeValues": {":c": _ser(credits), ":sem": _ser(semester), ":now": _ser(now),
                                      ":limit": _ser(max_credits - credits)},
    }}); kinds.append("CREDITS")

    tx.append({"ConditionCheck": {
        "TableName": db.table_name("STUDENTS"),
        "Key": {"pk": _ser(student_id), "sk": _ser("PROFILE")},
        "ConditionExpression": "#st = :active AND tuitionStatus = :paid AND outstandingBalance <= :zero",
        "ExpressionAttributeNames": {"#st": "status"},
        "ExpressionAttributeValues": {":active": _ser("ACTIVE"), ":paid": _ser("PAID"), ":zero": _ser(0)},
    }}); kinds.append("PROFILE")

    if event.get("executionId"):
        tx.append({"ConditionCheck": {
            "TableName": db.table_name("STUDENTS"),
            "Key": {"pk": _ser(student_id), "sk": _ser(f"LOCK#{semester}")},
            "ConditionExpression": "lockedBy = :me",
            "ExpressionAttributeValues": {":me": _ser(event["executionId"])},
        }}); kinds.append("LOCK")

    for prereq in item.get("prerequisites") or []:
        tx.append({"ConditionCheck": {
            "TableName": db.table_name("ACADEMIC_HISTORY"),
            "Key": {"pk": _ser(student_id), "sk": _ser(prereq)},
            "ConditionExpression": "completionStatus = :passed",
            "ExpressionAttributeValues": {":passed": _ser("PASSED")},
        }}); kinds.append("PREREQUISITE")
    return tx, kinds


def enroll(event):
    item = event["item"]
    registration_id, student_id, semester = event["registrationId"], event["studentId"], event["semester"]
    max_credits = int(event["maxCredits"])
    credits = int(item.get("credits", 0))

    if item.get("alreadyEnrolled"):
        return _result(item, "APPROVED", None, "Enrolled in an earlier attempt of this registration")
    if credits > max_credits:
        return _result(item, "REJECTED", "CREDIT_LIMIT_EXCEEDED", "Course credits exceed the credit limit")

    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    tx, kinds = build_transaction(event, now)
    token = str(uuid.uuid5(TOKEN_NAMESPACE, f"{registration_id}|{item['courseId']}|{item['sectionId']}"))
    try:
        db.client().transact_write_items(ClientRequestToken=token, TransactItems=tx)
        return _result(item, "APPROVED")
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if code == "IdempotentParameterMismatchException":
            raise TransientError("Idempotency token reused with different parameters") from exc
        if code != "TransactionCanceledException":
            raise
        reasons = [r.get("Code", "None") for r in exc.response.get("CancellationReasons", [])]

    log("enrollment_transaction_cancelled", registrationId=registration_id, courseId=item["courseId"],
        reasons=dict(zip(kinds, reasons)))
    if "TransactionConflict" in reasons:
        raise TransientError("Concurrent transaction on the same item; retrying")
    failed = [kind for kind, code in zip(kinds, reasons) if code == "ConditionalCheckFailed"]
    if not failed:
        raise TransientError(f"Transaction cancelled: {reasons}")
    if "LOCK" in failed:
        # Our lock expired and was taken: do not write without it.
        raise PermanentError("Student lock is no longer held by this execution")
    if "ENROLLMENT" in failed:
        existing = db.table("ENROLLMENTS").get_item(
            Key={"pk": student_id, "sk": db.enrollment_sk(semester, item["courseId"])}).get("Item", {})
        if existing.get("registrationId") == registration_id:
            return _result(item, "APPROVED", None, "Already enrolled by this registration (idempotent retry)")
        return _result(item, "REJECTED", "ALREADY_ENROLLED",
                       f"Already enrolled in {item['courseId']}-{existing.get('sectionId')}")
    # Report the most fundamental failed rule first.
    for kind in ("PROFILE", "PREREQUISITE", "SECTION", "CREDITS"):
        if kind in failed:
            reason, detail = FAILURE_REASONS[kind]
            return _result(item, "REJECTED", reason, detail)
    raise TransientError(f"Unexpected cancellation: {failed}")


@lambda_handler
def handler(event, context):
    result = enroll(event)
    log("enrollment_processed", registrationId=event["registrationId"], **result)
    return result
