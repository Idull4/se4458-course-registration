"""FinalizeRegistration

Responsibility: compute the final outcome of a registration request and
persist it (request-level record + one item per requested course).

mode = "COMPLETE": called at the end of every normal path (invalid request,
    ineligible student, or after course enrolment). Final status:
      APPROVED            - every requested course enrolled
      PARTIALLY_APPROVED  - some enrolled, some rejected
      REJECTED            - nothing enrolled
mode = "FAILED": called from the workflow's Catch block. Marks the request as
    FAILED (processedAt + error), writes one item per requested course
    (APPROVED if it was already enrolled before the failure, otherwise
    FAILED / PROCESSING_FAILED), so it is visible in reports and can be
    reprocessed by uploading the same file again. A failure before the
    request could be read is recorded as FAILED-<file name>.

Input : {"mode", "state": <whole workflow state>}
Output: the final result summary (used by SendNotification)
"""
import json
import re
from datetime import datetime, timezone

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from reglib import db, locks
from reglib.errors import lambda_handler, log


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def compute_outcome(state):
    """Pure function: derive status + per-course items from the workflow state."""
    validation = state.get("validation", {})
    request = validation.get("request", {})
    courses = request.get("courses", [])
    request_reasons = []

    if not validation.get("valid", False):
        request_reasons.append({"reason": validation.get("reason") or "INVALID_REQUEST",
                                "detail": "; ".join(validation.get("details", []))})
    else:
        checks = state.get("studentChecks") or {}
        eligibility, tuition = checks.get("eligibility") or {}, checks.get("tuition") or {}
        if not eligibility.get("eligible", False):
            request_reasons.append({"reason": eligibility.get("reason"),
                                    "detail": f"Student status: {eligibility.get('status')}"})
        if not tuition.get("cleared", False) and tuition.get("reason") not in [r["reason"] for r in request_reasons]:
            request_reasons.append({"reason": tuition.get("reason"),
                                    "detail": f"Outstanding balance: {tuition.get('outstandingBalance')}"})

    items = []
    if request_reasons:
        for i, c in enumerate(courses):
            items.append({"index": i, "courseId": c.get("courseId"), "sectionId": c.get("sectionId"),
                          "status": "REJECTED", "reason": request_reasons[0]["reason"],
                          "detail": "Registration request rejected"})
    else:
        decisions = {d["index"]: d for d in (state.get("resolution") or {}).get("decisions", [])}
        enrolled = {e["index"]: e for e in (state.get("enrollmentResults") or [])}
        for i, c in enumerate(courses):
            d = decisions.get(i, {})
            if i in enrolled:
                e = enrolled[i]
                items.append({"index": i, "courseId": e["courseId"], "sectionId": e["sectionId"],
                              "credits": e.get("credits", 0), "status": e["status"],
                              "reason": e.get("reason"), "detail": e.get("detail")})
            else:
                items.append({"index": i, "courseId": c.get("courseId"), "sectionId": c.get("sectionId"),
                              "credits": d.get("credits", 0), "status": "REJECTED",
                              "reason": d.get("reason") or "NOT_PROCESSED", "detail": d.get("detail")})

    approved = [x for x in items if x["status"] == "APPROVED"]
    if approved and len(approved) == len(items):
        status = "APPROVED"
    elif approved:
        status = "PARTIALLY_APPROVED"
    else:
        status = "REJECTED"

    return {
        "registrationId": validation.get("registrationId"),
        "studentId": request.get("studentId"),
        "studentName": ((state.get("studentChecks") or {}).get("eligibility") or {}).get("studentName"),
        "semester": request.get("semester"),
        "status": status,
        "requestReasons": request_reasons,
        "items": items,
        "approvedCount": len(approved),
        "rejectedCount": len(items) - len(approved),
        "approvedCredits": sum(int(x.get("credits") or 0) for x in approved),
        "simulateFailure": validation.get("simulateFailure"),
    }


def owns_registration(reg_id, execution_id):
    """True if this execution currently owns the registration record. Another
    execution can only own it after taking over a claim from a dead execution,
    so a live execution that sees it is not the owner must not write anything."""
    meta = db.table("REGISTRATIONS").get_item(Key={"pk": reg_id, "sk": "META"}, ConsistentRead=True).get("Item")
    return bool(meta) and meta.get("executionId") == execution_id


def persist_complete(outcome, execution_id):
    table = db.table("REGISTRATIONS")
    reg_id = outcome["registrationId"]
    processed_at = _now()
    if not owns_registration(reg_id, execution_id):
        log("finalize_skipped_not_owner", registrationId=reg_id, executionId=execution_id)
        outcome["persisted"] = False
        return
    with table.batch_writer(overwrite_by_pkeys=["pk", "sk"]) as batch:
        for item in outcome["items"]:
            batch.put_item(Item={
                "pk": reg_id,
                "sk": f"ITEM#{item['index']:02d}#{item['courseId']}#{item['sectionId']}",
                "registrationId": reg_id,
                "courseId": item["courseId"],
                "sectionId": item["sectionId"],
                "registrationStatus": item["status"],
                "rejectionReason": item.get("reason"),
                "detail": item.get("detail"),
                "credits": int(item.get("credits") or 0),
            })
    try:
        table.update_item(
            Key={"pk": reg_id, "sk": "META"},
            UpdateExpression=("SET #s = :s, processedAt = :t, approvedCount = :a, rejectedCount = :r, "
                              "approvedCredits = :c, requestReasons = :rr, notificationStatus = :pending"),
            ConditionExpression="#s = :processing AND executionId = :me",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":s": outcome["status"], ":t": processed_at,
                                       ":a": outcome["approvedCount"], ":r": outcome["rejectedCount"],
                                       ":c": outcome["approvedCredits"], ":rr": outcome["requestReasons"],
                                       ":pending": "PENDING", ":processing": "PROCESSING", ":me": execution_id},
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        # Retried after a successful write: keep the stored final status.
        log("finalize_already_done", registrationId=reg_id)
    outcome["processedAt"] = processed_at
    outcome["persisted"] = True


def _enrolled_by(registration_id, student_id, semester):
    """Courses this registration already enrolled before the failure."""
    if not student_id or not semester:
        return {}
    items = db.query_all(db.table("ENROLLMENTS"),
                         KeyConditionExpression=Key("pk").eq(student_id) & Key("sk").begins_with(f"{semester}#"))
    return {(e["courseId"], e["sectionId"]): e for e in items if e.get("registrationId") == registration_id}


def persist_failed(state, execution_id):
    """Persist a technical failure: request status FAILED with timestamps and the
    error, plus one item per requested course. Also covers failures before the
    registrationId could be claimed (e.g. the S3 object cannot be read)."""
    validation = state.get("validation") or {}
    error = state.get("error") or {}
    cause = error.get("Cause", "")
    try:
        cause = json.loads(cause).get("errorMessage", cause)
    except (ValueError, AttributeError):
        pass
    now = _now()
    table = db.table("REGISTRATIONS")
    reg_id = validation.get("registrationId")

    if not reg_id:
        # Failed before ValidateRequest returned: record it under the S3 key.
        key = ((state.get("detail") or {}).get("object") or {}).get("key", "unknown")
        reg_id = "FAILED-" + re.sub(r"[^A-Za-z0-9-]", "-", key.rsplit("/", 1)[-1].rsplit(".", 1)[0])[:40]
        table.put_item(Item={
            "pk": reg_id, "sk": "META", "registrationId": reg_id, "studentId": "UNKNOWN", "semester": "UNKNOWN",
            "status": "FAILED", "receivedAt": now, "processedAt": now, "failedAt": now, "s3Key": key,
            "errorType": error.get("Error", "Unknown"), "errorMessage": str(cause)[:1000],
            "requestedCourses": [], "notificationStatus": "SKIPPED_NO_RECIPIENT",
        })
        log("registration_failed_before_claim", registrationId=reg_id, s3Key=key, errorType=error.get("Error"))
        return {"persisted": True, "registrationId": reg_id, "status": "FAILED", "errorType": error.get("Error")}

    if not owns_registration(reg_id, execution_id):
        log("failure_not_persisted_not_owner", registrationId=reg_id, executionId=execution_id)
        return {"persisted": False, "registrationId": reg_id, "errorType": error.get("Error")}
    request = validation.get("request") or {}
    courses = request.get("courses") or []
    enrolled = _enrolled_by(reg_id, request.get("studentId"), request.get("semester"))
    with table.batch_writer(overwrite_by_pkeys=["pk", "sk"]) as batch:
        for index, course in enumerate(courses):
            done = enrolled.get((course.get("courseId"), course.get("sectionId")))
            batch.put_item(Item={
                "pk": reg_id,
                "sk": f"ITEM#{index:02d}#{course.get('courseId')}#{course.get('sectionId')}",
                "registrationId": reg_id,
                "courseId": course.get("courseId"),
                "sectionId": course.get("sectionId"),
                "registrationStatus": "APPROVED" if done else "FAILED",
                "rejectionReason": None if done else "PROCESSING_FAILED",
                "detail": ("Enrolled before the failure" if done else
                           f"Not processed because of {error.get('Error', 'an error')}; re-upload the file to retry"),
                "credits": int(done.get("credits", 0)) if done else 0,
            })
    table.update_item(
        Key={"pk": reg_id, "sk": "META"},
        UpdateExpression=("SET #s = :s, processedAt = :t, failedAt = :t, errorType = :e, errorMessage = :m, "
                          "approvedCount = :a, rejectedCount = :zero, notificationStatus = :n"),
        ConditionExpression="executionId = :me",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":s": "FAILED", ":t": now, ":e": error.get("Error", "Unknown"),
                                   ":m": str(cause)[:1000], ":a": len(enrolled), ":zero": 0,
                                   ":n": "NOT_SENT", ":me": execution_id},
    )
    log("registration_failed", registrationId=reg_id, errorType=error.get("Error"), cause=str(cause)[:300],
        alreadyEnrolled=len(enrolled))
    return {"persisted": True, "registrationId": reg_id, "status": "FAILED", "errorType": error.get("Error")}


def _release_lock(state, execution_id):
    request = (state.get("validation") or {}).get("request") or {}
    if locks.release(request.get("studentId"), request.get("semester"), execution_id):
        log("student_lock_released", studentId=request.get("studentId"), semester=request.get("semester"))


@lambda_handler
def handler(event, context):
    state = event.get("state", {})
    execution_id = event.get("executionId") or (state.get("validation") or {}).get("executionId")
    if event.get("mode") == "FAILED":
        result = persist_failed(state, execution_id)
        _release_lock(state, execution_id)
        return result
    outcome = compute_outcome(state)
    persist_complete(outcome, execution_id)
    # The enrolments are written: the next request of this student may proceed.
    _release_lock(state, execution_id)
    log("registration_finalized", registrationId=outcome["registrationId"], status=outcome["status"],
        approved=outcome["approvedCount"], rejected=outcome["rejectedCount"])
    return outcome
