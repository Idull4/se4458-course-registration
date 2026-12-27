"""CheckTuitionPayment

Responsibility: decide whether the student has outstanding tuition, using
the student PROFILE item (tuitionStatus / outstandingBalance).

Cleared <=> tuitionStatus == "PAID" AND outstandingBalance == 0.

Input : {"registrationId", "studentId", "semester", "simulateFailure"}
Output: {"cleared", "reason", "outstandingBalance"}
"""
from reglib import db
from reglib.errors import PermanentError, lambda_handler, log


@lambda_handler
def handler(event, context):
    # Test hook for scenario T10: a non-retryable failure (e.g. the bursar
    # system returns corrupt data). The workflow catches it and ends in Fail.
    if event.get("simulateFailure") == "PERMANENT":
        log("simulated_permanent_failure", registrationId=event.get("registrationId"))
        raise PermanentError("Simulated permanent failure of the tuition payment service")

    student_id = event["studentId"]
    profile = db.table("STUDENTS").get_item(Key={"pk": student_id, "sk": "PROFILE"}).get("Item")

    if not profile:
        result = {"cleared": False, "reason": "STUDENT_NOT_FOUND", "outstandingBalance": None}
    else:
        balance = float(profile.get("outstandingBalance", 0))
        if profile.get("tuitionStatus") != "PAID" or balance > 0:
            result = {"cleared": False, "reason": "OUTSTANDING_TUITION", "outstandingBalance": balance}
        else:
            result = {"cleared": True, "reason": None, "outstandingBalance": 0}

    log("tuition_checked", registrationId=event.get("registrationId"), studentId=student_id, **result)
    return result
