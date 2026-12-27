"""CheckStudentEligibility

Responsibility: decide whether the student may register at all, using the
student PROFILE item in the Students table.

Eligible  <=> the student exists AND status == "ACTIVE".
(Tuition is checked by a separate function that runs in parallel.)

Input : {"registrationId", "studentId", "semester", "simulateFailure", "retryCount"}
Output: {"eligible", "reason", "studentName", "status", "maxCredits"}
"""
from reglib import db
from reglib.errors import TransientError, lambda_handler, log


@lambda_handler
def handler(event, context):
    # Test hook for scenario T9: fail the first two attempts with a temporary
    # error so the workflow's Retry policy can be observed. retryCount comes
    # from the Step Functions context object ($$.State.RetryCount).
    if event.get("simulateFailure") == "TRANSIENT" and int(event.get("retryCount", 0)) < 2:
        log("simulated_transient_failure", registrationId=event.get("registrationId"),
            retryCount=event.get("retryCount"))
        raise TransientError("Simulated temporary failure of the student records service")

    student_id = event["studentId"]
    profile = db.table("STUDENTS").get_item(Key={"pk": student_id, "sk": "PROFILE"}).get("Item")

    if not profile:
        result = {"eligible": False, "reason": "STUDENT_NOT_FOUND", "studentName": None,
                  "status": None, "maxCredits": 0}
    elif profile.get("status") != "ACTIVE":
        result = {"eligible": False, "reason": "STUDENT_NOT_ACTIVE", "studentName": profile.get("name"),
                  "status": profile.get("status"), "maxCredits": int(profile.get("maxCredits", 0))}
    else:
        result = {"eligible": True, "reason": None, "studentName": profile.get("name"),
                  "status": profile.get("status"), "maxCredits": int(profile.get("maxCredits", 0))}

    log("eligibility_checked", registrationId=event.get("registrationId"), studentId=student_id, **result)
    return result
