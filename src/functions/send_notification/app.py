"""SendStudentNotification  (simulated)

Responsibility: build the message telling the student the outcome and
"deliver" it. Delivery is simulated: the message is stored as a NOTIFICATION
item in the Registrations table and written to CloudWatch Logs.

Idempotency: the NOTIFICATION item is written with a condition, so a retry
never creates a second notification.

Failure handling: if this function fails, the workflow's Catch marks the
registration's notificationStatus as FAILED. Enrolments are NOT rolled back
and NOT repeated - the registration itself has already been finalised.

Input : {"result": <output of FinalizeRegistration>}
Output: {"notificationStatus", "message"}
"""
from datetime import datetime, timezone

from botocore.exceptions import ClientError

from reglib import db
from reglib.errors import PermanentError, lambda_handler, log


def build_message(result):
    name = result.get("studentName") or result.get("studentId") or "Student"
    lines = [f"Dear {name},",
             f"Your registration request {result['registrationId']} for {result.get('semester')} "
             f"has been processed. Result: {result['status']}."]
    for r in result.get("requestReasons", []):
        lines.append(f"Reason: {r['reason']} ({r.get('detail')})")
    for item in result.get("items", []):
        line = f"- {item['courseId']}-{item['sectionId']}: {item['status']}"
        if item.get("reason"):
            line += f" ({item['reason']}: {item.get('detail')})"
        lines.append(line)
    if result.get("approvedCredits"):
        lines.append(f"Credits registered by this request: {result['approvedCredits']}")
    return "\n".join(lines)


@lambda_handler
def handler(event, context):
    result = event["result"]
    reg_id = result["registrationId"]

    if result.get("simulateFailure") == "NOTIFICATION":
        log("simulated_notification_failure", registrationId=reg_id)
        raise PermanentError("Simulated failure of the notification provider")

    table = db.table("REGISTRATIONS")
    if not result.get("studentId"):
        table.update_item(Key={"pk": reg_id, "sk": "META"}, UpdateExpression="SET notificationStatus = :s",
                          ExpressionAttributeValues={":s": "SKIPPED_NO_RECIPIENT"})
        return {"notificationStatus": "SKIPPED_NO_RECIPIENT", "message": None}

    message = build_message(result)
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    try:
        table.put_item(
            Item={"pk": reg_id, "sk": "NOTIFICATION", "registrationId": reg_id, "recipient": result["studentId"],
                  "channel": "SIMULATED_EMAIL", "message": message, "sentAt": now},
            ConditionExpression="attribute_not_exists(pk)",
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        log("notification_already_sent", registrationId=reg_id)

    table.update_item(Key={"pk": reg_id, "sk": "META"},
                      UpdateExpression="SET notificationStatus = :s, notifiedAt = :t",
                      ExpressionAttributeValues={":s": "SENT", ":t": now})
    log("notification_sent", registrationId=reg_id, recipient=result["studentId"], message=message)
    return {"notificationStatus": "SENT", "message": message}
