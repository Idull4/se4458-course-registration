"""Per-student, per-semester lock.

Only one registration workflow at a time may work on a given student's
enrolments for a semester. This serialises a student's concurrent requests,
so every decision taken on "the student's current enrolments" (timetable
conflicts, already-enrolled, credits) stays true until the enrolments are
written. Different students are not affected and run fully in parallel.

Lock item (Students table): pk = studentId, sk = LOCK#<semester>,
lockedBy = execution ARN, expiresAt = epoch seconds, ttl = epoch seconds
(DynamoDB TTL removes forgotten locks).
"""
import time

from botocore.exceptions import ClientError

from reglib import db, executions
from reglib.errors import log

LOCK_SECONDS = 300


class StudentBusyError(Exception):
    """Another execution holds the student's lock. The workflow retries with backoff."""


def lock_key(student_id, semester):
    return {"pk": student_id, "sk": f"LOCK#{semester}"}


def acquire(student_id, semester, execution_id, now=None):
    now = int(now or time.time())
    table = db.table("STUDENTS")
    item = {**lock_key(student_id, semester), "lockedBy": execution_id, "acquiredAt": now,
            "expiresAt": now + LOCK_SECONDS, "ttl": now + LOCK_SECONDS + 3600}
    try:
        table.put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(pk) OR lockedBy = :me OR expiresAt < :now",
            ExpressionAttributeValues={":me": execution_id, ":now": now},
        )
        return {"locked": True, "lockedBy": execution_id, "expiresAt": item["expiresAt"]}
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise

    current = table.get_item(Key=lock_key(student_id, semester), ConsistentRead=True).get("Item", {})
    holder = current.get("lockedBy")
    if holder and executions.is_dead(holder):
        try:
            table.put_item(Item={**item, "stolenFrom": holder},
                           ConditionExpression="lockedBy = :holder",
                           ExpressionAttributeValues={":holder": holder})
            log("student_lock_taken_from_dead_execution", studentId=student_id, previous=holder)
            return {"locked": True, "lockedBy": execution_id, "expiresAt": item["expiresAt"]}
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
    log("student_busy", studentId=student_id, semester=semester, heldBy=holder)
    raise StudentBusyError(f"Student {student_id} is being processed by another registration ({holder})")


def release(student_id, semester, execution_id):
    """Delete the lock if (and only if) this execution still holds it."""
    if not student_id or not semester:
        return False
    try:
        db.table("STUDENTS").delete_item(
            Key=lock_key(student_id, semester),
            ConditionExpression="lockedBy = :me",
            ExpressionAttributeValues={":me": execution_id},
        )
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        return False
