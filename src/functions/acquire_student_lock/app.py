"""AcquireStudentLock

Responsibility: make sure only ONE registration workflow at a time works on a
student's enrolments for a semester (see reglib/locks.py).

If another execution holds the lock, this raises StudentBusyError and the
workflow retries with exponential backoff, i.e. the second request waits
until the first one has written its enrolments, and then sees them. A lock
held by an execution that was aborted / timed out is taken over; a forgotten
lock also expires after 5 minutes.

The lock is released by FinalizeRegistration (both normal and failure paths).

Input : {"registrationId", "studentId", "semester", "executionId"}
Output: {"locked", "lockedBy", "expiresAt"}
"""
from reglib import locks
from reglib.errors import lambda_handler, log

StudentBusyError = locks.StudentBusyError  # re-exported so the error name is visible here


@lambda_handler
def handler(event, context):
    result = locks.acquire(event["studentId"], event["semester"], event["executionId"])
    log("student_lock_acquired", registrationId=event.get("registrationId"), studentId=event["studentId"],
        semester=event["semester"])
    return result
