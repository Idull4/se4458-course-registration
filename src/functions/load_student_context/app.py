"""LoadStudentContext

Responsibility: load the data later steps need about the student, in one place:
  * courses the student has PASSED (from AcademicHistory) - for prerequisite
    and "already completed" checks,
  * the student's current enrolments in the requested semester (from
    Enrollments) - for timetable-conflict and already-enrolled checks,
  * the stored credit counter for the semester (Students TERM item).

Input : {"registrationId", "studentId", "semester"}
Output: {"passedCourses", "enrollments", "registeredCredits"}
"""
from boto3.dynamodb.conditions import Key

from reglib import db
from reglib.errors import lambda_handler, log


@lambda_handler
def handler(event, context):
    student_id = event["studentId"]
    semester = event["semester"]

    history = db.query_all(db.table("ACADEMIC_HISTORY"), KeyConditionExpression=Key("pk").eq(student_id))
    passed = sorted({h["courseId"] for h in history if h.get("completionStatus") == "PASSED"})

    enrollment_items = db.query_all(
        db.table("ENROLLMENTS"),
        KeyConditionExpression=Key("pk").eq(student_id) & Key("sk").begins_with(f"{semester}#"),
    )
    enrollments = [
        {
            "courseId": e["courseId"],
            "sectionId": e["sectionId"],
            "credits": int(e.get("credits", 0)),
            "schedule": db.plain(e.get("schedule", [])),
            "registrationId": e.get("registrationId"),
        }
        for e in enrollment_items
    ]

    term = db.table("STUDENTS").get_item(Key={"pk": student_id, "sk": db.term_sk(semester)}).get("Item") or {}
    result = {
        "passedCourses": passed,
        "enrollments": enrollments,
        "registeredCredits": int(term.get("registeredCredits", 0)),
    }
    log("student_context_loaded", registrationId=event.get("registrationId"), studentId=student_id,
        passed=len(passed), enrollments=len(enrollments), registeredCredits=result["registeredCredits"])
    return result
