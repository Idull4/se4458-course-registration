"""CheckCourseEligibility  (runs once per requested course inside a Map state)

Responsibility: evaluate ONE requested course section on its own merits.
Checks, in order (first failure wins):
  1. COURSE_NOT_FOUND           - course does not exist
  2. ALREADY_COMPLETED          - student already PASSED this course
  3. SECTION_NOT_FOUND          - section does not exist in this semester
  4. PREREQUISITE_NOT_MET       - a prerequisite is not PASSED in academic history
  5. SECTION_FULL               - enrolledCount >= capacity (snapshot; the final,
                                  atomic capacity check happens in EnrollCourse)

Checks that need to look at ALL requested courses together (timetable
conflicts, credit limit, duplicates) are done afterwards by
ResolveConflictsAndCredits.

Input : {"course": {"courseId","sectionId"}, "index", "studentId", "semester",
         "passedCourses", "registrationId"}
Output: {"index","courseId","sectionId","status": "ELIGIBLE"|"REJECTED","reason",
         "detail","courseName","credits","schedule","capacity","enrolledCount","prerequisites"}
"""
from boto3.dynamodb.conditions import Key

from reglib import db
from reglib.errors import lambda_handler, log


def evaluate(course_items, course_id, section_id, semester, passed):
    """Pure evaluation over the items returned by a Query on pk=courseId."""
    meta = next((i for i in course_items if i["sk"] == "COURSE"), None)
    prereqs = sorted(i["prerequisiteCourseId"] for i in course_items if i["sk"].startswith("PREREQ#"))
    section = next((i for i in course_items if i["sk"] == db.section_sk(semester, section_id)), None)

    out = {"courseId": course_id, "sectionId": section_id, "status": "ELIGIBLE", "reason": None,
           "detail": None, "courseName": None, "credits": 0, "schedule": [],
           "capacity": None, "enrolledCount": None,
           # re-checked atomically by EnrollCourse at commit time
           "prerequisites": prereqs}
    if meta is None:
        return {**out, "status": "REJECTED", "reason": "COURSE_NOT_FOUND",
                "detail": f"Course {course_id} does not exist"}

    out.update(courseName=meta.get("name"), credits=int(meta.get("credits", 0)))

    if course_id in passed:
        return {**out, "status": "REJECTED", "reason": "ALREADY_COMPLETED",
                "detail": f"{course_id} has already been passed"}
    if section is None:
        return {**out, "status": "REJECTED", "reason": "SECTION_NOT_FOUND",
                "detail": f"Section {section_id} of {course_id} is not offered in {semester}"}

    out.update(schedule=db.plain(section.get("schedule", [])),
               capacity=int(section.get("capacity", 0)),
               enrolledCount=int(section.get("enrolledCount", 0)))

    missing = [p for p in prereqs if p not in passed]
    if missing:
        return {**out, "status": "REJECTED", "reason": "PREREQUISITE_NOT_MET",
                "detail": f"Missing prerequisite(s): {', '.join(missing)}"}
    if out["enrolledCount"] >= out["capacity"]:
        return {**out, "status": "REJECTED", "reason": "SECTION_FULL",
                "detail": f"Section is full ({out['enrolledCount']}/{out['capacity']})"}
    return out


@lambda_handler
def handler(event, context):
    course = event["course"]
    course_id, section_id = course["courseId"], course["sectionId"]
    items = db.query_all(db.table("COURSES"), KeyConditionExpression=Key("pk").eq(course_id))
    result = evaluate(items, course_id, section_id, event["semester"], set(event.get("passedCourses", [])))
    result["index"] = int(event["index"])
    log("course_checked", registrationId=event.get("registrationId"), **result)
    return result
