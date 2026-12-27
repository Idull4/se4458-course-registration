"""Data-consistency tests for EnrollCourse, calling the handler directly so the
DynamoDB transaction conditions are exercised without the earlier checks."""
from reglib import db


def _item(course, section, credits, index=0):
    return {"index": index, "courseId": course, "sectionId": section, "credits": credits,
            "courseName": course, "schedule": [], "alreadyEnrolled": False}


def _enroll(aws, reg, student, course, section, credits, max_credits=18):
    return aws["handlers"]["EnrollCourseFunction"](
        {"item": _item(course, section, credits), "registrationId": reg, "studentId": student,
         "semester": "2026-FALL", "maxCredits": max_credits}, None)


def _section_count(aws, course, section):
    return int(aws["dynamodb"].Table(aws["tables"]["COURSES"]).get_item(
        Key={"pk": course, "sk": db.section_sk("2026-FALL", section)})["Item"]["enrolledCount"])


def test_last_seat_goes_to_exactly_one_student(aws):
    # SE4470-01 has capacity 1. Both requests passed the snapshot check earlier.
    first = _enroll(aws, "REG-A", "STU-112", "SE4470", "01", 3)
    second = _enroll(aws, "REG-B", "STU-113", "SE4470", "01", 3)
    assert first["status"] == "APPROVED"
    assert (second["status"], second["reason"]) == ("REJECTED", "SECTION_FULL")
    assert _section_count(aws, "SE4470", "01") == 1


def test_duplicate_enrolment_does_not_consume_capacity(aws):
    assert _enroll(aws, "REG-A", "STU-101", "SE4458", "01", 4)["status"] == "APPROVED"
    again = _enroll(aws, "REG-B", "STU-101", "SE4458", "02", 4)  # other section, same course
    assert (again["status"], again["reason"]) == ("REJECTED", "ALREADY_ENROLLED")
    assert _section_count(aws, "SE4458", "01") == 1 and _section_count(aws, "SE4458", "02") == 0


def test_retry_of_same_registration_is_idempotent(aws):
    assert _enroll(aws, "REG-A", "STU-101", "SE4458", "01", 4)["status"] == "APPROVED"
    retry = _enroll(aws, "REG-A", "STU-101", "SE4458", "01", 4)
    assert retry["status"] == "APPROVED"
    assert _section_count(aws, "SE4458", "01") == 1


def test_two_requests_cannot_exceed_credit_limit_together(aws):
    # STU-108 has a 10-credit limit; two separate requests race for 4+4+3 credits.
    assert _enroll(aws, "REG-1", "STU-108", "SE4458", "01", 4, 10)["status"] == "APPROVED"
    assert _enroll(aws, "REG-2", "STU-108", "SE2001", "01", 4, 10)["status"] == "APPROVED"
    third = _enroll(aws, "REG-2", "STU-108", "SE3355", "02", 3, 10)
    assert (third["status"], third["reason"]) == ("REJECTED", "CREDIT_LIMIT_EXCEEDED")
    assert _section_count(aws, "SE3355", "02") == 0
