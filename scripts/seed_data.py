#!/usr/bin/env python3
"""Load (or reset and reload) the fictional test data into the DynamoDB tables.

Usage:
    python scripts/seed_data.py --stack-name course-reg            # load seed data
    python scripts/seed_data.py --stack-name course-reg --reset    # wipe ALL tables first

Table names are read from the CloudFormation stack outputs, so nothing is
hard-coded. Uses your normal AWS credentials (aws configure / AWS_PROFILE).
"""
import argparse
import json
import pathlib
import re
from decimal import Decimal

import boto3

ROOT = pathlib.Path(__file__).resolve().parent.parent
SEED_FILE = ROOT / "data" / "seed_data.json"
LOGICAL_TABLES = {
    "STUDENTS": "StudentsTableName",
    "COURSES": "CoursesTableName",
    "ACADEMIC_HISTORY": "AcademicHistoryTableName",
    "ENROLLMENTS": "EnrollmentsTableName",
    "REGISTRATIONS": "RegistrationsTableName",
}


def stack_outputs(stack_name, region=None):
    cfn = boto3.client("cloudformation", region_name=region)
    outputs = cfn.describe_stacks(StackName=stack_name)["Stacks"][0]["Outputs"]
    return {o["OutputKey"]: o["OutputValue"] for o in outputs}


SEMESTER_RE = re.compile(r"^\d{4}-(FALL|SPRING|SUMMER)$")
TIME_RE = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")
DAYS = {"MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"}


def validate_seed(seed):
    """Reject inconsistent test data before anything is written to DynamoDB."""
    errors = []
    if not SEMESTER_RE.match(str(seed.get("semester"))):
        errors.append(f"semester {seed.get('semester')!r} is malformed")
    students = {s["studentId"]: s for s in seed["students"]}
    courses = {c["courseId"]: c for c in seed["courses"]}
    sections = {(s["courseId"], s["sectionId"]): s for s in seed["sections"]}
    if len(students) != len(seed["students"]):
        errors.append("duplicate studentId")
    if len(courses) != len(seed["courses"]):
        errors.append("duplicate courseId")
    if len(sections) != len(seed["sections"]):
        errors.append("duplicate section")
    for s in seed["students"]:
        if s["status"] not in ("ACTIVE", "SUSPENDED", "GRADUATED", "WITHDRAWN"):
            errors.append(f"{s['studentId']}: unknown status {s['status']}")
        if s["tuitionStatus"] not in ("PAID", "OUTSTANDING"):
            errors.append(f"{s['studentId']}: unknown tuitionStatus {s['tuitionStatus']}")
        if not isinstance(s["maxCredits"], int) or s["maxCredits"] <= 0:
            errors.append(f"{s['studentId']}: maxCredits must be a positive integer")
        if s["outstandingBalance"] < 0 or (s["tuitionStatus"] == "PAID") != (s["outstandingBalance"] == 0):
            errors.append(f"{s['studentId']}: tuitionStatus and outstandingBalance disagree")
    for c in seed["courses"]:
        if not isinstance(c["credits"], int) or c["credits"] <= 0:
            errors.append(f"{c['courseId']}: credits must be a positive integer")
        for p in c["prerequisites"]:
            if p not in courses or p == c["courseId"]:
                errors.append(f"{c['courseId']}: unknown or self prerequisite {p}")
    for (cid, sid), s in sections.items():
        if cid not in courses:
            errors.append(f"section {cid}-{sid}: unknown course")
        if not isinstance(s["capacity"], int) or s["capacity"] < 0:
            errors.append(f"section {cid}-{sid}: capacity must be a non-negative integer")
        for m in s["schedule"]:
            if m["day"] not in DAYS or not TIME_RE.match(m["start"]) or not TIME_RE.match(m["end"]) \
                    or m["start"] >= m["end"]:
                errors.append(f"section {cid}-{sid}: invalid meeting {m}")
    for h in seed["academicHistory"]:
        if h["studentId"] not in students or h["courseId"] not in courses:
            errors.append(f"history {h}: unknown student or course")
        if h["completionStatus"] not in ("PASSED", "FAILED", "IN_PROGRESS"):
            errors.append(f"history {h}: unknown completionStatus")
    counts, seen = {}, set()
    for e in seed["existingEnrollments"]:
        key = (e["courseId"], e["sectionId"])
        if e["studentId"] not in students or key not in sections:
            errors.append(f"enrolment {e}: unknown student or section")
            continue
        if (e["studentId"], e["courseId"]) in seen:
            errors.append(f"enrolment {e}: student already enrolled in this course")
        seen.add((e["studentId"], e["courseId"]))
        counts[key] = counts.get(key, 0) + 1
        if counts[key] > sections[key]["capacity"]:
            errors.append(f"enrolment {e}: section over capacity")
    if errors:
        raise ValueError("Invalid seed data:\n  " + "\n  ".join(errors))


def build_items(seed):
    """Return {logical_table: [items]} built from the human-readable seed file."""
    validate_seed(seed)
    semester = seed["semester"]
    courses = {c["courseId"]: c for c in seed["courses"]}
    sections = {(s["courseId"], s["sectionId"]): s for s in seed["sections"]}
    enrolled_count, term_credits = {}, {}
    enrollments = []

    for e in seed["existingEnrollments"]:
        course, section = courses[e["courseId"]], sections[(e["courseId"], e["sectionId"])]
        key = (e["courseId"], e["sectionId"])
        enrolled_count[key] = enrolled_count.get(key, 0) + 1
        term_credits[e["studentId"]] = term_credits.get(e["studentId"], 0) + course["credits"]
        enrollments.append({
            "pk": e["studentId"], "sk": f"{semester}#{e['courseId']}", "studentId": e["studentId"],
            "semester": semester, "courseId": e["courseId"], "sectionId": e["sectionId"],
            "courseName": course["name"], "credits": course["credits"], "schedule": section["schedule"],
            "registrationId": e["registrationId"], "enrolledAt": "2026-09-01T09:00:00+00:00",
        })

    students = []
    for s in seed["students"]:
        students.append({"pk": s["studentId"], "sk": "PROFILE", "studentId": s["studentId"], "name": s["name"],
                         "status": s["status"], "tuitionStatus": s["tuitionStatus"],
                         "outstandingBalance": Decimal(str(s["outstandingBalance"])), "maxCredits": s["maxCredits"]})
        if s["studentId"] in term_credits:
            students.append({"pk": s["studentId"], "sk": f"TERM#{semester}", "semester": semester,
                             "registeredCredits": term_credits[s["studentId"]]})

    course_items = []
    for c in seed["courses"]:
        course_items.append({"pk": c["courseId"], "sk": "COURSE", "courseId": c["courseId"], "name": c["name"],
                             "credits": c["credits"]})
        for p in c["prerequisites"]:
            course_items.append({"pk": c["courseId"], "sk": f"PREREQ#{p}", "courseId": c["courseId"],
                                 "prerequisiteCourseId": p})
    for s in seed["sections"]:
        course_items.append({
            "pk": s["courseId"], "sk": f"SECTION#{semester}#{s['sectionId']}", "courseId": s["courseId"],
            "courseName": courses[s["courseId"]]["name"], "sectionId": s["sectionId"], "semester": semester,
            "sectionSemester": semester, "capacity": s["capacity"],
            "enrolledCount": enrolled_count.get((s["courseId"], s["sectionId"]), 0),
            "schedule": s["schedule"], "instructor": s["instructor"],
        })

    history = [{"pk": h["studentId"], "sk": h["courseId"], "studentId": h["studentId"], "courseId": h["courseId"],
                "completionStatus": h["completionStatus"], "grade": h["grade"], "term": h["term"]}
               for h in seed["academicHistory"]]

    return {"STUDENTS": students, "COURSES": course_items, "ACADEMIC_HISTORY": history,
            "ENROLLMENTS": enrollments, "REGISTRATIONS": []}


def wipe(table):
    scan_kwargs = {"ProjectionExpression": "pk, sk"}
    count = 0
    with table.batch_writer() as batch:
        while True:
            resp = table.scan(**scan_kwargs)
            for item in resp.get("Items", []):
                batch.delete_item(Key={"pk": item["pk"], "sk": item["sk"]})
                count += 1
            if "LastEvaluatedKey" not in resp:
                break
            scan_kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
    return count


def load(table_names, reset=False, region=None, dynamodb=None):
    dynamodb = dynamodb or boto3.resource("dynamodb", region_name=region)
    items = build_items(json.loads(SEED_FILE.read_text(encoding="utf-8")))
    for logical, name in table_names.items():
        table = dynamodb.Table(name)
        if reset:
            print(f"  wiped {wipe(table):4d} items from {name}")
        with table.batch_writer() as batch:
            for item in items[logical]:
                batch.put_item(Item=item)
        print(f"  loaded {len(items[logical]):3d} items into {name}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--stack-name", required=True)
    parser.add_argument("--region")
    parser.add_argument("--reset", action="store_true", help="delete every item in all five tables first")
    args = parser.parse_args()
    outputs = stack_outputs(args.stack_name, args.region)
    names = {logical: outputs[key] for logical, key in LOGICAL_TABLES.items()}
    load(names, reset=args.reset, region=args.region)
    print("Done.")


if __name__ == "__main__":
    main()
