"""GenerateRegistrationReport  (used by the scheduled reporting workflow)

One function, three actions, each invoked by its own Task state:
  action = "registrations" - aggregate registration request outcomes
  action = "sections"      - enrolment / capacity / occupancy per course section
  action = "publish"       - assemble the summary and store it in S3

Reporting period: the active semester (cumulative, from the start of the
registration period up to the moment the report is generated). The semester
comes from the scheduler input, falling back to the ACTIVE_SEMESTER variable.
"""
import json
import os
import re
from collections import Counter
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import boto3
from boto3.dynamodb.conditions import Key

from reglib import db
from reglib.errors import PermanentError, lambda_handler, log

s3 = boto3.client("s3")
FINAL_STATUSES = ("APPROVED", "PARTIALLY_APPROVED", "REJECTED")


def registration_stats(semester):
    metas = db.query_all(db.table("REGISTRATIONS"), IndexName="SemesterIndex",
                         KeyConditionExpression=Key("semester").eq(semester))
    by_status = Counter(m.get("status") for m in metas)
    reasons = Counter()
    for m in metas:
        for r in m.get("requestReasons") or []:
            reasons[r.get("reason")] += 1
    return {
        "totalProcessed": sum(by_status[s] for s in FINAL_STATUSES),
        "fullyApproved": by_status["APPROVED"],
        "partiallyApproved": by_status["PARTIALLY_APPROVED"],
        "rejected": by_status["REJECTED"],
        "failed": by_status["FAILED"],
        "inProgress": by_status["PROCESSING"],
        "duplicateSubmissionsIgnored": sum(int(m.get("duplicateAttempts", 0)) for m in metas),
        "notificationFailures": sum(1 for m in metas if m.get("notificationStatus") == "FAILED"),
        "requestLevelRejectionReasons": dict(reasons),
    }


def section_stats(semester):
    sections = db.query_all(db.table("COURSES"), IndexName="SectionsBySemester",
                            KeyConditionExpression=Key("sectionSemester").eq(semester))
    rows = []
    for s in sorted(sections, key=lambda x: (x["courseId"], x["sectionId"])):
        capacity, enrolled = int(s["capacity"]), int(s.get("enrolledCount", 0))
        rows.append({
            "courseId": s["courseId"],
            "sectionId": s["sectionId"],
            "courseName": s.get("courseName"),
            "capacity": capacity,
            "enrolledStudents": enrolled,
            "remainingCapacity": max(capacity - enrolled, 0),
            "occupancyPercent": round(100.0 * enrolled / capacity, 1) if capacity else 0.0,
            "isFull": enrolled >= capacity,
        })
    return {"sections": rows,
            "fullSections": [f"{r['courseId']}-{r['sectionId']}" for r in rows if r["isFull"]]}


def _local_tz():
    try:
        return ZoneInfo(os.environ.get("REPORT_TIMEZONE", "Europe/Istanbul"))
    except Exception:  # tz database not available in the runtime
        return timezone(timedelta(hours=3), "UTC+03:00")


def publish(semester, registrations, sections):
    now = datetime.now(timezone.utc)
    report = {
        "reportType": "COURSE_REGISTRATION_SUMMARY",
        "semester": semester,
        "reportingPeriod": f"Cumulative for {semester}: all requests received up to generation time",
        "generatedAt": now.isoformat(timespec="seconds"),
        "generatedAtLocal": now.astimezone(_local_tz()).isoformat(timespec="seconds"),
        "registrationSummary": registrations,
        "courseSections": sections["sections"],
        "fullSections": sections["fullSections"],
    }
    if registrations["totalProcessed"] == 0:
        report["note"] = "No registration requests have been processed for this semester yet."

    bucket = os.environ["REPORTS_BUCKET"]
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    key = f"reports/{semester}/registration-summary-{stamp}.json"
    body = json.dumps(report, indent=2, ensure_ascii=False).encode("utf-8")
    s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
    s3.put_object(Bucket=bucket, Key=f"reports/{semester}/latest.json", Body=body, ContentType="application/json")
    return {"bucket": bucket, "key": key, "generatedAt": report["generatedAt"],
            "totalProcessed": registrations["totalProcessed"], "fullSections": sections["fullSections"]}


SEMESTER_RE = re.compile(r"^\d{4}-(FALL|SPRING|SUMMER)$")
ACTIONS = ("registrations", "sections", "publish")


@lambda_handler
def handler(event, context):
    semester = event.get("semester") or os.environ.get("ACTIVE_SEMESTER")
    action = event.get("action")
    # The scheduler input is configuration, but it is still validated: a typo
    # must fail loudly instead of producing an empty "valid-looking" report.
    if not isinstance(semester, str) or not SEMESTER_RE.match(semester):
        raise PermanentError(f"Invalid semester for the report: {semester!r}")
    if action not in ACTIONS:
        raise PermanentError(f"Unknown action {action!r}")
    if action == "registrations":
        result = registration_stats(semester)
    elif action == "sections":
        result = section_stats(semester)
    elif action == "publish":
        result = publish(semester, event["registrations"], event["sections"])
    log("report_step_done", action=action, semester=semester)
    return result
