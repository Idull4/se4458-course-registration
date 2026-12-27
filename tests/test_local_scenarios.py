"""End-to-end run of every scenario in test-data/scenarios.json through the
real ASL definitions (local interpreter + moto). Also checks the final
enrolment counts (T12) and the scheduled report (T13)."""
import json
import os
import pathlib

from boto3.dynamodb.conditions import Key

from workflow_runner import make_interpreter, registration_record, run_registration_file

ROOT = pathlib.Path(__file__).resolve().parent.parent


def _check(scenario, run, meta, courses):
    exp = scenario["expect"]
    problems = []
    if run["status"] != exp["execution"]:
        problems.append(f"execution {run['status']} != {exp['execution']}")
    if "status" in exp and meta.get("status") != exp["status"]:
        problems.append(f"status {meta.get('status')} != {exp['status']}")
    if "courses" in exp and courses != exp["courses"]:
        problems.append(f"courses {courses} != {exp['courses']}")
    if "duplicateAttempts" in exp and int(meta.get("duplicateAttempts", 0)) != exp["duplicateAttempts"]:
        problems.append(f"duplicateAttempts {meta.get('duplicateAttempts')}")
    if "notificationStatus" in exp and meta.get("notificationStatus") != exp["notificationStatus"]:
        problems.append(f"notificationStatus {meta.get('notificationStatus')}")
    if "requestReason" in exp and exp["requestReason"] not in [r["reason"] for r in meta.get("requestReasons", [])]:
        problems.append(f"requestReasons {meta.get('requestReasons')}")
    return problems


def test_all_scenarios_end_to_end(aws, scenarios):
    rows, failures, groups = [], [], {}
    for sc in scenarios["scenarios"]:
        run = run_registration_file(aws, sc["file"])
        reg_id = sc["expect"].get("registrationId") or run["output"]["validation"]["registrationId"]
        if "registrationIdPrefix" in sc["expect"] and not reg_id.startswith(sc["expect"]["registrationIdPrefix"]):
            failures.append((sc["id"], [f"registrationId {reg_id}"], []))
        meta, courses = registration_record(aws, reg_id)
        if "raceCourse" in sc["expect"]:
            groups.setdefault(sc["group"], []).append(courses.get(sc["expect"]["raceCourse"]))
            problems = [] if run["status"] == "SUCCEEDED" else [f"execution {run['status']}"]
        else:
            problems = _check(sc, run, meta, courses)
        end_state = run["trace"][-1] if run["status"] == "SUCCEEDED" else f"Fail ({run.get('error')})"
        retries = [t for t in run["trace"] if ":retry:" in t]
        rows.append((sc["id"], sc["title"], run["status"], end_state, meta.get("status"), courses, retries, problems))
        if problems:
            failures.append((sc["id"], problems, run["trace"]))

    # C1 / C2: groups uploaded together - check the combined outcome
    for group, outcomes in groups.items():
        expected = scenarios["groups"][group]["outcomes"]
        if sorted(map(str, outcomes)) != sorted(expected):
            failures.append((group, [f"outcomes {outcomes} != {expected}"], []))

    # T12: capacity and credits reflect only APPROVED courses
    final = scenarios["expectedFinalState"]
    courses_tbl = aws["dynamodb"].Table(aws["tables"]["COURSES"])
    students_tbl = aws["dynamodb"].Table(aws["tables"]["STUDENTS"])
    for sec, expected in final["sections"].items():
        cid, sid = sec.rsplit("-", 1)
        got = int(courses_tbl.get_item(Key={"pk": cid, "sk": f"SECTION#2026-FALL#{sid}"})["Item"]["enrolledCount"])
        if got != expected:
            failures.append(("T12", [f"{sec} enrolledCount {got} != {expected}"], []))
    for stu, expected in final["termCredits"].items():
        got = int(students_tbl.get_item(Key={"pk": stu, "sk": "TERM#2026-FALL"}).get("Item", {})
                  .get("registeredCredits", 0))
        if got != expected:
            failures.append(("T12", [f"{stu} credits {got} != {expected}"], []))
    enrol = aws["dynamodb"].Table(aws["tables"]["ENROLLMENTS"]).query(
        KeyConditionExpression=Key("pk").eq("STU-101"))["Items"]
    assert sorted(e["courseId"] for e in enrol) == ["SE3355", "SE4402", "SE4458"]

    # T13: reporting workflow
    report_run = make_interpreter("reporting.asl.json", aws).run({})
    assert report_run["status"] == "SUCCEEDED", report_run
    report = json.loads(aws["s3"].get_object(Bucket="test-reports", Key="reports/2026-FALL/latest.json")["Body"].read())
    summary = report["registrationSummary"]
    rows.append(("T13", "Scheduled report", report_run["status"], report_run["trace"][-1],
                 f"processed={summary['totalProcessed']} approved={summary['fullyApproved']} "
                 f"partial={summary['partiallyApproved']} rejected={summary['rejected']} failed={summary['failed']}",
                 {"fullSections": report["fullSections"]}, [], []))
    # T02c (semester "FALL-26"), T02d (unparseable) and T02e (2027-SPRING) are not 2026-FALL
    # requests, so they are persisted with their own semester value and are not in this report.
    assert summary == {**summary, "totalProcessed": 18, "fullyApproved": 6, "partiallyApproved": 5,
                       "rejected": 7, "failed": 1, "duplicateSubmissionsIgnored": 1, "notificationFailures": 1}
    assert sorted(report["fullSections"]) == ["SE4470-01", "SE4499-01"]

    if os.environ.get("WRITE_RESULTS"):
        out = ["| Test | Scenario | Execution | End state | Registration status | Course results | Retries |",
               "|---|---|---|---|---|---|---|"]
        for r in rows:
            out.append(f"| {r[0]} | {r[1]} | {r[2]} | {r[3]} | {r[4]} | "
                       f"{json.dumps(r[5]).replace('|', '/')} | {len(r[6])} |")
        (ROOT / "docs" / "test-results-local.md").write_text(
            "# Local test results\n\nGenerated by `WRITE_RESULTS=1 pytest tests/test_local_scenarios.py` "
            "(real ASL definitions executed by tests/asl_interpreter.py against moto-mocked DynamoDB/S3).\n\n"
            + "\n".join(out) + "\n\nFinal report summary (T13):\n\n```json\n"
            + json.dumps(report, indent=2) + "\n```\n")

    assert not failures, json.dumps(failures, indent=2, default=str)
