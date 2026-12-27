#!/usr/bin/env python3
"""Run the mandatory test scenarios against the DEPLOYED stack and record the
actual results.

For each scenario in test-data/scenarios.json it uploads the file to
s3://<incoming>/incoming/, waits for the Step Functions execution that
EventBridge starts, reads the persisted result from DynamoDB and compares it
with the expected result. Results are written to docs/test-results-aws.md.

Usage:
    python scripts/seed_data.py --stack-name course-reg --reset   # start from clean data
    python scripts/run_scenarios.py --stack-name course-reg
    python scripts/run_scenarios.py --stack-name course-reg --only T01 T07b
    python scripts/run_scenarios.py --stack-name course-reg --wait-report   # also wait for T13
"""
import argparse
import json
import pathlib
import time
from datetime import datetime, timezone

import boto3
from boto3.dynamodb.conditions import Key

ROOT = pathlib.Path(__file__).resolve().parent.parent


class Stack:
    def __init__(self, name, region):
        cfn = boto3.client("cloudformation", region_name=region)
        self.out = {o["OutputKey"]: o["OutputValue"]
                    for o in cfn.describe_stacks(StackName=name)["Stacks"][0]["Outputs"]}
        self.s3 = boto3.client("s3", region_name=region)
        self.sfn = boto3.client("stepfunctions", region_name=region)
        self.ddb = boto3.resource("dynamodb", region_name=region)

    def table(self, key):
        return self.ddb.Table(self.out[key])


def upload(stack, file_name):
    key = f"incoming/{datetime.now(timezone.utc).strftime('%H%M%S')}-{file_name}"
    stack.s3.put_object(Bucket=stack.out["IncomingBucketName"], Key=key,
                        Body=(ROOT / "test-data" / file_name).read_bytes(), ContentType="application/json")
    return key


def find_execution(stack, key, started_after, timeout=90):
    arn = stack.out["RegistrationStateMachineArn"]
    seen = set()
    deadline = time.time() + timeout
    while time.time() < deadline:
        for ex in stack.sfn.list_executions(stateMachineArn=arn, maxResults=50)["executions"]:
            if ex["executionArn"] in seen or ex["startDate"].timestamp() < started_after - 5:
                continue
            seen.add(ex["executionArn"])
            detail = stack.sfn.describe_execution(executionArn=ex["executionArn"])
            if json.loads(detail["input"]).get("detail", {}).get("object", {}).get("key") == key:
                return ex["executionArn"]
        time.sleep(2)
    raise TimeoutError(f"No execution started for {key} (check the EventBridge rule)")


def wait_execution(stack, arn, timeout=300):
    deadline = time.time() + timeout
    while time.time() < deadline:
        detail = stack.sfn.describe_execution(executionArn=arn)
        if detail["status"] != "RUNNING":
            return detail
        time.sleep(2)
    raise TimeoutError(arn)


def end_state(stack, arn):
    events = stack.sfn.get_execution_history(executionArn=arn, reverseOrder=True, maxResults=30)["events"]
    retries = 0
    for e in stack.sfn.get_execution_history(executionArn=arn, maxResults=1000)["events"]:
        if e["type"] == "LambdaFunctionFailed":
            retries += 1
    for e in events:
        if e["type"] == "SucceedStateEntered" or e["type"] == "FailStateEntered":
            key = "stateEnteredEventDetails"
            return e[key]["name"], retries
    return "?", retries


def registration(stack, reg_id):
    items = stack.table("RegistrationsTableName").query(KeyConditionExpression=Key("pk").eq(reg_id))["Items"]
    meta = next((i for i in items if i["sk"] == "META"), {})
    courses = {f"{i['courseId']}-{i['sectionId']}": (i["registrationStatus"] if i["registrationStatus"] == "APPROVED"
                                                     else i.get("rejectionReason"))
               for i in items if i["sk"].startswith("ITEM#")}
    return meta, courses


def compare(exp, status, meta, courses):
    problems = []
    if status != exp["execution"]:
        problems.append(f"execution {status}")
    if "status" in exp and meta.get("status") != exp["status"]:
        problems.append(f"status {meta.get('status')}")
    if "courses" in exp and courses != exp["courses"]:
        problems.append(f"courses {courses}")
    if "duplicateAttempts" in exp and int(meta.get("duplicateAttempts", 0)) < exp["duplicateAttempts"]:
        problems.append("duplicate not recorded")
    if "notificationStatus" in exp and meta.get("notificationStatus") != exp["notificationStatus"]:
        problems.append(f"notificationStatus {meta.get('notificationStatus')}")
    if "requestReason" in exp and exp["requestReason"] not in [r.get("reason") for r in meta.get("requestReasons", [])]:
        problems.append(f"requestReasons {meta.get('requestReasons')}")
    if "registrationIdPrefix" in exp and not str(meta.get("registrationId", "")).startswith(exp["registrationIdPrefix"]):
        problems.append(f"registrationId {meta.get('registrationId')}")
    return problems


def section_counts(stack, sections):
    tbl = stack.table("CoursesTableName")
    out = {}
    for sec in sections:
        cid, sid = sec.rsplit("-", 1)
        item = tbl.get_item(Key={"pk": cid, "sk": f"SECTION#2026-FALL#{sid}"}).get("Item", {})
        out[sec] = int(item.get("enrolledCount", -1))
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--stack-name", required=True)
    p.add_argument("--region")
    p.add_argument("--only", nargs="*")
    p.add_argument("--wait-report", action="store_true", help="wait up to 6 minutes for a scheduled report (T13)")
    args = p.parse_args()
    stack = Stack(args.stack_name, args.region)
    plan = json.loads((ROOT / "test-data" / "scenarios.json").read_text())
    scenarios = [s for s in plan["scenarios"] if not args.only or s["id"] in args.only]
    started = time.time()

    t12_sections = ["SE4458-01", "SE3355-02", "SE4402-01"]
    before_t1 = section_counts(stack, t12_sections)

    rows, groups, i = [], {}, 0
    while i < len(scenarios):
        batch = [scenarios[i]]
        if scenarios[i].get("group"):
            while i + 1 < len(scenarios) and scenarios[i + 1].get("group") == scenarios[i]["group"]:
                i += 1
                batch.append(scenarios[i])
        i += 1
        t0 = time.time()
        keys = [(sc, upload(stack, sc["file"])) for sc in batch]  # uploaded together for race tests
        for sc, key in keys:
            print(f"{sc['id']}: uploaded {key}")
            arn = find_execution(stack, key, t0)
            detail = wait_execution(stack, arn)
            state, lambda_failures = end_state(stack, arn)
            reg_id = sc["expect"].get("registrationId")
            if not reg_id:  # id derived from the file (e.g. malformed JSON): read it from the execution
                reg_id = json.loads(detail.get("output") or "{}").get("validation", {}).get("registrationId", "?")
            meta, courses = registration(stack, reg_id)
            if "raceCourse" in sc["expect"]:
                groups.setdefault(sc["group"], []).append(courses.get(sc["expect"]["raceCourse"]))
                problems = [] if detail["status"] == "SUCCEEDED" else [f"execution {detail['status']}"]
            else:
                problems = compare(sc["expect"], detail["status"], meta, courses)
            rows.append([sc["id"], sc["title"], detail["status"], state, meta.get("status"),
                         json.dumps(courses), lambda_failures, "PASS" if not problems else "FAIL: " + "; ".join(problems),
                         arn.rsplit(":", 1)[-1]])
            print(f"   -> {detail['status']} / {state} / {meta.get('status')} / {courses} "
                  f"{'PASS' if not problems else problems}")
            if sc["id"] == "T01":
                after = section_counts(stack, t12_sections)
                ok = all(after[s] == before_t1[s] + 1 for s in t12_sections)
                credits = stack.table("StudentsTableName").get_item(
                    Key={"pk": "STU-101", "sk": "TERM#2026-FALL"}).get("Item", {}).get("registeredCredits")
                rows.append(["T12", "Successful registration updates enrolment and capacity", "-", "-", "-",
                             json.dumps({"before": before_t1, "after": after, "STU-101 credits": int(credits or 0)}),
                             0, "PASS" if ok else "FAIL", "-"])

    for group, outcomes in groups.items():
        spec = plan["groups"][group]
        ok = sorted(map(str, outcomes)) == sorted(spec["outcomes"])
        rows.append([group, spec["title"], "-", "-", "-", json.dumps(outcomes), 0, "PASS" if ok else "FAIL", "-"])

    if args.wait_report:
        bucket = stack.out["ReportsBucketName"]
        print("T13: waiting for the next scheduled report ...")
        deadline, found = time.time() + 400, None
        while time.time() < deadline and not found:
            objs = stack.s3.list_objects_v2(Bucket=bucket, Prefix="reports/2026-FALL/registration-summary-")
            newer = [o for o in objs.get("Contents", []) if o["LastModified"].timestamp() > started]
            found = max(newer, key=lambda o: o["LastModified"]) if newer else None
            time.sleep(10)
        if found:
            report = json.loads(stack.s3.get_object(Bucket=bucket, Key=found["Key"])["Body"].read())
            rows.append(["T13", "Scheduled report generated automatically", "SUCCEEDED", "ReportGenerated", "-",
                         json.dumps(report["registrationSummary"]), 0, "PASS", found["Key"]])
        else:
            rows.append(["T13", "Scheduled report generated automatically", "-", "-", "-", "-", 0,
                         "FAIL: no report within 6 minutes", "-"])

    header = ["Test", "Scenario", "Execution", "End state", "Registration status", "Course results / data",
              "Lambda failures (retried)", "Result", "Execution name"]
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(c).replace("|", "/") for c in r) + " |" for r in rows]
    out = ROOT / "docs" / "test-results-aws.md"
    out.write_text(f"# Test results on AWS\n\nStack `{args.stack_name}`, run at "
                   f"{datetime.now(timezone.utc).isoformat(timespec='seconds')}.\n\n" + "\n".join(lines) + "\n")
    print(f"\nWrote {out}")


if __name__ == "__main__":
    main()
