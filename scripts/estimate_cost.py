#!/usr/bin/env python3
"""Cost model of the course registration system (used for README section 10).

Usage examples:
    python scripts/estimate_cost.py                       # the three standard scenarios
    python scripts/estimate_cost.py --registrations 100000 --courses 4 --report-minutes 60 --days 30

Prices are AWS list prices for US East (N. Virginia), checked December 2026.
Other regions (e.g. eu-central-1) can be slightly higher; the order of magnitude
does not change. Use the AWS Pricing Calculator for an exact regional quote.

Workload figures come from this project:
  * State transitions per registration = 18 + n + a   (n requested, a approved courses)
  * Lambda invocations per registration = 8 + n + a
  * Reporting run = 6 transitions, 3 Lambda invocations
  measured on AWS (execution details: T01 with 3 courses = 24 transitions)
  and confirmed against every test scenario run through the real ASL definitions
  (tests/asl_interpreter.py); DynamoDB request units are estimated from the
  operations in the code (transactional writes and condition checks count double).
"""
import argparse

PRICE = {
    "sfn_transition": 0.025 / 1000,       # Step Functions Standard, per state transition
    "sfn_free": 4000,                     # always-free transitions per month
    "lambda_request": 0.20 / 1_000_000,   # per request
    "lambda_gb_s_arm": 0.0000133334,      # per GB-second, arm64
    "lambda_free_requests": 1_000_000,
    "lambda_free_gb_s": 400_000,
    "ddb_wru": 0.625 / 1_000_000,         # on-demand write request unit
    "ddb_rru": 0.125 / 1_000_000,         # on-demand read request unit
    "logs_gb": 0.50,                      # CloudWatch Logs ingestion (Standard class)
    "logs_free_gb": 5,
    "xray_trace": 5.00 / 1_000_000,
    "xray_free": 100_000,
    "s3_put": 0.005 / 1000,
    "s3_get": 0.0004 / 1000,
    "express_request": 1.00 / 1_000_000,  # Step Functions Express, for comparison
    "express_gb_s": 0.06 / 3600,          # $0.06 per GB-hour (first tier)
}

LAMBDA_MEMORY_GB = 0.25      # MemorySize 256 in template.yaml
LAMBDA_AVG_SECONDS = 0.15    # typical warm invocation of these small functions
WRU_PER_REGISTRATION_BASE = 10   # claim, lock put/delete, finalize items + META, notification
WRU_PER_APPROVED_COURSE = 12     # one transaction: 3 writes + 3 condition checks, x2 (transactional)
RRU_PER_REGISTRATION = 10        # profile, history, enrolments, term, course queries
LOG_KB_PER_REGISTRATION = 35     # workflow log (level ALL) + Lambda JSON log lines
LOG_KB_PER_REPORT = 10
RETRY_OVERHEAD = 0.05            # 5 % extra transitions/invocations for retries (busy periods)


def estimate(registrations, courses, approved, report_runs):
    n, a = courses, approved
    transitions = registrations * (18 + n + a) * (1 + RETRY_OVERHEAD) + report_runs * 6
    invocations = registrations * (8 + n + a) * (1 + RETRY_OVERHEAD) + report_runs * 3
    gb_s = invocations * LAMBDA_MEMORY_GB * LAMBDA_AVG_SECONDS
    wru = registrations * (WRU_PER_REGISTRATION_BASE + WRU_PER_APPROVED_COURSE * a)
    rru = registrations * RRU_PER_REGISTRATION + report_runs * 50
    logs_gb = (registrations * LOG_KB_PER_REGISTRATION + report_runs * LOG_KB_PER_REPORT) / 1_000_000
    traces = registrations

    cost = {
        "Step Functions": max(transitions - PRICE["sfn_free"], 0) * PRICE["sfn_transition"],
        "Lambda": max(invocations - PRICE["lambda_free_requests"], 0) * PRICE["lambda_request"]
                  + max(gb_s - PRICE["lambda_free_gb_s"], 0) * PRICE["lambda_gb_s_arm"],
        "DynamoDB": wru * PRICE["ddb_wru"] + rru * PRICE["ddb_rru"],
        "CloudWatch Logs": max(logs_gb - PRICE["logs_free_gb"], 0) * PRICE["logs_gb"],
        "X-Ray": max(traces - PRICE["xray_free"], 0) * PRICE["xray_trace"],
        "S3": registrations * PRICE["s3_put"] + (registrations + report_runs) * PRICE["s3_get"]
              + report_runs * 2 * PRICE["s3_put"],
        "EventBridge + Scheduler": 0.0,   # AWS service events are free; < 14 M scheduler invocations
    }
    usage = {"transitions": transitions, "lambda_invocations": invocations, "lambda_gb_s": gb_s,
             "wru": wru, "rru": rru, "logs_gb": logs_gb}
    express = registrations * (PRICE["express_request"] + 3 * 0.0625 * PRICE["express_gb_s"])
    return cost, usage, express


def show(title, registrations, courses, approved, report_runs):
    cost, usage, express = estimate(registrations, courses, approved, report_runs)
    total = sum(cost.values())
    print(f"\n### {title}")
    print(f"registrations={registrations:,}, courses/request={courses}, approved={approved}, "
          f"report runs={report_runs:,}")
    print(f"transitions={usage['transitions']:,.0f}  lambda invocations={usage['lambda_invocations']:,.0f}  "
          f"GB-s={usage['lambda_gb_s']:,.0f}  WRU={usage['wru']:,.0f}  RRU={usage['rru']:,.0f}  "
          f"logs={usage['logs_gb']:.2f} GB")
    for service, value in cost.items():
        print(f"  {service:<24} ${value:,.4f}")
    print(f"  {'TOTAL':<24} ${total:,.2f}")
    if registrations:
        print(f"  (registration workflow as Express instead of Standard: Step Functions ≈ ${express:,.2f})")
    return total


def main():
    p = argparse.ArgumentParser(description="Estimate monthly AWS cost of the registration system")
    p.add_argument("--registrations", type=int)
    p.add_argument("--courses", type=int, default=3)
    p.add_argument("--approved", type=int)
    p.add_argument("--report-minutes", type=int, default=60, help="report schedule interval")
    p.add_argument("--days", type=int, default=30)
    a = p.parse_args()
    if a.registrations is not None:
        runs = a.days * 24 * 60 // a.report_minutes
        show("Custom scenario", a.registrations, a.courses, a.approved if a.approved is not None else a.courses, runs)
        return
    show("A. Development + demo day (all test scenarios, schedule every 5 min for 1 day)", 23, 2, 1, 288)
    show("B. Stack forgotten for a month, schedule every 5 min, no registrations", 0, 0, 0, 8640)
    show("C. One registration period: 50,000 requests, 3 courses each, hourly report for 30 days",
         50_000, 3, 3, 720)


if __name__ == "__main__":
    main()
