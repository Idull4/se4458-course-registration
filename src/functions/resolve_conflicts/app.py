"""ResolveConflictsAndCredits

Responsibility: take the per-course results of the Map state and decide which
courses can actually be enrolled, considering the request AS A WHOLE.
This step must be sequential because each decision depends on the courses
accepted before it.

Courses are processed in the order the student listed them (request order =
priority). For each course that passed the per-course checks:
  * ALREADY_ENROLLED          - student already holds this course in the semester
                                (via an earlier registration)
  * DUPLICATE_COURSE_IN_REQUEST - the same course appears earlier in this request
                                (also prevents taking two sections of one course)
  * TIME_CONFLICT             - overlaps an existing enrolment or a course already
                                accepted earlier in this request
  * CREDIT_LIMIT_EXCEEDED     - registered credits + this course > maxCredits
  * otherwise -> accepted as a candidate for enrolment

Input : {"registrationId","studentId","semester","maxCredits","courseChecks","context"}
Output: {"decisions": [...], "toEnroll": [...], "hasCandidates", "plannedCredits"}
"""
from reglib import schedule as sched
from reglib.errors import lambda_handler, log


def resolve(registration_id, course_checks, context, max_credits):
    existing = list(context.get("enrollments", []))
    # Enrolments created by THIS registration in an earlier (failed) attempt are
    # treated as already accepted so a reprocessed request is idempotent.
    own = {e["courseId"]: e for e in existing if e.get("registrationId") == registration_id}
    others = [e for e in existing if e.get("registrationId") != registration_id]
    others_by_course = {e["courseId"]: e for e in others}

    used_credits = int(context.get("registeredCredits", 0))  # stored counter, includes `own`
    accepted = []  # list of (courseId, sectionId, schedule)
    decisions = []

    for check in sorted(course_checks, key=lambda c: c["index"]):
        decision = {k: check.get(k) for k in ("index", "courseId", "sectionId", "courseName", "credits", "schedule",
                                              "prerequisites")}
        cid = check["courseId"]

        def reject(reason, detail):
            decisions.append({**decision, "status": "REJECTED", "reason": reason, "detail": detail})

        if check.get("status") != "ELIGIBLE":
            reject(check.get("reason"), check.get("detail"))
            continue

        if cid in own:
            if any(a[0] == cid for a in accepted):
                reject("DUPLICATE_COURSE_IN_REQUEST", f"{cid} appears more than once in the request")
                continue
            # Already enrolled by this same registration in a previous attempt.
            accepted.append((cid, own[cid]["sectionId"], own[cid].get("schedule", [])))
            decisions.append({**decision, "sectionId": own[cid]["sectionId"], "status": "CANDIDATE",
                              "alreadyEnrolled": True, "reason": None, "detail": "Enrolled in an earlier attempt"})
            continue

        if cid in others_by_course:
            reject("ALREADY_ENROLLED",
                   f"Already enrolled in {cid}-{others_by_course[cid]['sectionId']} this semester")
            continue

        if any(a[0] == cid for a in accepted):
            reject("DUPLICATE_COURSE_IN_REQUEST", f"{cid} appears more than once in the request")
            continue

        clash = next((e for e in others if sched.schedules_conflict(check.get("schedule"), e.get("schedule"))), None)
        if clash:
            reject("TIME_CONFLICT", f"Conflicts with enrolled course {clash['courseId']}-{clash['sectionId']} "
                                    f"({sched.describe(clash.get('schedule'))})")
            continue
        clash = next((a for a in accepted if sched.schedules_conflict(check.get("schedule"), a[2])), None)
        if clash:
            reject("TIME_CONFLICT", f"Conflicts with {clash[0]}-{clash[1]} earlier in this request "
                                    f"({sched.describe(clash[2])})")
            continue

        credits = int(check.get("credits", 0))
        if used_credits + credits > max_credits:
            reject("CREDIT_LIMIT_EXCEEDED",
                   f"{used_credits} + {credits} credits would exceed the limit of {max_credits}")
            continue

        used_credits += credits
        accepted.append((cid, check["sectionId"], check.get("schedule", [])))
        decisions.append({**decision, "status": "CANDIDATE", "alreadyEnrolled": False, "reason": None, "detail": None})

    to_enroll = [d for d in decisions if d["status"] == "CANDIDATE"]
    return {
        "decisions": decisions,
        "toEnroll": to_enroll,
        "hasCandidates": bool(to_enroll),
        "plannedCredits": used_credits,
    }


@lambda_handler
def handler(event, context):
    result = resolve(event["registrationId"], event["courseChecks"], event["context"], int(event["maxCredits"]))
    log("conflicts_resolved", registrationId=event["registrationId"],
        candidates=[d["courseId"] for d in result["toEnroll"]],
        rejected={d["courseId"]: d["reason"] for d in result["decisions"] if d["status"] == "REJECTED"})
    return result
