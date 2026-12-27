# Serverless University Course Registration System

SE 4458 – Software for Large Scale Systems · Assignment 3 (Workflows)

An event-driven, serverless course registration system on AWS. A registration request is a JSON file uploaded to Amazon S3. Amazon EventBridge detects the upload and starts an AWS Step Functions workflow. The workflow validates the request, checks the student and every requested course with AWS Lambda functions, enrols the approved courses atomically in Amazon DynamoDB and sends a (simulated) notification. A second workflow, started by Amazon EventBridge Scheduler, periodically writes a registration and occupancy summary to S3.

> All student, academic and financial data in this repository is fictional test data.

---

## Contents

1. [Application overview](#1-application-overview)
2. [System architecture](#2-system-architecture)
3. [Workflows](#3-workflows)
4. [Database design and selection](#4-database-design-and-selection)
5. [Business assumptions and design decisions](#5-business-assumptions-and-design-decisions) — incl. [Concurrency control](#concurrency-control) and [Input validation](#input-validation)
6. [Error handling and monitoring](#6-error-handling-and-monitoring)
7. [Deployment and configuration](#7-deployment-and-configuration)
8. [Test scenarios and results](#8-test-scenarios-and-results)
9. [Architecture and scalability questions](#9-architecture-and-scalability-questions)
10. [Cost analysis](#10-cost-analysis)
11. [Known limitations](#11-known-limitations)
12. [Repository structure](#12-repository-structure)

---

## 1. Application overview

| What | How |
|---|---|
| Submit a registration | Upload `REG-xxxx.json` to `s3://<stack>-incoming-<account>-<region>/incoming/` |
| Start processing | S3 → EventBridge rule (filtered on bucket + `incoming/*.json`) → Step Functions |
| Business logic | 11 single-purpose Lambda functions (Python 3.12) + 2 direct DynamoDB integrations |
| Persistent data | 5 DynamoDB tables (students, courses, academic history, enrolments, registrations) |
| Outcome | `APPROVED`, `PARTIALLY_APPROVED`, `REJECTED` (or `FAILED` on a permanent technical error) per request, with a status and rejection reason per course |
| Reporting | EventBridge Scheduler (every 5 min for the demo) → reporting workflow → JSON report in the reports bucket |
| Infrastructure as code | One AWS SAM template (`template.yaml`) |

Sample request (the structure from the assignment, unchanged):

```json
{
  "registrationId": "REG-1001",
  "studentId": "STU-101",
  "semester": "2026-FALL",
  "courses": [
    { "courseId": "SE4458", "sectionId": "01" },
    { "courseId": "SE3355", "sectionId": "02" },
    { "courseId": "SE4402", "sectionId": "01" }
  ]
}
```

The only extension is an optional `"simulateFailure": "TRANSIENT" | "PERMANENT" | "NOTIFICATION"` field. It is a test hook for scenarios T9, T10 and N1, and it is ignored unless the stack parameter `AllowFailureSimulation=true`.

## 2. System architecture

![Architecture](docs/architecture.png)

(Editable source: [`docs/architecture.svg`](docs/architecture.svg).)

### Components

| Component | Purpose |
|---|---|
| S3 incoming bucket | Receives registration files. EventBridge notifications are enabled on the bucket. |
| EventBridge rule `<stack>-registration-file-uploaded` | Matches `aws.s3` / `Object Created` events **only** for the incoming bucket and keys matching `incoming/*.json`. Target: the registration state machine. Retries 5 times within 1 hour, then sends the event to an SQS dead-letter queue. |
| Step Functions `CourseRegistrationWorkflow` (Standard) | Orchestrates validation, checks, enrolment, persistence and notification. |
| Step Functions `RegistrationReportWorkflow` (Standard) | Builds the periodic summary report. |
| EventBridge Scheduler `<stack>-registration-report` | Starts the reporting workflow on `rate(5 minutes)` (time zone Europe/Istanbul) with input `{"semester": "2026-FALL"}`. |
| DynamoDB (5 tables, on-demand) | All business data and results (see §4). |
| S3 reports bucket | Generated reports. It is a different bucket from the incoming one, so writing a report can never start a registration workflow. |
| CloudWatch Logs + X-Ray | Workflow logs at level `ALL` with execution data, structured JSON logs from every Lambda function, and traces. |

### Lambda functions (one responsibility each)

| # | Function | Responsibility | Reads | Writes |
|---|---|---|---|---|
| 1 | `ValidateRequest` | Read the file from S3, validate its structure, **claim the registrationId** (idempotency gate) | S3, Step Functions `DescribeExecution` (stale claims only) | Registrations (META, conditional put) |
| 2 | `AcquireStudentLock` | Take the per-student, per-semester lock so a student's concurrent requests are processed one after the other (§[Concurrency control](#concurrency-control)) | Step Functions `DescribeExecution` (stale locks only) | Students (`LOCK#<semester>`, conditional put) |
| 3 | `CheckStudentEligibility` | Student exists and is `ACTIVE`; returns `maxCredits` | Students | – |
| 4 | `CheckTuitionPayment` | `tuitionStatus = PAID` and no outstanding balance | Students | – |
| 5 | `LoadStudentContext` | Passed courses, current enrolments for the semester, stored credit counter | AcademicHistory, Enrollments, Students | – |
| 6 | `CheckCourseEligibility` | Per course (Map): course exists, not already passed, section offered, prerequisites passed, seats left | Courses | – |
| 7 | `ResolveConflictsAndCredits` | Request-wide, in request order: already enrolled, duplicate course, timetable conflicts, credit limit | – (input only) | – |
| 8 | `EnrollCourse` | Per accepted course (Map): **one DynamoDB transaction** that writes the enrolment, increments the section count and adds credits, and **re-checks** at commit time that the student is still eligible, the prerequisites are still passed and the lock is still held | – | Enrollments, Courses, Students (condition checks on Students, AcademicHistory) |
| 9 | `FinalizeRegistration` | Compute the final status and persist the request and its per-course items (only if this execution owns the request). In mode `FAILED`, persists the error, a processing timestamp and one item per course. Releases the student lock in both modes. | Enrollments (mode `FAILED`) | Registrations, Students (lock delete) |
| 10 | `SendStudentNotification` | Build and "send" the message (stored + logged), idempotently | – | Registrations |
| 11 | `GenerateRegistrationReport` | Actions `registrations`, `sections`, `publish` for the reporting workflow; validates its input | Registrations, Courses (GSIs) | S3 reports |

Shared code (DynamoDB helpers, error classification, timetable logic, the student lock, execution-status lookup) is in a Lambda layer: `src/layers/common/python/reglib`.

## 3. Workflows

### 3.1 Course registration workflow ([`statemachine/registration.asl.json`](statemachine/registration.asl.json))

| # | State | Type | Purpose / data written to the state |
|---|---|---|---|
| 1 | `ValidateRequest` | Task (Lambda) | Input: the EventBridge event (`detail.bucket.name`, `detail.object.key`). Output → `$.validation` = `{registrationId, valid, isDuplicate, request, simulateFailure, …}` |
| 2 | `IsDuplicateRequest` | **Choice** | `isDuplicate = true` → `RecordDuplicateAttempt` (direct DynamoDB `updateItem`, `ADD duplicateAttempts 1`) → `DuplicateIgnored` (Succeed) |
| 3 | `IsRequestValid` | **Choice** | Invalid → `FinalizeRegistration` (rejected with `INVALID_REQUEST` or `REGISTRATION_NOT_OPEN`) |
| 3a | `AcquireStudentLock` | Task (Lambda) | Takes the student's lock → `$.studentLock`. If another execution of the **same** student holds it: `StudentBusyError` → Retry (3 s, ×1.5, max 30 s, 8 attempts ≈ 2 min of waiting) → otherwise Catch → `HandleFailure` |
| 4 | `StudentChecks` | **Parallel** | 3 branches: `CheckStudentEligibility`, `CheckTuitionPayment`, `LoadStudentContext`. `ResultSelector` maps the array to `$.studentChecks = {eligibility, tuition, context}` |
| 5 | `IsStudentAllowed` | **Choice** | `eligible AND cleared` → continue, otherwise `FinalizeRegistration` (rejected) |
| 6 | `CheckCourses` | **Map** (max 10 concurrent) | One `CheckCourseEligibility` per requested course → `$.courseChecks[]` |
| 7 | `ResolveConflictsAndCredits` | Task | Sequential decisions → `$.resolution = {decisions[], toEnroll[], hasCandidates}` |
| 8 | `HasCoursesToEnroll` | **Choice** | Nothing to enrol → `FinalizeRegistration` |
| 9 | `EnrollCourses` | **Map** (max concurrency 1) | `EnrollCourse` per candidate → `$.enrollmentResults[]`. An inner Catch turns a technical failure of one course (including a lost lock) into `REJECTED / SYSTEM_ERROR` (the transaction is atomic, so nothing was written). |
| 10 | `FinalizeRegistration` | Task | Persists the result → `$.finalResult`; releases the student lock |
| 11 | `SendNotification` | Task | Catch → `MarkNotificationFailed` (direct DynamoDB `updateItem`) → `RegistrationProcessedNotificationFailed` (Succeed) |
| 12 | `RegistrationProcessed` | Succeed | Normal end |
| E | `HandleFailure` → `RegistrationFailed` | Task → **Fail** | Catch (`States.ALL`) of Validate, AcquireStudentLock, Parallel, both Maps, Resolve and Finalize. Persists `status = FAILED` with the error, releases the lock if this execution holds it, then fails the execution with the original error and cause. |

**Retry policy (every Lambda task):** `TransientError`, `Lambda.ServiceException`, `Lambda.AWSLambdaException`, `Lambda.SdkClientException`, `Lambda.TooManyRequestsException` and `States.Timeout` are retried with `IntervalSeconds 2`, `BackoffRate 2`, `MaxAttempts 3` (6 for `EnrollCourse`, where hot items can cause repeated `TransactionConflict`s) and `JitterStrategy FULL`. `PermanentError` is never retried and goes straight to Catch. Every Lambda wraps AWS SDK errors: throttling, internal-server and transaction-in-progress errors become `TransientError`; everything else propagates as is.

**Termination states:** `RegistrationProcessed`, `DuplicateIgnored`, `RegistrationProcessedNotificationFailed` (Succeed) and `RegistrationFailed` (Fail).

### 3.2 Reporting workflow ([`statemachine/reporting.asl.json`](statemachine/reporting.asl.json))

`HasSemester` (Choice; falls back to the `ActiveSemester` parameter via a Pass state) → `CollectStatistics` (Parallel: registration statistics ‖ section statistics) → `PublishReport` (writes `reports/<semester>/registration-summary-<UTC timestamp>.json` and `latest.json`) → `ReportGenerated`. Errors → `ReportFailed`.

Report contents: total processed, fully approved, partially approved, rejected, failed, in progress, duplicate submissions ignored, notification failures, request-level rejection reasons, and per section the enrolled students, capacity, remaining capacity, occupancy % and a full flag, plus the list of full sections and the generation timestamp (UTC and Europe/Istanbul). An example is in [`docs/test-results-local.md`](docs/test-results-local.md).

### 3.3 Standard or Express?

Both workflows are **Standard**. The full reasoning is in §9 Q1. In short: exactly-once execution, a durable 90-day execution history that can be inspected step by step (needed to show which step failed and how it was handled), and the cost is negligible at university volume.

## 4. Database design and selection

**Amazon DynamoDB, on-demand capacity.** See §9 Q2 for the reasoning.

All tables use generic `pk` / `sk` keys. Several logical entities share a table, as the assignment allows.

| Table | pk | sk | Item types / attributes | Logical entities |
|---|---|---|---|---|
| `Students` | studentId | `PROFILE` | name, status (`ACTIVE`/`SUSPENDED`/…), tuitionStatus, outstandingBalance, maxCredits | Students |
| | studentId | `TERM#<semester>` | registeredCredits (stored counter) | Student term credits |
| | studentId | `LOCK#<semester>` | lockedBy (execution ARN), acquiredAt, expiresAt, `ttl` (DynamoDB TTL is enabled on the table) | Per-student processing lock |
| `Courses` | courseId | `COURSE` | name, credits | Courses |
| | courseId | `PREREQ#<courseId>` | prerequisiteCourseId | Course Prerequisites |
| | courseId | `SECTION#<semester>#<sectionId>` | sectionId, semester, capacity, **enrolledCount**, schedule `[{day,start,end}]`, instructor, `sectionSemester` | Course Sections |
| `AcademicHistory` | studentId | courseId | completionStatus (`PASSED`/`FAILED`/`IN_PROGRESS`), grade, term | Academic History |
| `Enrollments` | studentId | `<semester>#<courseId>` | sectionId, credits, schedule, registrationId, enrolledAt | Enrolments |
| `Registrations` | registrationId | `META` | studentId, semester, status, receivedAt, processedAt, approved/rejected counts, approvedCredits, requestReasons, duplicateAttempts, notificationStatus, executionId, takenOverFrom, failedAt, errorType/errorMessage | Registration Requests |
| | registrationId | `ITEM#<nn>#<courseId>#<sectionId>` | registrationStatus, rejectionReason, detail, credits | Registration Items |
| | registrationId | `NOTIFICATION` | recipient, channel, message, sentAt | Simulated notifications |

**Secondary indexes (sparse):** `Courses.SectionsBySemester` (`sectionSemester`, `sk`) contains only section items. `Registrations.SemesterIndex` (`semester`, `receivedAt`) contains only META items. The report uses Query on these indexes instead of scanning the tables.

**Access patterns:**

| Access pattern | Operation |
|---|---|
| Student profile | GetItem `Students(studentId, PROFILE)` |
| Course, prerequisites and section in one call | Query `Courses pk = courseId` |
| Passed courses | Query `AcademicHistory pk = studentId` |
| Current enrolments for the semester | Query `Enrollments pk = studentId, begins_with(sk, semester#)` |
| Enrol | TransactWriteItems: Put Enrollments + Update Courses + Update Students TERM + ConditionCheck Students PROFILE / LOCK + ConditionCheck AcademicHistory (each prerequisite) |
| Lock / unlock a student | Conditional PutItem / DeleteItem `Students(studentId, LOCK#semester)` |
| Report | Query on the two GSIs |

**Stored counters instead of dynamic calculation.** `enrolledCount` (per section) and `registeredCredits` (per student and term) are stored and changed only inside the enrolment transaction. **Available capacity is derived, not stored:** it is always `capacity − enrolledCount`, computed when it is needed (the capacity check in `CheckCourseEligibility`, the transaction condition `enrolledCount < capacity`, and `remainingCapacity` in the report). Storing `enrolledCount` rather than a separate "seats left" value keeps a single source of truth, and an administrator can change `capacity` without recomputing anything. Reasons for storing the two counters:

1. **Correctness under concurrency.** Only a stored value can be checked and changed atomically in a condition (`enrolledCount < capacity`, `registeredCredits <= max − credits`). Counting enrolments and then writing has a race window in which two requests both see a free seat.
2. **Cost and speed.** Reading one item is O(1). Counting a section's enrolments would need a query per check, and on every report.
3. The counters cannot drift from the enrolments, because the counters and the enrolment item are written in the same all-or-nothing transaction. (Course drop is out of scope; see §11.)

Initialisation: [`scripts/seed_data.py`](scripts/seed_data.py) loads [`data/seed_data.json`](data/seed_data.json) and derives the initial counters from the seeded enrolments.

## 5. Business assumptions and design decisions

Each decision lists **scenario → decision → reason → implementation → limitations**.

**A1 – What is a valid registration request?**
- *Scenario:* Files can be malformed or incomplete.
- *Decision:* A request is valid when it is a UTF-8 JSON object (a byte-order mark is accepted) of at most 64 KB with `registrationId` matching `REG-…`, `studentId` matching `STU-…`, `semester` matching `YYYY-FALL|SPRING|SUMMER`, and 1 to 10 courses, each an object with a `courseId` like `SE4458` and a two-digit `sectionId` given as a string. Types are checked strictly (`"sectionId": 1` is invalid). An invalid request is rejected as a whole with `INVALID_REQUEST` and the list of problems. A well-formed request for a semester other than the open one (`ActiveSemester`) is rejected with `REGISTRATION_NOT_OPEN`. Additional fields are ignored (the assignment allows extending the structure).
- *Reason:* Bad input should be rejected early and cheaply, before any database work.
- *Implementation:* `ValidateRequest.validate_document`; Choice `IsRequestValid`.
- *Limitations:* A file without a usable registrationId is stored as `INVALID-<file name>-<first 8 characters of the ETag>`: the same broken file uploaded again is a duplicate, a different broken file with the same name is not. A request whose semester cannot be read, or that is for another semester, is stored with that value, so it does not appear in the report of the active semester (see A14). Only one semester is open at a time.

**A2 – Which students are eligible?**
- *Scenario:* "Eligible" is not defined in the assignment.
- *Decision:* The student must exist and have `status = ACTIVE`. Tuition is a separate rule: `tuitionStatus = PAID` and `outstandingBalance = 0`. If either rule fails, the whole request is rejected and every course gets the request-level reason (`STUDENT_NOT_FOUND`, `STUDENT_NOT_ACTIVE`, `OUTSTANDING_TUITION`).
- *Reason:* These are the student-level rules in the assignment. Keeping them in separate functions lets them run in parallel.
- *Implementation:* `CheckStudentEligibility`, `CheckTuitionPayment`, Choice `IsStudentAllowed`.
- *Limitations:* There are no registration windows or academic holds.

**A3 – When is a prerequisite completed?**
- *Decision:* Only when the course has an academic-history record with `completionStatus = PASSED`. `FAILED` and `IN_PROGRESS` do not count. All prerequisites of a course are required (AND).
- *Reason:* This is the strict, common interpretation. A course in progress could still be failed.
- *Implementation:* `CheckCourseEligibility.evaluate` (reason `PREREQUISITE_NOT_MET`, with the missing courses in `detail`).
- *Limitations:* There are no co-requisites, minimum grades or "OR" prerequisites.

**A4 – Can a student register for a course they have already completed?**
- *Decision:* No. A course already `PASSED` is rejected with `ALREADY_COMPLETED`. A `FAILED` course may be taken again.
- *Reason:* This prevents wasting seats and credits, while still allowing repeats of failed courses.
- *Implementation:* `CheckCourseEligibility`.
- *Limitations:* Retaking a passed course to improve the grade is not supported.

**A5 – Can a student register for several sections of the same course?**
- *Decision:* No. Only one section per course per semester is allowed. A second section in the same request gets `DUPLICATE_COURSE_IN_REQUEST`. A course already enrolled through an earlier request gets `ALREADY_ENROLLED`.
- *Reason:* Two sections of one course are the same content and would waste a seat.
- *Implementation:* Checked in `ResolveConflictsAndCredits`, and **guaranteed by the data model**: the Enrollments key is `studentId` + `<semester>#<courseId>`, written with `attribute_not_exists`.
- *Limitations:* Changing section needs a drop operation, which is not implemented.

**A6 – Process the request as a single unit, or per course? (required README decision)**
- *Decision:* **Per course (partial approval).** Each course is approved or rejected independently. The request is `APPROVED` when every course is approved, `PARTIALLY_APPROVED` when some are, and `REJECTED` when none are. Request-level problems (invalid request, ineligible student, outstanding tuition) reject everything.
- *Reason:* The business rules say "reject the *affected* course" for prerequisites and capacity. A student should not lose a seat in course A because course B is full.
- *Implementation:* Map states plus `FinalizeRegistration.compute_outcome`. Each course result is stored as an `ITEM#…` record with its reason.
- *Limitations:* A student who wants all-or-nothing behaviour has to submit courses in separate requests.

**A7 – Timetable conflicts inside one request.**
- *Decision:* Request order is the student's priority. The first course in the list keeps its slot; a later course that overlaps it gets `TIME_CONFLICT` with the name of the conflicting course. Conflicts with existing enrolments are always rejected. Meetings conflict when they are on the same day and their times overlap; back-to-back meetings (one ends 11:50, the next starts 11:50) are allowed.
- *Reason:* The result is deterministic, easy to explain, and the student controls it.
- *Implementation:* `ResolveConflictsAndCredits` with `reglib.schedule`.
- *Limitations:* Courses that were already rejected (for example `SECTION_FULL`) do not block later courses.

**A8 – Courses that exceed the credit limit.**
- *Decision:* Courses are accepted in request order until the next course would exceed `maxCredits`. That course is rejected with `CREDIT_LIMIT_EXCEEDED`, and a later, smaller course may still fit. The limit covers credits already registered this term plus the new courses.
- *Reason:* The rule is predictable and respects the student's priority. A "best-fit" (knapsack) selection would be harder to explain and could surprise the student.
- *Implementation:* Planned in `ResolveConflictsAndCredits`, and **enforced atomically** by the `EnrollCourse` transaction condition `registeredCredits <= maxCredits − credits`.
- *Limitations:* A greedy choice may not use the credit limit fully.

**A9 – When is course capacity updated?**
- *Decision:* Only at enrolment, inside the same DynamoDB transaction that creates the enrolment. Capacity checks in the Map are a snapshot used for early, cheap rejection; the transaction condition is the authority.
- *Reason:* Rejected courses must never consume capacity. If capacity were reserved early, it would have to be released on every later rejection.
- *Implementation:* `EnrollCourse` (TransactWriteItems with three conditions).
- *Limitations:* A course can pass the snapshot check and still be rejected at commit time (reason `SECTION_FULL`, with detail "No seats left when the enrolment was committed").

**A10 – How are duplicate requests identified?**
- *Decision:* By `registrationId`. `ValidateRequest` claims it with a conditional put (new, or previously `FAILED`). A second upload with the same ID (re-upload, or a duplicate S3 or EventBridge delivery) ends at `DuplicateIgnored`, only increments `duplicateAttempts`, and the original result stays. A *new* registrationId requesting courses the student already holds is processed, and those courses are rejected with `ALREADY_ENROLLED`.
- *Reason:* Event delivery is at-least-once, so the workflow must be idempotent. The ID is the client's idempotency key.
- *Implementation:* Conditional put in `ValidateRequest` (condition: ID is new, OR status is `FAILED`, OR the record is already owned by **this** execution). The third case matters because Step Functions may retry `ValidateRequest` after its write succeeded but the invocation still failed (e.g. timeout); such a retry must not mistake its own claim for a duplicate. Other safeguards: enrolment key uniqueness; `ClientRequestToken` on the transaction (identical retries within 10 minutes are no-ops); `EnrollCourse` recognises its own earlier enrolment (same registrationId) as `APPROVED`. A record left in `PROCESSING` by an execution that was aborted, timed out or failed without reaching the Catch is taken over by the next upload: `ValidateRequest` checks the previous execution with `DescribeExecution` and re-claims only if it is no longer running (conditional on the old execution id, so only one upload can take it over).
- *Limitations:* Re-uploading with the same ID but *different* content is treated as a duplicate and ignored. If the previous execution's status cannot be read, the upload is treated as a duplicate (the safe choice).

**A11 – A permanent failure in the middle of processing.**
- *Decision:* The request is marked `FAILED` with `processedAt`, the error type and the message, and the execution ends in `RegistrationFailed`. One item per requested course is written: `APPROVED` if the course was already enrolled before the failure, otherwise `FAILED` with reason `PROCESSING_FAILED`. A failure before the file could be read (e.g. the object was deleted) is recorded as `FAILED-<file name>`. Uploading the same file again re-processes it, because a `FAILED` claim can be taken over. Enrolments already made by that registrationId are recognised and not repeated.
- *Reason:* An operator can fix the cause and retry safely.
- *Implementation:* Catch → `HandleFailure` (Finalize, mode `FAILED`) → Fail; claim condition `attribute_not_exists(pk) OR status = FAILED OR executionId = <this execution>`; idempotent enrolment.
- *Limitations:* Re-processing is manual (re-upload).

**A12 – Registration completed, but notification fails.**
- *Decision:* The registration stays as it is: no rollback and no repetition. `notificationStatus` is set to `FAILED` and the execution ends successfully in `RegistrationProcessedNotificationFailed`. The report counts notification failures.
- *Reason:* The enrolment is the business transaction; the message is secondary and can be re-sent.
- *Implementation:* Notification is the last step after Finalize; Catch → direct DynamoDB `updateItem`. The notification record is written with a condition, so retries never create two notifications.
- *Limitations:* There is no automatic re-send job (one could query `notificationStatus = FAILED`).

**A13 – Several students try to register for the same section at the same time.**
- *Decision:* The first transaction to commit wins. The others get `SECTION_FULL`. A `TransactionConflict` (two transactions on the same item at the same moment) is retried.
- *Reason:* Capacity must never be exceeded and must never be deducted twice.
- *Implementation:* Condition `enrolledCount < capacity`; `TransactionConflict` → `TransientError` → Retry (up to 6 attempts). Verified by test C1 and `tests/test_enrollment_consistency.py`.
- *Limitations:* No waiting list. Under extreme contention on one section, 6 attempts can be exhausted; that course is then reported as `SYSTEM_ERROR` (nothing was written) and can be re-requested.

**A19 – The same student submits several requests at the same time.**
- *Scenario:* A student uploads two files within seconds (double click, two devices). Each request checks timetable conflicts and credits against "the student's current enrolments", but neither request can see what the other is about to write. Without extra control, both can enrol courses that clash with each other (this was reproduced in a test: without the lock, 5 out of 5 runs enrolled the student in two overlapping courses).
- *Decision:* A student's requests for a semester are processed **one after another**. Different students are processed fully in parallel.
- *Reason:* Timetable conflicts involve several items (any two enrolments), so they cannot be expressed as one DynamoDB condition. Serialising per student makes every decision on the student's own data valid until it is written, and the lock only affects the (rare) case of one student with simultaneous requests.
- *Implementation:* `AcquireStudentLock` (conditional put of `Students(studentId, LOCK#semester)` with `lockedBy = execution ARN`) before any student data is read; a busy lock raises `StudentBusyError`, which the workflow retries with backoff for about 2 minutes. `FinalizeRegistration` releases it (normal and failure paths) with a condition on the owner, so an execution can never release someone else's lock. `EnrollCourse` checks in its transaction that the lock is still held. A lock left by an aborted or timed-out execution is taken over (checked with `DescribeExecution`), and every lock expires after 5 minutes (plus DynamoDB TTL clean-up). Tests: `test_concurrent_requests_of_one_student_cannot_create_a_timetable_clash` (two real threads), `test_request_waiting_too_long_for_the_lock_fails_cleanly`, `test_lock_*`.
- *Limitations:* If the first request runs longer than about 2 minutes, the waiting one ends as `FAILED` (`StudentBusyError`) and must be re-uploaded. If an execution stalls for more than 5 minutes its lock can be taken by another one; its enrolments are then refused (lock check in the transaction) and reported as `SYSTEM_ERROR`, never written without the lock.

**A20 – Data that changes while a request is being processed (check-then-act).**
- *Scenario:* Eligibility, tuition, prerequisites and capacity are read early in the workflow and the enrolment is written seconds later. In between, a registrar may suspend the student, a tuition debt may be added, a grade may be corrected or the last seat may be taken.
- *Decision:* Every rule that decides an enrolment and can change independently is checked **again, atomically, at the moment of writing**. The early checks remain, because they give fast, specific rejections and avoid useless work.
- *Reason:* A decision based on a value read earlier is only safe if the write is conditional on that value still being true (the same principle as `SELECT … FOR UPDATE` in a relational database).
- *Implementation:* The `EnrollCourse` transaction contains, besides its three conditional writes, `ConditionCheck`s that the PROFILE is still `ACTIVE` / `PAID` / zero balance (else `ELIGIBILITY_CHANGED`), that each prerequisite is still `PASSED` (else `PREREQUISITE_NOT_MET`), and that the lock is still held. Tests: `test_student_suspended_after_the_check_is_not_enrolled`, `test_tuition_debt_added_after_the_check_is_not_enrolled`, `test_prerequisite_changed_after_the_check_is_not_enrolled`, `test_enrolment_without_the_lock_is_refused`.
- *Limitations:* Changes to course data itself (credits, timetable of a section) during a request are not re-checked; these are administrative changes made outside the registration period.

**A14 – Reporting period and semester.**
- *Decision:* Each report is a **cumulative snapshot of the active semester** (from the start of the registration period up to generation time). The semester comes from the scheduler input (`ActiveSemester` parameter, default `2026-FALL`). Occupancy is the current state of each section. Requests that could not be attributed to that semester (invalid or unreadable semester) are not counted.
- *Reason:* Administrators care about "where are we now" during registration. Cumulative numbers do not depend on the timing of the scheduler.
- *Implementation:* `GenerateRegistrationReport` with the two sparse GSIs; a new file per run plus `latest.json`.
- *Limitations:* There are no per-interval deltas (they can be computed by comparing two reports).

**A15 – No requests processed in the reporting period.**
- *Scenario:* The scheduler can run before any registration has been submitted, or during a quiet period.
- *Decision:* A report is still generated, with zero counts, the current occupancy and a `note` saying that no requests have been processed.
- *Reason:* A missing report would look like a system failure.
- *Implementation:* `publish` in `GenerateRegistrationReport`.
- *Limitations:* A run every 5 minutes produces many almost identical files during quiet periods. Old reports are not deleted automatically (an S3 lifecycle rule could expire them).

**A16 – Maximum number of courses per request.**
- *Scenario:* The assignment does not limit how many courses a request may contain.
- *Decision:* At most 10 courses per request. Larger requests are rejected as `INVALID_REQUEST`.
- *Reason:* No realistic semester load exceeds 10 courses, and the limit bounds the Map size, the state size and the cost of a single execution.
- *Implementation:* `MAX_COURSES_PER_REQUEST` in `ValidateRequest`; the `CheckCourses` Map runs at most 10 iterations at once.
- *Limitations:* A student who needs more courses must use two requests.

**A17 – Which reason is reported when a course fails several checks.**
- *Scenario:* One course can fail several rules at the same time (for example a full section whose prerequisite is also missing).
- *Decision:* Only the first failing check is reported, in this order: course exists → not already completed → section offered → prerequisites → capacity; then (request-wide) already enrolled → duplicate course → timetable → credit limit.
- *Reason:* One clear, actionable reason per course. The order goes from the most basic problem to the most situational one.
- *Implementation:* `CheckCourseEligibility.evaluate`, `ResolveConflictsAndCredits.resolve`.
- *Limitations:* The student sees only one reason, even when there are several.

**A18 – Simulating failures for testing.**
- *Scenario:* The tests need repeatable temporary and permanent failures (T9, T10) and a notification failure, but real failures cannot be produced on demand.
- *Decision:* An optional `simulateFailure` field (`TRANSIENT`, `PERMANENT`, `NOTIFICATION`) that only works when the stack parameter `AllowFailureSimulation=true`.
- *Reason:* The real Retry and Catch paths of the workflow can be shown, not a mock of them. The hook can be switched off in production.
- *Implementation:* `CheckStudentEligibility` raises `TransientError` while `$$.State.RetryCount < 2`; `CheckTuitionPayment` raises `PermanentError`; `SendStudentNotification` raises `PermanentError`.
- *Limitations:* Test-only code is present in the production functions; it does nothing unless the parameter is `true`.

**Rejection reason codes (reference):** `INVALID_REQUEST`, `STUDENT_NOT_FOUND`, `STUDENT_NOT_ACTIVE`, `OUTSTANDING_TUITION`, `COURSE_NOT_FOUND`, `SECTION_NOT_FOUND`, `ALREADY_COMPLETED`, `PREREQUISITE_NOT_MET`, `SECTION_FULL`, `ALREADY_ENROLLED`, `DUPLICATE_COURSE_IN_REQUEST`, `TIME_CONFLICT`, `CREDIT_LIMIT_EXCEEDED`, `ELIGIBILITY_CHANGED` (student status or tuition changed before the commit), `REGISTRATION_NOT_OPEN`, `SYSTEM_ERROR` (one enrolment failed technically), `PROCESSING_FAILED` (the whole request failed technically).

### Concurrency control

Every place where the system decides on data read earlier, and how that decision is protected:

| Race (check-then-act) | Protection | Atomic? | Test |
|---|---|---|---|
| Two students take the last seat | `enrolledCount < capacity` condition in the enrolment transaction | yes (DynamoDB transaction) | C1, `test_last_seat_goes_to_exactly_one_student` |
| Seat counted but enrolment not written (or the reverse) | Enrolment put and counter update in the same transaction | yes | `test_duplicate_enrolment_does_not_consume_capacity` |
| Same student enrolled twice in a course (two requests, two sections) | Enrolment key `studentId` + `semester#courseId` with `attribute_not_exists` | yes | T11b, `test_duplicate_enrolment_does_not_consume_capacity` |
| Two requests together exceed the credit limit | `registeredCredits <= max − credits` condition | yes | `test_two_requests_cannot_exceed_credit_limit_together` |
| Two requests of one student create a timetable clash | Per-student lock (A19) + lock check in the transaction | serialised | `test_concurrent_requests_of_one_student_cannot_create_a_timetable_clash` |
| Student suspended / tuition debt / grade corrected after the check | `ConditionCheck`s in the enrolment transaction (A20) | yes | `test_student_suspended_…`, `test_tuition_debt_…`, `test_prerequisite_changed_…` |
| Same file / event delivered twice | Conditional claim of the registrationId | yes | T11a, `test_other_execution_while_first_is_running_is_a_duplicate` |
| Step Functions retries `ValidateRequest` after its write | Claim condition accepts the same execution id | yes | `test_retry_of_same_execution_is_not_a_duplicate` |
| Execution died while holding the claim or the lock | Takeover only if `DescribeExecution` says it is no longer running, with a condition on the old owner | yes | `test_stale_processing_claim_is_taken_over`, `test_lock_of_dead_execution_is_taken` |
| A late execution overwrites a result it no longer owns | `FinalizeRegistration` writes only as owner; META update conditioned on `executionId` | yes | `test_finalize_does_not_overwrite_a_registration_it_does_not_own` |
| `EnrollCourse` retried after its transaction committed | `ClientRequestToken` + recognition of its own enrolment | yes | `test_retry_of_same_registration_is_idempotent` |
| Two transactions touch the same item at the same moment | `TransactionConflict` → `TransientError` → Retry with jitter | retried | – |
| Notification sent twice on retry | Conditional put of the `NOTIFICATION` item | yes | – |
| Report reads while registrations are written | Not protected: the report is an operational snapshot (GSIs are eventually consistent; numbers may lag by a second) | no (by design) | – |

### Input validation

| Input | Validated by | Rules |
|---|---|---|
| Registration file | `ValidateRequest` | size ≤ 64 KB; UTF-8 JSON (BOM accepted); object; field formats and types (A1); 1–10 courses; `simulateFailure` value; semester must be the open one |
| S3 key in the event | `ValidateRequest` | used as delivered, falls back to the URL-decoded key; one `GetObject` call so size, ETag and content belong to the same object version |
| Data referenced by the request | Lambda checks against DynamoDB | student exists, course exists, section offered in the semester (`*_NOT_FOUND`) |
| Values between workflow steps | Step Functions paths + re-checks in the transaction | nothing trusted from an earlier step decides an enrolment without an atomic condition (A20) |
| Scheduler input | `GenerateRegistrationReport` | semester format and action name; invalid → `PermanentError` → `ReportFailed` |
| Seed data | `scripts/seed_data.py` (`validate_seed`) | unique ids; known status values; positive credits and limits; capacity ≥ 0; valid meeting times (`start < end`); known prerequisites; tuition status consistent with balance; seeded enrolments within capacity and one per course — nothing is written if any rule fails |

## 6. Error handling and monitoring

| Failure | Where | Handling | Visible in |
|---|---|---|---|
| Throttling, timeouts, transaction conflicts, Lambda service errors | any Lambda task | Retry with exponential backoff and jitter | Execution graph (task shows retries), `LambdaFunctionFailed` events, Lambda logs `aws_client_error` |
| Temporary failure (T9) | `CheckStudentEligibility` fails twice | Retried, third attempt succeeds | Execution event history: 2 × `LambdaFunctionFailed` (`TransientError`) then success |
| Permanent failure (T10) | `CheckTuitionPayment` raises `PermanentError` | No retry → Parallel Catch → `HandleFailure` (status `FAILED`, `processedAt`, one `PROCESSING_FAILED` item per course) → `RegistrationFailed` | Execution status *Failed*; error `PermanentError` and the failing state are highlighted in the graph; `errorType` / `errorMessage` stored on the request |
| `ValidateRequest` retried after its claim was written | `ValidateRequest` | The retry recognises its own claim (same execution id) and continues normally | Events tab shows the retry; the request is processed once |
| File cannot be read | `ValidateRequest` (S3 `NoSuchKey` / `AccessDenied`) | `PermanentError` → `HandleFailure` records `FAILED-<file name>` → Fail | Registrations item `FAILED-…` with `s3Key` and the error |
| Execution aborted or timed out (no Catch) | – | Request stays `PROCESSING`; the next upload of the same file takes it over after checking that the old execution is no longer running | `takenOverFrom` on the request |
| Another request of the same student is running | `AcquireStudentLock` | `StudentBusyError` → Retry with backoff (≈ 2 min); then `HandleFailure` → `FAILED` | Events tab: `StudentBusyError` retries; Lambda log `student_busy` |
| Lock lost (execution stalled > 5 min) | `EnrollCourse` | Lock check fails → `PermanentError` → that course `SYSTEM_ERROR`, nothing written | Lambda log `enrollment_transaction_cancelled` with `LOCK` |
| One enrolment fails technically | `EnrollCourse` | Inner Catch → that course `REJECTED/SYSTEM_ERROR`, other courses continue | Map iteration in the console |
| Notification failure (N1) | `SendNotification` | Catch → `MarkNotificationFailed` → Succeed | `notificationStatus = FAILED`, report counter |
| Workflow cannot be started | EventBridge target | 5 retries within 1 h → SQS DLQ | DLQ messages, rule metrics `FailedInvocations` |

**How to find the failing step:** open the execution in the Step Functions console. The failed or caught state is red in the *Graph view*, and the *Events* tab shows the error name, cause and every retry. The workflow logs (`/aws/vendedlogs/states/<stack>-registration`) contain the same at level `ALL`. Each Lambda writes JSON log lines with `registrationId`. A CloudWatch Logs Insights query over all functions:

```
fields @timestamp, function, event, registrationId, errorType, message
| filter registrationId = "REG-10001"
| sort @timestamp asc
```

Useful CloudWatch metrics: `ExecutionsFailed`, `ExecutionsSucceeded`, `ExecutionThrottled` (Step Functions), and `Errors`, `Throttles`, `Duration` (Lambda).

## 7. Deployment and configuration

### Prerequisites
- An AWS account and the AWS CLI configured (`aws configure`). **Never commit credentials**; they are read from your local profile.
- AWS SAM CLI ≥ 1.100 and Python 3.12 (used by `sam build`).
- For the scripts and tests: `pip install -r requirements-dev.txt`.

### Deploy
```bash
sam build
sam deploy --guided        # first time: stack name e.g. course-reg (lowercase!), region e.g. eu-central-1
# later deployments: sam build && sam deploy
```

Parameters (defaults are in `samconfig.toml`):

| Parameter | Default | Meaning |
|---|---|---|
| `ActiveSemester` | `2026-FALL` | Semester summarised by the scheduled report |
| `ReportScheduleExpression` | `rate(5 minutes)` | Demo value; use `rate(1 hour)` or a cron in production |
| `ReportScheduleState` | `ENABLED` | Set `DISABLED` after the demo |
| `AllowFailureSimulation` | `true` | Enables the T9/T10/N1 test hook |
| `LogRetentionDays` | `14` | Retention of all Lambda and workflow log groups |

The stack name is used in the bucket names (`<stack>-incoming-<account>-<region>`), so it must be lowercase and short (at most about 15 characters, e.g. `course-reg`); otherwise the bucket name exceeds S3's 63-character limit and the deployment fails.

All Lambda and workflow log groups are created by the stack with a retention of `LogRetentionDays` (default 14 days) and are deleted with the stack. Deploy into a fresh stack: if log groups with the same names already exist (from functions that ran before), CloudFormation cannot create them; delete the old groups first.

### Load the test data
```bash
python scripts/seed_data.py --stack-name course-reg            # first load
python scripts/seed_data.py --stack-name course-reg --reset    # wipe all 5 tables and reload
```

### Submit a registration
```powershell
# Windows PowerShell
.\scripts\upload.ps1 -Stack course-reg -Files test-data\T01-valid-registration.json
# two files at the same time (race scenarios C1 / C2)
.\scripts\upload.ps1 -Stack course-reg -Files test-data\C2a-same-student-race.json,test-data\C2b-same-student-race.json
```
```bash
# Linux / macOS / Git Bash
./scripts/upload.sh course-reg test-data/T01-valid-registration.json
# or: aws s3 cp test-data/T01-valid-registration.json s3://<IncomingBucketName>/incoming/T01.json
```
Then watch *Step Functions → CourseRegistrationWorkflow → Executions*.

### Run all test scenarios on AWS and record the actual results
```bash
python scripts/seed_data.py --stack-name course-reg --reset
python scripts/run_scenarios.py --stack-name course-reg --wait-report
# writes docs/test-results-aws.md
```

### Local tests (no AWS account needed)
```bash
pip install -r requirements-dev.txt
pytest -q                                   # unit + consistency + end-to-end
WRITE_RESULTS=1 pytest tests/test_local_scenarios.py   # regenerates docs/test-results-local.md
```

The end-to-end test runs the **real ASL files** through a small interpreter (`tests/asl_interpreter.py`) against DynamoDB and S3 mocked with `moto`. It checks the wiring and the business logic. The AWS run remains the authoritative test.

### Clean up (avoid charges)
```powershell
.\scripts\cleanup.ps1 -Stack course-reg   # Windows: empties both buckets and deletes the stack (incl. scheduler)
```
```bash
./scripts/cleanup.sh course-reg          # Linux / macOS / Git Bash
```

If you want to keep the stack but stop the scheduled runs: `sam deploy --parameter-overrides ReportScheduleState=DISABLED`.

## 8. Test scenarios and results

Test inputs are in [`test-data/`](test-data). The expected results are machine-readable in [`test-data/scenarios.json`](test-data/scenarios.json). Run on freshly seeded data in the order below (T07b and T11 depend on T01).

| Test | Input file | Student / data | Expected result |
|---|---|---|---|
| T1 | `T01-valid-registration.json` | STU-101, passed SE1101 + SE2001; SE4458-01 (Mon), SE3355-02 (Tue), SE4402-01 (Wed) = 10 cr | `APPROVED`, 3 enrolments |
| T2 | `T02a-inactive-student.json` | STU-102 is `SUSPENDED` | `REJECTED` – `STUDENT_NOT_ACTIVE` |
| T2 | `T02b-unknown-student.json` | STU-999 does not exist | `REJECTED` – `STUDENT_NOT_FOUND` |
| T2 | `T02c-invalid-request.json` | bad semester, empty course list | `REJECTED` – `INVALID_REQUEST` |
| T2 | `T02d-malformed-json.json` | truncated JSON | `REJECTED` – `INVALID_REQUEST` (id `INVALID-<file name>-<etag prefix>`) |
| T2 | `T02e-registration-not-open.json` | well-formed request for 2027-SPRING | `REJECTED` – `REGISTRATION_NOT_OPEN` |
| T3 | `T03-outstanding-tuition.json` | STU-103 owes 12,500 | `REJECTED` – `OUTSTANDING_TUITION` |
| T4 | `T04-prerequisite-not-met.json` | STU-104 failed SE2001 | SE4402 `PREREQUISITE_NOT_MET`, MATH2001 approved → `PARTIALLY_APPROVED` |
| T5 | `T05-section-full.json` | SE4499-01 capacity 2, 2 seeded enrolments | SE4499 `SECTION_FULL`, MATH2001 approved → `PARTIALLY_APPROVED` |
| T6 | `T06-multiple-courses.json` | 6 courses, every course evaluated | 2 approved; `PREREQUISITE_NOT_MET`, `SECTION_FULL`, `ALREADY_COMPLETED`, `COURSE_NOT_FOUND` |
| T7 | `T07a-timetable-conflict-in-request.json` | SE4458-01 Mon 09:00–11:50 vs SE3301-01 Mon 10:00–12:50 | SE3301 `TIME_CONFLICT` → `PARTIALLY_APPROVED` |
| T7 | `T07b-timetable-conflict-with-enrolment.json` | STU-101 (after T1) requests SE3301-01 | `REJECTED` – `TIME_CONFLICT` with enrolled SE4458-01 |
| T8 | `T08-credit-limit-exceeded.json` | STU-108 limit 10; 4+3+3+3 credits | MATH2001 `CREDIT_LIMIT_EXCEEDED` → `PARTIALLY_APPROVED` (10 cr) |
| T9 | `T09-temporary-failure.json` | `simulateFailure: TRANSIENT` | 2 retries of CheckStudentEligibility, then `APPROVED` |
| T10 | `T10-permanent-failure.json` | `simulateFailure: PERMANENT` | Execution *Failed* (`PermanentError`), request `FAILED` with `processedAt`, SE3355-02 item `PROCESSING_FAILED`, nothing enrolled |
| T11 | `T11a-duplicate-same-registration-id.json` | REG-1001 uploaded again | Ends in `DuplicateIgnored`; still `APPROVED`, `duplicateAttempts = 1`, counts unchanged |
| T11 | `T11b-duplicate-courses-new-id.json` | REG-1002, same courses as T1 | `REJECTED` – `ALREADY_ENROLLED` ×3, counts unchanged |
| T12 | (after T1) | section counters and STU-101 term credits | SE4458-01, SE3355-02, SE4402-01 `enrolledCount` +1 each; STU-101 `registeredCredits = 10` |
| T13 | scheduler | – | New report in `reports/2026-FALL/` without manual action |
| N1 | `N1-notification-failure.json` | `simulateFailure: NOTIFICATION` | `APPROVED`, `notificationStatus = FAILED`, execution succeeds |
| V1 | `V1-utf8-bom-file.json` | file saved with a UTF-8 byte-order mark | accepted and `APPROVED` |
| C1 | `C1a/C1b-last-seat-race.json` | SE4470-01 capacity 1, uploaded together | One `APPROVED`, the other `SECTION_FULL`; `enrolledCount = 1` |
| C2 | `C2a/C2b-same-student-race.json` | STU-114 requests SE4458-01 (Mon 09:00–11:50) and SE3301-01 (Mon 10:00–12:50) in two files uploaded together | The second execution waits for the lock (`StudentBusyError` retries); one course `APPROVED`, the other `TIME_CONFLICT`; never both |

### Actual results

**AWS run (authoritative):** stack `course-reg` in eu-central-1, run on 27 December 2026 with `scripts/run_scenarios.py` on freshly seeded data. **All 23 scenarios and the 4 derived checks passed.** The full table, with the Step Functions execution name of every run, is in [`docs/test-results-aws.md`](docs/test-results-aws.md).

| Test | Actual result on AWS |
|---|---|
| T1 | `APPROVED`, 3 enrolments; execution ended in `RegistrationProcessed` (24 state transitions) |
| T2 | `STUDENT_NOT_ACTIVE`, `STUDENT_NOT_FOUND`, `INVALID_REQUEST` (T02c, T02d) and `REGISTRATION_NOT_OPEN` (T02e), all `REJECTED` |
| T3 | `REJECTED` – `OUTSTANDING_TUITION` |
| T4 | `PARTIALLY_APPROVED` – SE4402 `PREREQUISITE_NOT_MET`, MATH2001 approved |
| T5 | `PARTIALLY_APPROVED` – SE4499 `SECTION_FULL`, MATH2001 approved |
| T6 | `PARTIALLY_APPROVED` – 2 approved; `PREREQUISITE_NOT_MET`, `SECTION_FULL`, `ALREADY_COMPLETED`, `COURSE_NOT_FOUND` |
| T7 | in-request clash → SE3301 `TIME_CONFLICT`; clash with existing enrolment → `TIME_CONFLICT` |
| T8 | `PARTIALLY_APPROVED` – MATH2001 `CREDIT_LIMIT_EXCEEDED`, 10 credits registered |
| T9 | 2 failed Lambda attempts (`TransientError`) retried, then `APPROVED` |
| T10 | execution `FAILED` (`PermanentError`), request `FAILED`, SE3355-02 `PROCESSING_FAILED`, nothing enrolled |
| T11 | re-upload of REG-1001 ended in `DuplicateIgnored`; REG-1002 → `ALREADY_ENROLLED` ×3, counters unchanged |
| T12 | `enrolledCount` of SE4458-01, SE3355-02 and SE4402-01 went 0 → 1; STU-101 `registeredCredits` = 10 |
| T13 | report written by the scheduler without manual action: `reports/2026-FALL/registration-summary-20261227T105339Z.json` – 18 processed, 6 approved, 5 partially approved, 7 rejected, 1 failed, 1 duplicate ignored, 1 notification failure |
| N1 | `APPROVED`, `notificationStatus = FAILED`, execution ended in `RegistrationProcessedNotificationFailed` |
| V1 | BOM file accepted, `APPROVED` |
| C1 | uploaded together: one request `APPROVED`, the other `SECTION_FULL` |
| C2 | uploaded together: SE4458-01 `APPROVED`, the clashing SE3301-01 `TIME_CONFLICT` — never both |

**Local run:** the same scenarios also pass locally (real ASL definitions, mocked AWS), see [`docs/test-results-local.md`](docs/test-results-local.md). `tests/test_concurrency_and_validation.py` covers every row of the [concurrency table](#concurrency-control), including two truly concurrent requests of one student (two threads), and the input-validation rules. Additional regression tests in `tests/test_claims_and_failures.py` cover a retried `ValidateRequest`, takeover of a stale claim, an unreadable file, the persistence of failed requests, and re-processing a failed request.

Console screenshots from the AWS run are in [`docs/screenshots/`](docs/screenshots/):

| File | Shows |
|---|---|
| `T01-graph.png` | T01 – happy path through every state, ends in `RegistrationProcessed` |
| `T09-graph.png`, `T09-events.png` | T09 – `CheckStudentEligibility` fails twice with `TransientError`, succeeds on the 3rd attempt (backoff ≈ 1 s → 3 s) |
| `T10-overview.png`, `T10-graph.png` | T10 – `PermanentError` caught in `StudentChecks`, recorded by `HandleFailure`, execution ends in `RegistrationFailed` (12 state transitions) |
| `C2b-graph.png`, `C2b-output.png` | C2b – second request of the same student: `EnrollCourses` skipped, SE3301-01 `REJECTED` with `TIME_CONFLICT` against the SE4458-01 enrolment of C2a |
| `S3-reports.png` | report objects written by the scheduler every 5 minutes, plus `latest.json` |
| `S3-report-content.png` | content of the latest report (T13) |
| `DynamoDB-courses.png` | `course-reg-Courses` items: `COURSE`, `PREREQ#…` and `SECTION#…` with `capacity` / `enrolledCount` matching the report |
| `Billing-bills.png` | *Billing → Bills*, December 2026: estimated total USD 0.00 |

## 9. Architecture and scalability questions

### Q1 – Workflow selection: why Standard?

- **Volume:** registration is bursty but small in absolute terms. 50,000 requests in a registration week is a low volume for Step Functions.
- **Duration:** one registration takes a few seconds, or up to about 30 s with retry backoff. Both types allow this (Express has a 5-minute limit).
- **Cost:** a 3-course registration makes 24 state transitions (measured on AWS, see §10). At the Standard price of $0.025 per 1,000 transitions, that is about $0.0006 per request, or about $31.5 for 50,000 requests. Express would cost about $0.21 for the same 50,000 requests; the difference (≈ $31 per registration period) is the price we pay for exactly-once execution and the 90-day visual history.
- **Reliability (deciding factor):** Standard has **exactly-once** execution semantics. Express started asynchronously (as EventBridge does) is **at-least-once**, so the same registration could run twice concurrently. Our idempotency would contain that, but Standard avoids it. Standard also keeps a full, visual **execution history for 90 days** with every retry and error. The assignment requires showing which step failed and how it was handled; with Express, that history exists only in CloudWatch Logs. For a business transaction that changes a student's record, auditability matters more than cost.
- **When Express would win:** much higher sustained throughput (Express state transitions have no token-bucket throttle), or very short, purely read-only flows.

### Q2 – Database selection: why DynamoDB, and how does it handle more concurrent Lambda invocations?

- **Serverless fit:** no VPC, no connection management. Every Lambda call is an independent HTTPS request, so 1,000 concurrent functions do not exhaust a connection pool. With RDS we would need a VPC, RDS Proxy and an always-running instance.
- **Atomic business rules:** conditional writes and `TransactWriteItems` implement "seat available", "not already enrolled" and "within credit limit" as one atomic operation (§4, A9, A13). In SQL this needs row locks or `SELECT … FOR UPDATE`.
- **Access patterns are known and key-based** (§4). No ad-hoc joins are needed. The report uses two sparse GSIs.
- **Concurrency:** on-demand mode scales automatically; it serves up to double the previous peak immediately and adapts beyond that. The real limit is **hot items**: a popular section item is written by every student who gets a seat. A single partition supports about 1,000 writes/s, and simultaneous transactions on one item cause `TransactionConflict`, which our Retry with jitter absorbs. Because a section has only tens of seats, successful writes per section are naturally bounded. For a known peak, warm throughput can be pre-provisioned.
- **Trade-off:** reporting and ad-hoc analysis are weaker than in SQL. For heavy analytics, DynamoDB could be exported to S3 and queried with Athena.

### Q3 – Parallel processing: what runs in parallel and what must be sequential?

| Step | Parallel / sequential | Why |
|---|---|---|
| `ValidateRequest` | first, sequential | Everything needs a valid, parsed request. The idempotency claim must happen before any side effect. |
| `AcquireStudentLock` | sequential, before any student data is read | Everything read afterwards about the student must stay valid until the enrolments are written (A19). |
| Eligibility ‖ Tuition ‖ Load context | **Parallel** | Independent reads of different items. None needs another's result. |
| Student gate → course checks | sequential | Course checks for an ineligible student are wasted work. (Running them speculatively in parallel would save latency at extra cost; we chose cheaper and simpler.) |
| `CheckCourseEligibility` per course | **Map, parallel (≤10)** | Each course's existence, completion, prerequisites and capacity depend only on that course and the passed-course list. |
| `ResolveConflictsAndCredits` | sequential, after **all** course checks | Timetable, duplicate and credit decisions compare courses with each other in priority order. It needs the full set of results. |
| `EnrollCourse` per course | **Map, concurrency 1** | Each enrolment updates the same student TERM item. In parallel they would conflict, and the credit priority (request order) would be lost. Different students still enrol in parallel in separate executions. |
| Finalize → Notify | sequential | The notification must describe the persisted final result. Notification failure must not affect it. The lock is released in Finalize, so a waiting request of the same student does not wait for the notification. |
| Report: registration stats ‖ section stats | **Parallel** | Independent reads. Publishing waits for both. |

### Q4 – Scalability: 50,000 requests in ten minutes

That is about 83 requests/s on average, with a much higher first-minute spike.

| Layer | Behaviour / bottleneck |
|---|---|
| S3 and EventBridge | Absorb this easily (thousands of PUTs/s per prefix; EventBridge scales). |
| **Step Functions StartExecution** | Standard default (soft) quota: bucket 1,300 / refill 300/s in us-east-1, us-west-2 and eu-west-1; **800 / 150/s in other regions such as eu-central-1**. A spike above that throttles. EventBridge retries, but with our policy (5 retries / 1 h) some events would end in the DLQ. |
| **Step Functions state transitions** | 24 transitions (measured, §10.2) × 83/s ≈ 2,000/s. The Standard default is **5,000/s** in the three large regions but only **800/s elsewhere**, so in eu-central-1 executions would be throttled (`ExecutionThrottled`) and slow down. |
| Lambda | About 10 invocations per request, with several running concurrently. Around 83/s × ~3 s × ~3 parallel ≈ 750 concurrent executions, close to the default account limit of 1,000. Throttles are retried, but they add latency and can cascade. |
| DynamoDB | Popular sections and TERM items become hot; `TransactionConflict` retries rise. Capacity per section is small, so most of the load is quick rejections. |
| Notification / downstream | A real email provider would rate-limit. |

**How Amazon SQS improves this:**
1. Put an **SQS queue between EventBridge and Step Functions** (S3 → EventBridge → SQS → consumer, for example EventBridge Pipes or a Lambda with reserved concurrency that starts executions). The queue durably buffers the spike (up to 14 days), and the consumer starts executions at a controlled rate below the StartExecution and state-transition quotas. Nothing is lost or sent to the DLQ because of throttling, and the queue gets its own DLQ and redrive.
2. Use an **SQS FIFO queue with `MessageGroupId = studentId`**. Requests from the same student are then delivered one at a time, while different students are still processed in parallel. Our per-student lock already guarantees correctness; the FIFO queue would additionally remove the waiting/retrying (and the `StudentBusyError` failure after ≈ 2 minutes) for students who submit several requests.
3. Decouple **notifications** through their own queue so a slow provider never holds up registrations.
4. Combine this with quota increases (state transitions, StartExecution, Lambda concurrency), and possibly an Express child workflow for the read-only checks.

### Q5 – Data consistency and reliability

**Two students, last seat.** Both executions may pass `CheckCourseEligibility` (it reads a snapshot showing 1 free seat). Each then runs `EnrollCourse`, whose transaction contains `enrolledCount < capacity`. DynamoDB serialises the two transactions on that item: the first commits (count 0 → 1), and the second fails its condition (or gets `TransactionConflict`, retries, and then fails the condition). It is reported as `SECTION_FULL`. Because the enrolment put and the counter update are in the same transaction, the losing student gets no enrolment and no capacity is consumed. This is shown by scenario **C1** and by `tests/test_enrollment_consistency.py::test_last_seat_goes_to_exactly_one_student`.

**One student, two requests that together exceed the credit limit.** Both executions may plan their courses against the same stored `registeredCredits`. The enrolment transaction adds the credits with the condition `registeredCredits <= maxCredits − credits`, which DynamoDB evaluates atomically. Courses are therefore committed in commit order until the limit is reached, and the remaining ones are rejected with `CREDIT_LIMIT_EXCEEDED`. The total can never exceed the limit (`test_two_requests_cannot_exceed_credit_limit_together`).

**One student, two requests at the same time (timetable).** A timetable clash involves two different enrolment items, so it cannot be one DynamoDB condition. The per-student lock (A19) makes the second request wait until the first one has written its enrolments and released the lock; it then loads the new enrolments and rejects the clashing course with `TIME_CONFLICT`. We verified that this protection is necessary: with the lock disabled, the two-thread test enrolled the student in both overlapping courses in 5 out of 5 runs; with the lock, exactly one is enrolled every time.

**Data changed by someone else in the meantime.** Eligibility, tuition, prerequisites and the lock are re-checked inside the enrolment transaction (A20), so no enrolment is based on stale data. A full list of races and their protection is in [Concurrency control](#concurrency-control).

## 10. Cost analysis

All prices are AWS list prices for **US East (N. Virginia)**, checked in December 2026. The stack is deployed in eu-central-1, where some prices are slightly higher; the order of magnitude does not change. The numbers below are produced by [`scripts/estimate_cost.py`](scripts/estimate_cost.py), so every figure can be recomputed with other assumptions (`--registrations`, `--courses`, `--report-minutes`, `--days`).

### 10.1 Pricing model of the services used

| Service | Billed by | Always-free amount per month | Price beyond that | What drives it in this project |
|---|---|---|---|---|
| Step Functions (Standard) | state transitions (**every retry counts as one more**) | 4,000 transitions | $0.025 per 1,000 | number of states per execution × executions |
| Lambda (arm64, 256 MB) | requests + GB-seconds | 1 M requests, 400,000 GB-s | $0.20 per 1 M requests; $0.0000133334 per GB-s | 8 + n + a invocations per registration |
| DynamoDB (on-demand) | write / read request units (a transactional write or condition check counts **double**) | 25 GB storage | $0.625 per 1 M WRU; $0.125 per 1 M RRU | the enrolment transaction (≈ 12 WRU per approved course) |
| CloudWatch Logs | GB ingested | 5 GB (ingestion, storage, Insights scans) | $0.50 per GB | workflow logs at level `ALL` + Lambda JSON logs |
| X-Ray | traces recorded | 100,000 traces | $5 per 1 M | one trace per registration |
| S3 (Standard) | requests + GB-month | – | $0.005 per 1,000 PUT; $0.0004 per 1,000 GET | 1 upload + 1 read per registration; 2 PUTs per report |
| EventBridge (rule) | events | events from AWS services are not charged | – | S3 "Object Created" events |
| EventBridge Scheduler | invocations | 14 M invocations | $1.00 per 1 M | one invocation per report run |
| SQS (dead-letter queue) | requests | 1 M requests | – | only failed event deliveries |

### 10.2 Unit cost of one registration (measured)

The execution details page of the deployed workflow shows the number of state transitions of every run: the 3-course registration T01 took **24**, the permanently failing T10 took 12. Together with running every test scenario through the ASL definitions locally, this gives the formula below (n = requested courses, a = approved courses):

| Metric | Formula | 3 courses, all approved |
|---|---|---|
| Step Functions state transitions | 18 + n + a | **24** |
| Lambda invocations | 8 + n + a | 14 |
| DynamoDB write request units (estimate) | ≈ 10 + 12·a | ≈ 46 |
| DynamoDB read request units (estimate) | ≈ 10 | ≈ 10 |

Cost of one 3-course registration ≈ **$0.0006 (Step Functions) + $0.00003 (DynamoDB) + < $0.00001 (Lambda, S3)** ≈ **$0.0006**. More than 90 % of it is Step Functions. Extra transitions come only from retries: a temporary failure adds one transition per retry, and a request that waits for a student's lock adds up to 8.

A reporting run costs 6 transitions and 3 Lambda invocations.

### 10.3 Scenarios

| Scenario | Usage | Estimated cost |
|---|---|---|
| **A. Development + demo day** — all 23 test scenarios, scheduler every 5 min for one day | ≈ 2,250 transitions, ≈ 1,100 Lambda calls | **≈ $0.01** (inside the always-free amounts) |
| **B. Stack forgotten for a month** — scheduler every 5 min, no registrations | 8,640 report runs = 51,840 transitions | **≈ $1.34 per month** (≈ $1.20 of it Step Functions) |
| **C. One registration period** — 50,000 requests × 3 courses, hourly report for 30 days, 5 % retries | 1.26 M transitions, 0.74 M Lambda calls, 2.3 M WRU, 1.8 GB logs | **≈ $33** (Step Functions $31.5, DynamoDB $1.5, S3 $0.3; Lambda, logs and X-Ray inside the free amounts) |
| C with the report every 5 min instead of hourly | + 8,640 runs | ≈ $35 |
| 50,000 requests arriving within 10 minutes (§9 Q4) | same volume as C | **same cost as C** — serverless cost depends on volume, not on how fast it arrives. An SQS buffer would add 3 requests per message (150,000), still inside the 1 M free requests. |

The only thing that costs money when nobody uses the system is the **scheduled report** (scenario B): the 4,000 free transitions are used up after about 2 days of 5-minute runs. That is why the schedule is a parameter (`ReportScheduleExpression`, `ReportScheduleState`) and is meant to be hourly or disabled outside the demo.

### 10.4 Cost-related design decisions

| Decision | Cost effect | Why we accept or chose it |
|---|---|---|
| **Standard** instead of Express for the registration workflow | ≈ $31.5 vs ≈ $0.21 per 50,000 registrations | Exactly-once execution, 90-day visual history for auditing and for showing failed steps (§9 Q1). For a few registration periods a year the difference is small. |
| Express for the reporting workflow? | would save ≈ $1.20 / month in scenario B | Kept Standard for one consistent monitoring experience; the cost is controlled by the schedule instead. |
| DynamoDB **on-demand** instead of provisioned | pay per request, $0 when idle | Registration is bursty (busy a few weeks per semester, idle otherwise); provisioned capacity would be paid for idle hours. |
| **arm64** Lambda | 20 % cheaper per GB-s than x86 ($0.0000133334 vs $0.0000166667) | No native dependencies, so no compatibility risk. |
| 256 MB Lambda memory, short functions | ≈ 27,600 GB-s in scenario C, inside the free 400,000 | Single-responsibility functions finish in milliseconds. |
| Workflow logs at level `ALL` with execution data | ≈ 1.8 GB per 50,000 registrations (inside the free 5 GB) | Needed to show inputs/outputs of failed steps. In production, level `ERROR` would cut log volume by more than 90 %. |
| Retries (`MaxAttempts` 3–8) | each retry is an extra transition | Bounded attempts with backoff; failure simulation is disabled in production (`AllowFailureSimulation=false`). |
| 14-day log retention, DynamoDB TTL on locks | storage stays near zero | Old logs and forgotten lock items are removed automatically. |

### 10.5 Cost controls

- An **AWS Budget** with an e-mail alert at $5 (set up once in *Billing → Budgets*).
- After the demo: `sam deploy --parameter-overrides ReportScheduleState=DISABLED`, or delete everything with `.\scripts\cleanup.ps1 -Stack course-reg` (Windows) / `./scripts/cleanup.sh course-reg` (buckets emptied, stack deleted, log groups deleted).
- Scenario A stays inside the always-free amounts (Lambda, DynamoDB, the first 4,000 Step Functions transitions per month), so the demo itself costs nothing; see §10.6.

### 10.6 Actual cost

| Period | Services | Amount (from *Billing → Bills* / Cost Explorer) |
|---|---|---|
| Deployment + test run + demo (27 Dec 2026) | all | **USD 0.00** estimated grand total on 27 Dec 2026, 17:03 (UTC+3); all usage stayed within the free tiers (expected ≈ $0.01, see scenario A). Billing data can lag up to 24 h. Screenshot: [`docs/screenshots/Billing-bills.png`](docs/screenshots/Billing-bills.png) |

## 11. Known limitations

- No drop/add, waiting lists, section change or registration windows. The stored counters therefore only ever increase.
- A student's simultaneous requests wait for each other (A19); a request that waits longer than about 2 minutes ends as `FAILED` and must be re-uploaded.
- Duplicate detection is by `registrationId` only. The same ID with different content is ignored as a duplicate.
- Re-processing a `FAILED` request, or one left in `PROCESSING` by an aborted execution, requires re-uploading the file.
- If an enrolment commits and all Lambda retries then time out (more than 10 minutes, after the idempotency token has expired), the course could be reported as `SYSTEM_ERROR` although it is enrolled. A re-upload would recognise and repair it.
- Notifications are simulated (stored and logged), and there is no automatic re-send of `FAILED` notifications.
- The report is a cumulative snapshot of one semester. Requests with an unreadable semester are not included.
- Default AWS quotas limit peak throughput (§9 Q4). There is no SQS buffer in this implementation.
- Prerequisites are AND-only, with no minimum grades or co-requisites.
- The local interpreter used in the tests supports only the ASL subset used here; AWS is the reference.

## 12. Repository structure

```
├── template.yaml                    # AWS SAM: S3, EventBridge rule, Scheduler, Step Functions, Lambda, DynamoDB
├── samconfig.toml                   # default deploy parameters
├── statemachine/
│   ├── registration.asl.json        # course registration workflow (ASL)
│   └── reporting.asl.json           # scheduled reporting workflow (ASL)
├── config/
│   ├── eventbridge-rule.json        # EventBridge rule (mirror of the template)
│   └── scheduler.json               # EventBridge Scheduler schedule (mirror of the template)
├── src/
│   ├── layers/common/python/reglib/ # shared layer: db, errors, schedule, locks, executions
│   └── functions/<name>/app.py      # 11 Lambda functions
├── data/seed_data.json              # fictional students, courses, sections, history
├── test-data/                       # registration files + scenarios.json (expected results)
├── scripts/
│   ├── seed_data.py                 # load / reset DynamoDB data
│   ├── run_scenarios.py             # run all scenarios on AWS, write docs/test-results-aws.md
│   ├── estimate_cost.py             # cost model used in README §10
│   ├── upload.sh / upload.ps1       # upload registration files (bash / PowerShell)
│   └── cleanup.sh / cleanup.ps1     # empty buckets + delete stack (bash / PowerShell)
├── tests/                           # pytest: unit, consistency, concurrency, validation, end-to-end (ASL interpreter + moto)
└── docs/
    ├── architecture.svg / .png      # architecture diagram
    ├── test-results-local.md        # actual results, local run
    ├── test-results-aws.md          # actual results, AWS run (generated)
    └── screenshots/                 # AWS console screenshots (see §8)
```
