# Demo video script (about 8 minutes)

Preparation: `sam build && sam deploy`, `python scripts/seed_data.py --stack-name course-reg --reset`. Open these console tabs: Step Functions, DynamoDB (Explore items), S3, EventBridge (Rules + Scheduler), CloudWatch Logs Insights, Lambda.

| Time | Show | Say (key points) |
|---|---|---|
| 0:00 | `docs/architecture.png` | S3 → EventBridge → Standard workflow → 11 Lambda functions → DynamoDB; Scheduler → reporting workflow → S3. Why Standard and why DynamoDB (one sentence each). |
| 0:45 | Lambda console list | 11 functions, one responsibility each, shared layer. |
| 1:15 | DynamoDB tables | Students (PROFILE + TERM), Courses (COURSE/PREREQ/SECTION with `enrolledCount`), AcademicHistory, Enrollments, Registrations. Stored counters and why. |
| 2:00 | EventBridge rule pattern | Filter on bucket + `incoming/*.json`; reports go to another bucket, so no recursion; DLQ. |
| 2:20 | Upload **T01** (`scripts\upload.ps1`) → new execution appears | Automatic start. Walk through the graph: Choice states, **Parallel** StudentChecks, **Map** CheckCourses, Resolve, **Map** EnrollCourses, Finalize, Notify. |
| 3:20 | DynamoDB after T01 (T12) | 3 Enrollments items; `enrolledCount` +1 on the 3 sections; STU-101 `TERM#2026-FALL.registeredCredits = 10`; Registrations META `APPROVED` + ITEM rows + NOTIFICATION. |
| 3:50 | Upload **T04**, **T06**, **T07a** | Partial approval; prerequisite rejection; timetable conflict reasons in the ITEM rows. |
| 4:40 | Upload **T03** (or T02a) | Choice routes straight to Finalize → `REJECTED`. |
| 5:00 | Upload **T09** | Events tab: `TransientError` twice, then success (Retry with backoff). |
| 5:30 | Upload **T10** | Red state in the graph, `PermanentError`, Catch → HandleFailure → Fail; META `FAILED` with `errorMessage`. Logs Insights query by registrationId. |
| 6:10 | Upload **T11a** and **T11b** | `DuplicateIgnored`; `ALREADY_ENROLLED`; counters unchanged. |
| 6:25 | Upload **C2a + C2b together** (`upload.ps1 -Files C2a…,C2b…`) | Same student, clashing timetables: the second execution waits (`StudentBusyError` retries on `AcquireStudentLock`), then gets `TIME_CONFLICT`. Explain the lock and the condition checks in the enrolment transaction (README → Concurrency control). |
| 6:40 | Upload **N1** | Notification fails → `MarkNotificationFailed`, execution still succeeds, enrolment kept. |
| 7:00 | Scheduler + reporting execution | Schedule `rate(5 minutes)`; execution started by the scheduler (no manual start); Parallel stats → publish. |
| 7:30 | S3 reports bucket → open the latest JSON | Totals, partial approvals, occupancy %, full sections, timestamp. |
| 7:40 | README → Cost analysis | ≈ $0.0006 per registration, > 90 % Step Functions; demo ≈ $0.01; the only idle cost is the 5-minute report schedule (≈ $1.3/month) → disable after the demo; Standard vs Express cost trade-off. |
| 7:50 | Wrap-up | Key assumptions (partial approval, request order = priority, idempotency by registrationId). Remind: `scripts\cleanup.ps1` afterwards. |
