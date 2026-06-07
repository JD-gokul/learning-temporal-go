# Segment 1 — Mental Model (No Code)

← [Segment 0](segment-00-setup.md) | Next: [Segment 2 — First Workflow](segment-02-first-workflow.md) →

---

## Why Temporal exists

Imagine you need to write code that:

1. Queries a database for export data.
2. Uploads the results to S3 in batches.
3. Notifies a downstream system.
4. If anything fails — retry that one step.

Plain Go:

```go
go func() {
    rows, err := db.Query(...)
    if err != nil { /* now what? */ }
    err = uploadToS3(rows)
    if err != nil { /* retry? from where? */ }
    err = notify()
}()
```

Problems you'd have to solve yourself:
- **Process crash mid-step** — memory gone, state lost, where were you?
- **Retries** — write retry loops with exponential backoff for each step.
- **Long waits** — a `time.Sleep(6 * time.Hour)` dies on redeploy.
- **State persistence** — you'd need a database row tracking "step 2 done, step 3 pending."
- **Visibility** — why did this fail at 3 a.m.? You'd need custom logs and a dashboard.

**Temporal solves all of this**, in exchange for one rule: write your orchestration as a special Go function called a *Workflow*, and write your side-effecting steps as functions called *Activities*. Temporal records every decision the workflow makes into a durable log and can replay it after any crash.

---

## The 4 core actors

These four words appear in every piece of Temporal code. Get them clear before writing any code.

### Workflow

Your **recipe**. A Go function that *describes* what to do, but doesn't do the side-effects itself. It looks like normal code but is special-cased by the SDK: every line is recorded in a durable log, and the function can be *replayed* from that log on any worker after any crash.

```go
func ProcessOrderWorkflow(ctx workflow.Context, orderID string) error {
    var result string
    err := workflow.ExecuteActivity(ctx, ChargeCustomer, orderID).Get(ctx, &result)
    // ^ this doesn't call ChargeCustomer directly —
    //   it tells the server "please run ChargeCustomer"
    return err
}
```

**Key constraint:** workflow code must be **deterministic**. Same inputs → same sequence of decisions, every time. This is what makes replay work. We cover this deeply in Segment 4.

### Activity

Your **single side-effecting step**. A plain Go function. Can do anything: HTTP calls, database writes, S3 uploads, sleeps. The workflow asks Temporal "please run `ChargeCustomer` for me" and the server dispatches it to a worker.

```go
func ChargeCustomer(ctx context.Context, orderID string) (string, error) {
    return billing.Charge(ctx, orderID) // real network call
}
```

If the activity fails, Temporal retries it according to a retry policy *you* set. The workflow doesn't see the individual failures — it just waits for either success or "retries exhausted."

### Worker

A **Go process you write and run**. It:
1. Connects to the Temporal server.
2. Tells the server "I know how to run these workflows and activities" (registration).
3. Polls a task queue for work and executes it.

Your `main.go` starts a worker. In production, you might run 10 copies of the same binary — all polling the same queue, processing work in parallel.

### Task Queue

A **named lane** on the Temporal server — just a string like `"data-ingest-processor"`. Clients say "start this workflow on lane X." Workers say "I'm listening on lane X." The server matches them up.

Task queues let you:
- Route work to specific worker pools (GPU jobs → GPU workers).
- Run multiple apps on the same Temporal server.
- Scale workers independently.

---

## The lifecycle of one workflow execution

```
          You (starter)
              │
              │  ExecuteWorkflow("PaymentWorkflow", "order-99")
              ▼
   ┌──────────────────────────┐
   │    Temporal Server       │  ← stores event history
   │    (localhost:7233)      │  ← never runs your code
   └────────┬────────┬────────┘
            │        │
  schedule  │        │  schedule
  workflow  │        │  activity
  task      │        │  task
            ▼        ▼
   ┌─────────────────────────┐
   │   Your Worker Process   │  ← runs your Go code
   │   (go run .)            │
   │                         │
   │  • replays workflow fn  │
   │  • runs activities      │
   └─────────────────────────┘
```

Step by step:

1. **Starter** calls `c.ExecuteWorkflow(ctx, opts, PaymentWorkflow, "order-99")`.
2. **Server** appends `WorkflowExecutionStarted` to a new history. Creates a *workflow task* on the queue.
3. **Worker** (polling the queue) picks up the workflow task. Runs `PaymentWorkflow` from line 1.
4. Workflow hits `workflow.ExecuteActivity(ctx, ChargeCustomer, "order-99")`. SDK emits "please schedule `ChargeCustomer`" to the server — **does not call the function**.
5. **Server** appends `ActivityTaskScheduled`. Worker is told "you're done for now."
6. **Worker** (same or different) picks up the activity task. Runs the real `ChargeCustomer` function. Returns result.
7. **Server** appends `ActivityTaskCompleted` with the result. Creates a new workflow task.
8. **Worker** picks up the workflow task. Replays `PaymentWorkflow` from line 1, fast-forwarding through history. Hits `ExecuteActivity` — SDK sees the result in history, returns it immediately without re-running. Workflow continues.
9. Workflow function returns. Server appends `WorkflowExecutionCompleted`.

**Crash anywhere in steps 3–8?** Server still has the history. Another worker picks up the next task and replays from the log. The workflow resumes from exactly where it was.

---

## The supporting cast

| Term | One-liner |
|---|---|
| **Workflow Client** | The thing that starts/signals/queries workflows from your code. Used by HTTP handlers, CLIs, etc. |
| **Workflow Execution** | One running instance of a workflow. Has a unique `WorkflowID + RunID`. |
| **Event History** | Append-only log of everything that happened. The source of truth for replay. |
| **Signal** | A message you push into a running workflow ("user cancelled," "approval received"). Async. |
| **Query** | Read-only "what's the current state?" to a running workflow. Sync. |
| **Update** | Like a signal but synchronous — the workflow can validate and return a result. |
| **Timer** | `workflow.Sleep(ctx, d)` — durable sleep that survives restarts. |
| **Heartbeat** | An activity periodically pinging "I'm still alive" so Temporal doesn't time it out. |
| **ContinueAsNew** | End the current execution and start a fresh one with the same WorkflowID but empty history. Prevents history from growing unboundedly. |

---

## Why not just use one task queue for everything?

This is a question worth answering upfront because it keeps coming up.

**The mechanical reason:** Workers register specific workflow/activity types. When the server dispatches a task, it sends it to whichever worker polls first on that queue. If two workers with *different registrations* share a queue, the server might send a `BillingWorkflow` task to a worker that has never heard of it — resulting in "unknown workflow type" errors.

**The practical reason:** Different work has different characteristics:

- A Slack notification takes 50ms and 1 MB of memory.
- A BigQuery export takes 20 minutes and 8 GB of memory.

If they share a queue, a sudden flood of exports could starve the Slack workers. Separate queues give you separate scaling dials: 100 small machines on `notifications-queue`, 3 beefy machines on `exports-queue`.

**The team/deploy reason:** The notifications team deploys 10 times a day. The exports team deploys once a month. If they share a worker binary, every notif deploy includes export code (and vice versa). Bugs in one team's code can crash the other team's workers. Separate queues = separate binaries = separate deploy cadences.

**Rule:** One queue = one contract. Every worker on the queue must be able to handle every workflow/activity type pushed to it, and the workers should have similar resource and scaling needs.

---

## Your Project — Segment 1

For your project idea:

1. **Name your workflows.** What logical operations are long-running enough to be workflows? (Hint: anything that takes more than a few seconds, might fail partway, or needs to wait.)

2. **Name your activities.** What are the individual side-effecting steps inside each workflow? (Each external call — API, DB, S3, email — is usually one activity.)

3. **Name your task queues.** Do all your activities have similar resource needs and deploy cadence? If yes, one queue. If no, split them.

Example (order processing):
```
Workflows:  OrderWorkflow, RefundWorkflow
Activities: ChargeCard, SendConfirmationEmail, ReserveInventory, UpdateDatabase
Task queues: order-processing  (all activities — similar resource profile)
```

---

## Comprehension Check

**Q1.** The starter calls `c.ExecuteWorkflow(ctx, opts, MyWorkflow, "hello")` and returns immediately. A worker process then picks up the workflow. If that worker crashes 5 seconds later, what happens to the workflow?

**Q2.** You have two workflow types: `LightWorkflow` (50ms, 1 MB) and `HeavyWorkflow` (20 min, 8 GB). They both run on the same queue `"my-queue"`. You have 10 small workers (1 GB each). What goes wrong?

**Q3.** Why can't the server just run your workflow function directly, without workers?

**Q4.** An activity returns an error. The workflow's retry policy says `MaximumAttempts: 5`. On which attempt does the workflow's `ExecuteActivity(...).Get(ctx, &result)` call return? What does it return?

**Q5.** In the lifecycle diagram, the workflow function is run twice (step 3 and step 8). Does `ChargeCustomer` actually execute twice?

---

<details>
<summary>Answers (attempt first)</summary>

**A1.** Nothing bad happens. The workflow's state lives on the Temporal server, not in the worker's memory. The server has the event history up to the crash point. Another worker picks up the next workflow task and replays the history to restore the workflow's state. The workflow continues from exactly where it was.

**A2.** The server doesn't inspect workflow types when dispatching — it gives tasks to whichever worker polls first. A `HeavyWorkflow` task could land on a small 1 GB worker. The heavy workflow tries to use 8 GB, the worker OOM-crashes, the task gets retried on another small worker, same crash. Eventually all 10 small workers are repeatedly crashing and the queue is stuck. Solution: separate queue for heavy workflows, run on appropriately-sized machines.

**A3.** The server is a **coordinator, not an executor**. It doesn't have access to your Go code, your credentials, your business logic, or your dependencies. It stores state (event history), dispatches tasks, fires timers, and enforces policies. Your code lives in your workers, running wherever you deploy them (laptop, Kubernetes, cloud VMs). This separation is what makes workers replaceable and the server authoritative.

**A4.** The `Get(ctx, &result)` call returns **only when** either (a) the activity succeeds on some attempt or (b) retries are exhausted. It does not return on the intermediate failures. If all 5 attempts fail, `Get` returns the last error. The workflow then decides what to do with that error (give up, fall back, etc.).

**A5.** No. `ChargeCustomer` executes **once** (in step 6). In step 8, when the workflow is replayed, the SDK checks the event history: "Did we already run `ChargeCustomer`? Yes — `ActivityTaskCompleted` is in history with result X." It returns X immediately without running the function. Replay is not re-execution — it is re-*decision-making* using recorded results.

</details>

---

← [Segment 0](segment-00-setup.md) | Next: [Segment 2 — First Workflow](segment-02-first-workflow.md) →
