# Segment 6 — Starting Workflows from Client Code

← [Segment 5](segment-05-activities.md) | Next: [Segment 7](segment-07-signals-queries-updates.md) →

---

Starting a workflow seems trivial — call `ExecuteWorkflow`, done. But there are four non-obvious decisions hiding in that one call: the client lifecycle, the WorkflowID format, the reuse policy, and the conflict policy. Getting these wrong produces subtle bugs in production that are hard to reproduce. Let's get them right from the start.

---

## The Client: One Per Process

```go
// In main.go (or server startup)
c, err := client.Dial(client.Options{})
// Store c somewhere accessible (global, struct field, dependency injection)
defer c.Close()
```

`client.Dial` opens a gRPC connection to the Temporal server, performs a TLS handshake (if configured), and negotiates capabilities. This takes about 200ms on a local network and longer over the internet.

**The rule: create one client per process, at startup, and share it everywhere.** The `client.Client` is goroutine-safe — you can call `ExecuteWorkflow` from 1,000 concurrent goroutines on the same client instance.

**What happens if you ignore this rule:**

```go
// BAD — don't do this in an HTTP handler
func handleRequest(w http.ResponseWriter, r *http.Request) {
    c, _ := client.Dial(client.Options{}) // ~200ms overhead every request
    defer c.Close()
    c.ExecuteWorkflow(...)
}
```

Every request incurs a new TCP connection + TLS handshake. At 100 requests/second, that's 100 new connections/second to your Temporal server — you'll exhaust file descriptors and TLS negotiation capacity long before you hit any real workflow limits. Use a shared client.

---

## WorkflowID Design

The WorkflowID is not a random UUID you generate and throw away. It's your **business deduplication key**. Think of it as a natural primary key for the workflow:

```
charge-<paymentID>           → exactly one charge attempt per payment
s3-cleanup-<date>            → daily cleanup runs, one per day
data-ingest-<jobID>          → one ingest run per job, retries are within the workflow
onboarding-<userID>          → one onboarding sequence per user
invoice-<invoiceID>          → one invoice generation per invoice
```

A meaningful WorkflowID lets you:
- **Find** the workflow in the UI or CLI without searching
- **Deduplicate** at the Temporal layer without application-level locking
- **Signal/Query** the workflow from anywhere without storing the RunID
- **Audit** by correlating your database records with workflow executions

---

## WorkflowIDReusePolicy — When the Previous Run is FINISHED

These policies control what happens when you try to start a workflow with an ID that already ran (and completed/failed/timed out):

| Policy | Behavior | When to use |
|---|---|---|
| `AllowDuplicate` (default) | Always starts a new run | Most cases — a new payment, a new cleanup job |
| `AllowDuplicateFailedOnly` | Only if the previous run failed/timed out | Retry semantics: "only re-run if it didn't succeed" |
| `RejectDuplicate` | Never — error if any finished run exists | One-time operations: "charge this invoice exactly once, ever" |

---

## WorkflowIDConflictPolicy — When the Previous Run is STILL RUNNING

These policies control what happens when you try to start a workflow with an ID that is **actively running right now**:

| Policy | Behavior | When to use |
|---|---|---|
| `Fail` (default) | Error: workflow already running | Most cases — you probably didn't mean to start a duplicate |
| `UseExisting` | Return the existing RunID silently | Idempotent start — "ensure this workflow is running, don't care who started it" |
| `TerminateExisting` | Kill the running one, start fresh | Superseding logic — "this new request replaces whatever was in progress" |

---

## The Payment Example: `UseExisting` in Action

Open [cmd/pay/main.go](../cmd/pay/main.go). It starts two goroutines simultaneously, both trying to start `PaymentWorkflow` with the same `WorkflowID`:

```go
// Both goroutines run this, with the same workflowID
we, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
    ID:                       workflowID,
    TaskQueue:                "hello-task-queue",
    WorkflowIDConflictPolicy: enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
}, PaymentWorkflow, paymentID)
// ...
we.Get(ctx, &result) // both get the same RunID, same result
```

With `UseExisting`:
- Goroutine 1 starts the workflow → gets RunID `abc-123`
- Goroutine 2 tries to start → server says "already running, here's `abc-123`"
- Both `we.Get()` calls resolve to the same result
- `ChargeCustomer` in [activity.go](../activity.go) runs **exactly once** regardless of how many concurrent callers hit the endpoint

Check the worker logs: you'll see one `ChargeCustomer` execution, not two. This is Temporal's built-in idempotency at the workflow level — no distributed locks, no database checks, no `SELECT FOR UPDATE`.

---

## Three Caller Patterns

**Pattern 1: Fire-and-forget (async, HTTP 202 Accepted)**

```go
we, err := c.ExecuteWorkflow(ctx, opts, MyWorkflow, input)
if err != nil {
    return http.StatusInternalServerError
}
// Return the ID immediately — don't call we.Get()
return c.JSON(202, map[string]string{"workflowID": we.GetID()})
```

The caller gets an ID they can use to poll later. Use this for long-running operations where blocking the HTTP connection is unacceptable (> a few seconds).

**Pattern 2: Block until complete (synchronous)**

```go
we, err := c.ExecuteWorkflow(ctx, opts, MyWorkflow, input)
// ...
var result MyResult
err = we.Get(ctx, &result) // blocks until workflow completes
```

Use for workflows that complete quickly (< 1–2 seconds) or in CLI tools like the starters in this repo.

**Pattern 3: Poll-later (rejoin a running or finished execution)**

```go
// Later, in a different request or process
handle := c.GetWorkflow(ctx, workflowID, "") // "" = latest run
var result MyResult
err = handle.Get(ctx, &result) // blocks if still running, returns immediately if done
```

`GetWorkflow` doesn't start anything — it just gives you a handle to an execution that may already exist. If the workflow is still running, `.Get` blocks until it finishes. If it already finished, `.Get` returns immediately with the cached result. This is how you implement a "check status" endpoint.

---

## `SignalWithStart`: The Atomic Race-Free Pattern

Imagine you want to signal a workflow "add this item to the cart" — but you're not sure if the workflow is already running:

```go
// WRONG — race condition between check and start
existing, err := c.DescribeWorkflowExecution(ctx, id, "")
if err != nil { // not found → start it
    c.ExecuteWorkflow(...)
}
c.SignalWorkflow(ctx, id, "", "AddItem", item) // workflow might not exist yet!
```

The correct approach is `SignalWithStart`:

```go
we, err := c.SignalWithStartWorkflow(
    ctx,
    workflowID,
    "AddItem",    // signal name
    item,         // signal payload
    startOptions, // used only if workflow isn't running
    MyWorkflow,   // workflow function
    initInput,    // workflow input (used only on fresh start)
)
```

This is atomic at the server level: if the workflow is running, signal it; if it's not, start it and then signal it. No race window. The workflow is guaranteed to receive the signal exactly once.

---

> **Your Project**
>
> Answer three questions about your project's workflow trigger:
> 1. **WorkflowID format:** What's the natural business key? Write the format string (e.g., `"charge-%s"` where `%s` is the payment ID).
> 2. **Trigger mechanism:** HTTP handler? Cron job? Another workflow? What pattern (fire-and-forget, block, poll-later)?
> 3. **Dedup strategy:** What should happen if a caller accidentally starts the same workflow twice? Pick a `WorkflowIDReusePolicy` and `WorkflowIDConflictPolicy` and justify your choices.

---

## Comprehension Check

1. Why must `client.Dial` be called once at startup and not per-request? What's the concrete cost of calling it per-request?
2. What's the difference between `WorkflowIDReusePolicy` and `WorkflowIDConflictPolicy`? Give a scenario that requires each.
3. In [cmd/pay/main.go](../cmd/pay/main.go), two goroutines start `PaymentWorkflow` with the same ID and `UseExisting`. How many times does `ChargeCustomer` run? Why?
4. When would you use `GetWorkflow` instead of `ExecuteWorkflow`? Give a concrete example.
5. Why is `SignalWithStart` safer than checking-then-starting-then-signaling? What can go wrong with the check-then-act pattern?

<details>
<summary>Answers</summary>

1. `client.Dial` establishes a TCP connection and performs a TLS handshake, which takes ~200ms locally. In an HTTP handler receiving 100 requests/second, creating a new client per request means 100 new TCP connections/second — you'll exhaust file descriptors, overwhelm the Temporal server's connection capacity, and add 200ms of latency to every request. The shared client uses connection pooling and goroutine-safe multiplexing, so thousands of concurrent callers share a small number of persistent connections.

2. `WorkflowIDReusePolicy` applies when the workflow with that ID has already **finished** (completed, failed, timed out, terminated). It controls whether you can start a new run. `WorkflowIDConflictPolicy` applies when the workflow is **currently running**. Scenario for ReusePolicy: daily batch job with ID `daily-report-2024-01-15` — use `RejectDuplicate` to prevent accidentally running it twice. Scenario for ConflictPolicy: a shopping cart workflow that might get a "start" signal from multiple frontend instances — use `UseExisting` so the second start just joins the already-running cart.

3. `ChargeCustomer` runs exactly once. The first goroutine starts the workflow and it begins executing. The second goroutine hits `UseExisting` — the server returns the existing RunID. Both goroutines' `we.Get()` calls resolve to the same result from the same execution. Temporal's deduplication happens at the server level, before any workflow code runs, so there's no window for a double charge.

4. Use `GetWorkflow` when the workflow may already exist and you want to join it (not start it). Example: an HTTP endpoint `GET /orders/{id}/status` — the order workflow was started by a POST request earlier. The status endpoint doesn't want to start a new workflow, it wants to check the existing one. `c.GetWorkflow(ctx, "order-"+id, "")` gives a handle; if the workflow is still running, `.Get` will block; if finished, it returns the result immediately.

5. Check-then-act has a race condition: after you check "workflow not running" but before you start it, another process could start it. Then you start a second one, and you have two workflows for the same entity. `SignalWithStart` is a single atomic server-side operation — the server either delivers the signal to the existing workflow or starts a new one and delivers it, with no window between the two. This guarantee is impossible to achieve with separate check + start + signal calls, even with distributed locks.

</details>

---

← [Segment 5](segment-05-activities.md) | Next: [Segment 7](segment-07-signals-queries-updates.md) →
