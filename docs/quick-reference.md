# Quick Reference

← [Segment 10](segment-10-production-patterns.md)

---

A cheat sheet for everything covered in this guide. Bookmark this page.

---

## Workflow Allowed / Forbidden Table

| Operation | In Workflow | In Activity |
|---|---|---|
| `time.Now()` | **Forbidden** — use `workflow.Now(ctx)` | Allowed |
| `time.Sleep(d)` | **Forbidden** — use `workflow.Sleep(ctx, d)` | Allowed |
| `rand.Intn(n)` | **Forbidden** — use `workflow.SideEffect(ctx, fn)` | Allowed |
| `uuid.New()` | **Forbidden** — use `workflow.SideEffect(ctx, fn)` | Allowed |
| `http.Get(...)` | **Forbidden** — wrap in an activity | Allowed |
| `go func() { }()` | **Forbidden** — use `workflow.Go(ctx, fn)` | Allowed |
| `select { }` | **Forbidden** — use `workflow.NewSelector(ctx)` | Allowed |
| `log.Printf(...)` | **Discouraged** (runs on replay, log noise) — use `workflow.GetLogger(ctx).Info(...)` | Allowed |
| `context.Context` | **Forbidden** as parameter type — use `workflow.Context` | Required — use `context.Context` |
| Map iteration | **Forbidden** (non-deterministic order) — sort keys first | Allowed |
| Environment variable reads | **Discouraged** (can change between deploys, affects determinism) — read in activity or at startup | Allowed |
| `workflow.ExecuteActivity(...)` | Allowed | **Forbidden** |
| `workflow.Sleep(ctx, d)` | Allowed (yields coroutine, server manages timer) | Use `time.Sleep(d)` instead |
| `activity.RecordHeartbeat(ctx, details)` | **Forbidden** | Allowed (and recommended for long activities) |

---

## Activity Options — All Fields

```go
workflow.ActivityOptions{
    StartToCloseTimeout:      10 * time.Second,  // required: max duration of one attempt
    ScheduleToStartTimeout:   60 * time.Second,  // optional: max queue wait time
    ScheduleToCloseTimeout:   5 * time.Minute,   // optional: total end-to-end deadline
    HeartbeatTimeout:         30 * time.Second,  // optional: max silence between heartbeats
    RetryPolicy: &temporal.RetryPolicy{
        InitialInterval:          time.Second,   // first retry delay
        BackoffCoefficient:       2.0,           // multiplier per attempt
        MaximumInterval:          60 * time.Second, // cap on backoff
        MaximumAttempts:          5,             // 0 = unlimited (dangerous!)
        NonRetryableErrorTypes:   []string{"InvalidInput", "NotFound"},
    },
    WaitForCancellation: false, // if true, wait for activity to handle ctx.Err()
}
```

| Field | Type | Default | When to set |
|---|---|---|---|
| `StartToCloseTimeout` | `time.Duration` | **None — required** | Always. Max duration of one attempt |
| `ScheduleToStartTimeout` | `time.Duration` | Unlimited | When queue depth latency is a risk |
| `ScheduleToCloseTimeout` | `time.Duration` | Unlimited | When you need a total end-to-end deadline |
| `HeartbeatTimeout` | `time.Duration` | None | Any activity that loops or waits > 30s |
| `InitialInterval` | `time.Duration` | 1 second | Adjust for fast retries (e.g., 100ms) |
| `BackoffCoefficient` | `float64` | 2.0 | Increase to back off more aggressively |
| `MaximumInterval` | `time.Duration` | 100× initial | Cap to prevent multi-hour waits |
| `MaximumAttempts` | `int32` | 0 (unlimited) | **Always set this.** Prevents zombie workflows |
| `NonRetryableErrorTypes` | `[]string` | None | Error type strings you want to stop immediately |

---

## WorkflowID Policy Recipes

| Scenario | ReusePolicy | ConflictPolicy | WorkflowID Pattern |
|---|---|---|---|
| **Daily batch job** — run once per day, allow re-run after completion | `AllowDuplicate` | `Fail` | `"daily-report-2024-01-15"` |
| **Payment** — charge exactly once per payment ID, ever | `RejectDuplicate` | `Fail` | `"charge-<paymentID>"` |
| **Idempotent start** — ensure workflow is running, don't start a second one | `AllowDuplicate` | `UseExisting` | `"order-<orderID>"` |
| **Re-run on failure only** — re-trigger if previous run failed, skip if succeeded | `AllowDuplicateFailedOnly` | `Fail` | `"ingest-<jobID>"` |
| **Supersede** — new request replaces whatever is running | `AllowDuplicate` | `TerminateExisting` | `"live-config-<tenantID>"` |

---

## Test Environment API Summary

### Workflow Test

```go
var ts testsuite.WorkflowTestSuite
env := ts.NewTestWorkflowEnvironment()

env.RegisterWorkflow(MyWorkflow)
env.RegisterActivity(MyActivity)
env.OnActivity(MyActivity, mock.Anything, arg).Return(result, nil)
env.RegisterDelayedCallback(func() {
    env.SignalWorkflow("signalName", payload)
    env.QueryWorkflow("queryName", &result)
    handle, _ := env.UpdateWorkflow("updateName", id, arg)
    handle.Get(&result)
}, duration)

env.ExecuteWorkflow(MyWorkflow, input)

env.IsWorkflowCompleted()         // bool
env.GetWorkflowError()            // error (nil if success)
env.GetWorkflowResult(&result)    // deserializes return value
```

### Activity Test

```go
var ts testsuite.WorkflowTestSuite
env := ts.NewTestActivityEnvironment()

env.RegisterActivity(MyActivity)
val, err := env.ExecuteActivity(MyActivity, arg1, arg2)
val.Get(&result)
```

### Replay Test

```go
replayer, _ := worker.NewWorkflowReplayer()
replayer.RegisterWorkflowWithOptions(NewWorkflow, workflow.RegisterOptions{
    Name: "OldWorkflowName", // must match the name in the history
})
err = replayer.ReplayWorkflowHistory(nil, history)
// err contains TMPRL1100 if non-determinism detected
```

---

## CLI Commands

```bash
# Start a local dev server (auto-creates default namespace)
temporal server start-dev

# List running/recent workflows
temporal workflow list
temporal workflow list --status=running

# Show full event history of a workflow
temporal workflow show --workflow-id <id>
temporal workflow show --workflow-id <id> --run-id <rid>

# Describe a task queue (pollers, backlog)
temporal task-queue describe --task-queue hello-task-queue

# Send a signal to a running workflow
temporal workflow signal \
  --workflow-id <id> \
  --name AddItem \
  --input '{"Name":"Apple","Quantity":1,"Price":1.50}'

# Terminate a workflow
temporal workflow terminate --workflow-id <id> --reason "manual cleanup"

# Query a workflow
temporal workflow query \
  --workflow-id <id> \
  --type GetCart
```

---

## Error Taxonomy Quick-Card

**Bucket 1 — Retryable (default)**
```go
// Any plain Go error. Temporal retries per RetryPolicy.
return fmt.Errorf("database connection reset: %w", err)
```
Use for: transient failures, rate limits, lock contention, anything that might succeed on retry.

**Bucket 2 — Non-retryable**
```go
// Stop immediately. No retries. Error surfaces to workflow instantly.
return temporal.NewNonRetryableApplicationError(
    "user not found",  // human-readable message
    "NotFound",        // machine-readable type (use in NonRetryableErrorTypes list)
    nil,               // wrapped cause (optional)
)
```
Use for: invalid input, missing records, permission denied, anything that retrying cannot fix.

**Bucket 3 — Cancellation**
```go
// Cooperative exit when the workflow cancelled the activity.
if ctx.Err() != nil {
    return ctx.Err()
}
```
Use for: checking cancellation in loops, cleaning up before exit. Don't wrap in a new error — return the context error directly.

**Bucket 4 — Bound retry (preventing zombie workflows)**
```go
// Set MaximumAttempts so workflows don't spin forever.
RetryPolicy: &temporal.RetryPolicy{
    MaximumAttempts: 10,
}
```
Use for: all activities calling external systems. An unbound retry policy + permanently broken external service = workflow that runs until the heat death of the universe.

---

## Common Pitfalls — Top 8

**1. `time.Sleep` in workflow code**
```go
// BROKEN: blocks goroutine, causes workflow task timeout cascade
time.Sleep(10 * time.Minute)
// FIXED:
workflow.Sleep(ctx, 10*time.Minute)
```

**2. Per-request `client.Dial`**
```go
// BROKEN: ~200ms TLS overhead per request, exhausts connections
func handler(w http.ResponseWriter, r *http.Request) {
    c, _ := client.Dial(client.Options{}) // DON'T
    defer c.Close()
}
// FIXED: create once at startup, inject via dependency or global
```

**3. Unlimited retries (`MaximumAttempts: 0`)**
```go
// BROKEN: workflow spins forever if external service is permanently down
RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 0}
// FIXED: always set a bound
RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 10}
```

**4. No heartbeat on long activities**
```go
// BROKEN: 30-minute activity with no heartbeat — worker crash loses 29 minutes of work
for i := 0; i < 1000; i++ { processItem(i) }
// FIXED: checkpoint progress periodically
for i := startFrom; i < 1000; i++ {
    processItem(i)
    activity.RecordHeartbeat(ctx, i+1) // checkpoint
}
```

**5. Non-exported struct fields**
```go
// BROKEN: lowercase fields are silently dropped by JSON serialization
type Input struct {
    name string // invisible to Temporal
}
// FIXED: all fields that cross Temporal boundaries must be exported
type Input struct {
    Name string // visible
}
```

**6. Ignoring `RecordHeartbeat` return value**
```go
// BROKEN: if ctx is cancelled, RecordHeartbeat returns an error — ignoring it means
// the activity keeps running after the workflow cancelled it
activity.RecordHeartbeat(ctx, i)
// FIXED: check ctx.Err() after heartbeat
activity.RecordHeartbeat(ctx, i)
if ctx.Err() != nil {
    return ctx.Err()
}
```

**7. Missing `MaximumAttempts` + no `ScheduleToCloseTimeout`**
```go
// BROKEN: nothing caps the total duration — workflow can be stuck for weeks
workflow.ActivityOptions{
    StartToCloseTimeout: 30 * time.Second,
    // MaximumAttempts: 0 (unlimited), ScheduleToCloseTimeout: 0 (unlimited)
}
// FIXED: set at least one bound
workflow.ActivityOptions{
    StartToCloseTimeout:    30 * time.Second,
    ScheduleToCloseTimeout: 10 * time.Minute,
    RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 20},
}
```

**8. Forgotten drain before `ContinueAsNew`**
```go
// BROKEN: pending signals in the channel are lost when ContinueAsNew fires
return workflow.NewContinueAsNewError(ctx, MyWorkflow, state)

// FIXED: drain the signal channel first
for {
    var item Item
    if !signalCh.ReceiveAsync(&item) { break }
    state.Items = append(state.Items, item)
}
return workflow.NewContinueAsNewError(ctx, MyWorkflow, state)
```

---

← [Segment 10](segment-10-production-patterns.md)
