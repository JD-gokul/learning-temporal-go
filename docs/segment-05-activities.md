# Segment 5 — Activities: Timeouts, Retries, Heartbeats

← [Segment 4](segment-04-determinism.md) | Next: [Segment 6](segment-06-starting-workflows.md) →

---

Activities are where all the real work happens — and where most of the interesting failure modes live. This segment goes deep on the four timeout types, retry policies, heartbeats, and error taxonomy. By the end you'll know exactly how to configure any activity in your project.

---

## The Four Timeouts

Every activity can have up to four independent timeouts. Understanding what each one protects is the key to configuring them correctly.

| Timeout | What it measures | Default | When to set it |
|---|---|---|---|
| `StartToCloseTimeout` | Duration of a single attempt (from when the worker starts it to when it returns) | None — **must set** | Always. Set it to the max you'd ever expect one attempt to take |
| `ScheduleToStartTimeout` | How long a task can sit in the queue before a worker picks it up | Unlimited | Set when queue depth is a SLA risk — e.g., "if no worker picks this up in 60s, something is wrong" |
| `ScheduleToCloseTimeout` | Total time from scheduling to completion, across all retries | Unlimited | Set when you need an end-to-end deadline regardless of how many retries happen |
| `HeartbeatTimeout` | Max silence between `RecordHeartbeat` calls | None (heartbeating not required) | Set whenever the activity does long-running work in a loop |

**The Russian dolls:** `ScheduleToCloseTimeout` is the outer container. Inside it, each attempt gets `StartToCloseTimeout`. Inside each attempt, you must ping with `RecordHeartbeat` at least every `HeartbeatTimeout`. If any outer container expires, Temporal cancels everything inside it and stops retrying.

```
ScheduleToCloseTimeout (5 minutes total)
├── Attempt 1: StartToCloseTimeout (30s)  ← fails at 15s
├── backoff: 2s
├── Attempt 2: StartToCloseTimeout (30s)  ← fails at 28s
├── backoff: 4s
└── Attempt 3: StartToCloseTimeout (30s)  ← succeeds at 10s
```

---

## Heartbeating: `HeartbeatingCleanup`

Open [activity.go](../activity.go) and find `HeartbeatingCleanup`. This is the canonical pattern for a long-running activity that needs to survive worker restarts:

```go
func HeartbeatingCleanup(ctx context.Context, keys []string) error {
    startFrom := 0

    // On retry: check if we left off somewhere
    if activity.HasHeartbeatDetails(ctx) {
        if err := activity.GetHeartbeatDetails(ctx, &startFrom); err == nil {
            activity.GetLogger(ctx).Info("resuming after retry", "startFrom", startFrom)
        }
    }

    for i := startFrom; i < len(keys); i++ {
        // do the work for keys[i]
        time.Sleep(500 * time.Millisecond) // fine! activities can sleep

        activity.RecordHeartbeat(ctx, i+1) // checkpoint progress
        if ctx.Err() != nil {
            return ctx.Err() // cancelled: stop cleanly
        }
    }
    return nil
}
```

**The pattern at the top** — `HasHeartbeatDetails` / `GetHeartbeatDetails` — runs at the start of every execution. On the first attempt, `HasHeartbeatDetails` returns false and we start from 0. On a retry after a crash, it returns the last checkpointed value and we skip ahead.

**`activity.RecordHeartbeat(ctx, i+1)`** — sends a heartbeat with the current progress as the "details" payload. This does two things: (1) tells the server "I'm still alive, don't fire the HeartbeatTimeout," and (2) saves the details so the next attempt can resume from here.

**`time.Sleep(500 * time.Millisecond)`** — notice this is a real `time.Sleep`, not `workflow.Sleep`. That's fine! We're in an activity, which is normal Go code running in a normal goroutine. The determinism rules only apply to workflow functions.

**Try the experiment:** Run `go run ./cmd/cleanup --keys=60`, watch it process keys 0–59, and kill the worker (`Ctrl+C`) at around `i=30`. Restart with `go run .`. The new worker will pick up the activity task and log something like `"resuming after retry, startFrom=24"`. It won't start over from 0.

**Why `startFrom` isn't exactly 30:** Heartbeats are batched — the SDK doesn't send every `RecordHeartbeat` call immediately to the server. The last one the server received before the crash was `startFrom=24`. This is expected and harmless — you'll redo items 24–30. Design your activity to be idempotent for exactly this reason.

---

## FlakyActivity and Retry Policies

Open [workflow.go](../workflow.go) and find `RetryWorkflow`. It configures a custom retry policy:

```go
ao := workflow.ActivityOptions{
    StartToCloseTimeout: 10 * time.Second,
    RetryPolicy: &temporal.RetryPolicy{
        InitialInterval:    time.Second,
        BackoffCoefficient: 2.0,
        MaximumInterval:    10 * time.Second,
        MaximumAttempts:    3,
    },
}
```

And in [activity.go](../activity.go), `FlakyActivity` checks which attempt it's on:

```go
func FlakyActivity(ctx context.Context) error {
    info := activity.GetInfo(ctx)
    if info.Attempt < 3 {
        return fmt.Errorf("attempt %d failed", info.Attempt)
    }
    return nil
}
```

Run `go run ./cmd/retry` and watch the logs. You'll see approximately a 1-second gap, then a 2-second gap (1s × 2.0 coefficient), then success on attempt 3. The server handles the timer between retries — the worker isn't sleeping, it's free to do other work.

**Exhausted retries:** Set `MaximumAttempts: 2` and rerun. The error that surfaces to the workflow looks like:

```
workflow execution error (type: RetryWorkflow, ID: retry-workflow):
  activity error (type: FlakyActivity, scheduledEventID: 5):
    attempt 2 failed
```

Three nested error levels: the workflow execution error wraps the activity error wraps the original error. This nesting is intentional — it preserves context at each layer.

---

## Error Taxonomy: Four Buckets

This is the most important mental model for activity error handling:

**Bucket 1 — Retryable (default)**
```go
return fmt.Errorf("database connection reset") // Temporal retries per policy
```
Any regular Go error is retryable. Use for transient failures: network blips, rate limits, lock contention.

**Bucket 2 — Non-retryable**
```go
return temporal.NewNonRetryableApplicationError(
    "user not found",   // message
    "NotFound",         // error type (string, queryable)
    nil,                // wrapped cause
)
```
Temporal stops retrying immediately and surfaces the error to the workflow. Use for logical errors that retrying can't fix: invalid input, missing records, permission denied.

**Bucket 3 — Cancellation**
```go
if ctx.Err() != nil {
    return ctx.Err() // cooperative exit when workflow is cancelled
}
```
The workflow cancelled the activity. Your activity should periodically check `ctx.Err()` and exit cleanly. Don't return an error that looks like a real failure — return the context error so Temporal knows it was intentional.

**Bucket 4 — Bound retry (preventing zombie workflows)**
```go
RetryPolicy: &temporal.RetryPolicy{
    MaximumAttempts: 10, // surface after 10 failures instead of retrying forever
}
```
Always set `MaximumAttempts` on activities that call external systems you don't control. An infinite retry loop will create a workflow that runs forever and is impossible to clean up without manual intervention.

---

## `ValidatingActivity` in Practice

In [activity.go](../activity.go), `ValidatingActivity` shows the two-bucket pattern:

```go
func ValidatingActivity(ctx context.Context, n int) (int, error) {
    if n < 0 {
        return 0, temporal.NewNonRetryableApplicationError(
            fmt.Sprintf("n must be non-negative, got %d", n),
            "InvalidInput",
            nil,
        )
    }
    if n == 0 {
        return 0, fmt.Errorf("n is zero, retrying") // retryable
    }
    return n * 2, nil
}
```

Now run the comparison:

```bash
go run ./cmd/validate --n=-1
# Fails immediately (0 seconds) — non-retryable, no backoff
```

```bash
go run ./cmd/validate --n=0
# Fails after ~7 seconds — retryable, burns through retry policy
```

The difference in timing shows exactly when to use each bucket. Invalid input will never succeed no matter how many times you retry — use non-retryable. A transient error might succeed on the next attempt — use retryable.

---

## Idempotency

Since activities can be retried — sometimes starting over from the beginning, sometimes resuming via heartbeat — they need to be designed carefully:

**Naturally idempotent:** Reading data, writing to a key-value store (same key = same value), sending a request to an API that ignores duplicate identical requests.

**Idempotent with key:** Charging a customer requires an idempotency key. `ChargeCustomer` in [activity.go](../activity.go) passes a `chargeID` to the payment provider. If the charge already succeeded (the provider recognizes the ID), the provider returns the existing result rather than charging again.

**Non-idempotent (avoid or redesign):** Appending to a log without a dedup check, sending an email without tracking sends, creating a record without checking for existence first. If you must have a non-idempotent activity, set `MaximumAttempts: 1` and handle failures at the workflow level — but recognize you're giving up one of Temporal's main benefits.

---

> **Your Project**
>
> For each activity you're planning to build, fill in this table:
>
> | Activity | StartToClose | ScheduleToClose | HeartbeatTimeout | MaxAttempts | Idempotent? |
> |---|---|---|---|---|---|
> | YourActivity | ? | ? | ? | ? | yes/no/key |
>
> For any activity that calls an external API: what's the API's rate limit? Does it support idempotency keys? What error types does it return that should be non-retryable?

---

## Comprehension Check

1. What's the difference between `StartToCloseTimeout` and `ScheduleToCloseTimeout`? Give a concrete scenario where setting only `StartToCloseTimeout` would let a workflow get stuck for days.
2. In `HeartbeatingCleanup`, why does the resume start from the heartbeat checkpoint rather than exactly where the crash happened? Is this a bug?
3. You have an activity that calls a payment API. The API returns HTTP 422 "Insufficient funds." Should this be a retryable or non-retryable error? Why?
4. What does `activity.GetInfo(ctx).Attempt` return on the first execution of an activity? (1 or 0?)
5. Your activity has `MaximumAttempts: 0` (unlimited) and the downstream service goes down indefinitely. What happens to your workflow? What should you have set instead?

<details>
<summary>Answers</summary>

1. `StartToCloseTimeout` caps a single attempt; `ScheduleToCloseTimeout` caps the total time including all retries and backoff waits. If you only set `StartToCloseTimeout: 30s` and `MaximumAttempts: 0` (unlimited), an activity that fails on every attempt keeps getting retried forever with exponential backoff — the schedule-to-close elapsed time grows without bound. You'd need `ScheduleToCloseTimeout: 1h` to guarantee the workflow eventually surfaces an error within a reasonable window.

2. It's not a bug — it's a design tradeoff. The SDK batches heartbeat updates for efficiency and doesn't guarantee every `RecordHeartbeat` call is durably written before the next one. The last heartbeat the server received before the crash is the safe resume point. The activity may redo a small amount of work (from the last heartbeat to where it crashed), which is why idempotency matters. This is better than not checkpointing at all (which would always restart from 0).

3. Non-retryable. "Insufficient funds" is a logical rejection, not a transient failure — retrying will get the same 422 every time because the underlying condition (not enough money) hasn't changed. Use `temporal.NewNonRetryableApplicationError("insufficient_funds", "PaymentDeclined", nil)`. The workflow should handle this case and potentially notify the user or try an alternate payment method. A retryable error would be appropriate for HTTP 429 (rate limited) or HTTP 503 (service unavailable).

4. `Attempt` is 1 on the first execution. Temporal uses 1-based attempt numbering. So your retry logic typically looks like `if info.Attempt >= maxAttempts { return nonRetryableErr }` — not `>`.

5. The workflow waits indefinitely for the activity to eventually succeed. From the outside it looks "stuck." You can't easily cancel it or move on because the retry loop has no exit condition. You should have set `MaximumAttempts: N` (e.g., 10) and/or `ScheduleToCloseTimeout: 1h`. After exhaustion, the error surfaces to the workflow function, which can handle it explicitly — alert on-call, trigger a fallback, record the failure — instead of silently spinning forever.

</details>

---

← [Segment 4](segment-04-determinism.md) | Next: [Segment 6](segment-06-starting-workflows.md) →
