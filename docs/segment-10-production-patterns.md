# Segment 10 — Production Patterns

← [Segment 9](segment-09-testing.md) | Next: [Quick Reference](quick-reference.md) →

---

The learning repo shows you Temporal's core mechanics cleanly. Production adds several layers on top: observability, idempotency guards, tracing, and structured logging. This segment is a survey — not a set of testable concepts, but a map of what you'll encounter when you move from learning code to production code.

---

## The Production Layer Stack

When a real request triggers a workflow, it passes through several layers before Temporal ever sees it:

```
HTTP request
  → Auth / authz middleware
  → Application guards (rate limit, circuit breaker)
  → ExecuteWorkflow
  → Temporal WorkflowIDReusePolicy
  → Workflow runs → activities
```

Temporal's WorkflowID dedup is not the first line of defense — it's the last. By the time a request reaches `ExecuteWorkflow`, it's already been authenticated, authorized, rate-limited, and checked for logical preconditions. Temporal handles the durability and exactly-once execution guarantee. Your application handles the policy.

---

## Interceptors

Interceptors are middleware that wraps every workflow and activity execution on a worker. They let you add cross-cutting concerns — tracing, logging, metrics, authentication — without modifying any workflow or activity function.

The interceptor registers with the worker via `worker.Options`:

```go
w := worker.New(c, "hello-task-queue", worker.Options{
    Interceptors: []interceptor.WorkerInterceptor{
        myTracingInterceptor,
        myLoggingInterceptor,
    },
})
```

The `WorkerInterceptor` interface has methods that wrap workflow task execution, activity execution, and more. Each method calls `next.{method}(...)` to chain to the next interceptor or the actual function.

---

## Datadog Tracing

In production, you want distributed traces that connect an HTTP request to a workflow execution to each activity span — across multiple processes and services.

The Temporal SDK provides an official Datadog integration:

```go
import "go.temporal.io/sdk/contrib/datadog/tracing"

tracingInterceptor, err := tracing.NewTracingInterceptor(tracing.TracerOptions{})
```

When you add this interceptor to your worker, every workflow execution and activity execution gets a span. The span context is propagated through Temporal's workflow headers, so the activity's span is a child of the workflow's span, which is a child of the HTTP request's span — a complete trace from user action to every side effect.

In production workers you'll typically see a helper function that adds tracing in one line:

```go
utils.AddTracingToWorkerOptions(ctx, &options)
```

This one function adds the tracing interceptor with the right configuration, injects the current context's span, and ensures every worker in the service gets tracing automatically. Finding this function in a new worker package is one of the first things to check — if it's missing, that worker's activities are invisible in Datadog.

**How spans flow across processes:**
1. HTTP handler creates a root span
2. `ExecuteWorkflow` call gets a child span
3. Temporal serializes the span context into workflow headers
4. When the worker picks up the workflow task, it extracts the span context from headers
5. Each `ExecuteActivity` creates a child span under the workflow span
6. The activity span propagates to the activity worker (which may be a different process)

The result: one trace ID that shows the full request lifecycle across every service boundary.

---

## Circuit Breaker Pattern

Temporal's retry policy doesn't help if the problem is "should we even start this job right now?" The circuit breaker pattern lives in the application layer, before `ExecuteWorkflow`.

Two common guards:

**Frequency guard** — "was this job run recently?"
```go
func checkFrequencyGuard(jobID string) error {
    lastRun, err := cache.Get("last-run:" + jobID)
    if err == nil && time.Since(lastRun) < minInterval {
        return fmt.Errorf("job %s ran too recently", jobID)
    }
    return nil
}
```

**Consecutive failure guard** — "has this failed N times in a row?"
```go
func checkFailureGuard(jobID string) error {
    failures, _ := cache.IncrAndGet("failures:" + jobID)
    if failures > maxConsecutiveFailures {
        return fmt.Errorf("job %s has %d consecutive failures, circuit open", jobID, failures)
    }
    return nil
}
```

These guards **fail open** if the cache (Redis, etc.) is unreachable — you don't want a cache outage to prevent legitimate work from running. The guards are advisory, not correctness guarantees.

The checks happen before `ExecuteWorkflow`:

```go
if err := checkExecutionGuards(ctx, jobID); err != nil {
    return err // 429 Too Many Requests or 503 Circuit Open
}
_, err = c.ExecuteWorkflow(ctx, opts, MyWorkflow, input)
```

---

## Per-Activity Structured Logs: `ActivityExecutionSummary`

Activities run on distributed workers. By the time the workflow completes, you want a structured record of what each activity did — not just "it succeeded," but "it processed 42 records in 3.2s, skipped 5 duplicates, retried twice."

The pattern: a struct that accumulates log entries during the activity and is returned as part of the result.

```go
type ActivityExecutionSummary struct {
    ActivityName string
    StartTime    time.Time
    EndTime      time.Time
    Logs         []LogEntry
    Stats        map[string]int64
}

type LogEntry struct {
    Time    time.Time
    Message string
    Level   string
}

func MyActivity(ctx context.Context, input Input) (Output, ActivityExecutionSummary, error) {
    summary := ActivityExecutionSummary{
        ActivityName: "MyActivity",
        StartTime:    time.Now(),
    }
    summary.Logs = append(summary.Logs, LogEntry{time.Now(), "starting", "info"})

    // ... do work ...

    summary.Stats["recordsProcessed"] = int64(processed)
    summary.EndTime = time.Now()
    return output, summary, nil
}
```

The workflow receives the summary as part of the result and can log it, store it, or include it in the final result. This is especially useful for activities that process batches — you get a per-item breakdown without drowning the workflow history in individual log events.

---

## What to Scan for When Reading a New Worker Package

When you pick up an unfamiliar worker codebase, look for these patterns to understand how it's instrumented:

| Pattern | What to look for | What it tells you |
|---|---|---|
| Tracing | `AddTracingToWorkerOptions` or `tracing.NewTracingInterceptor` | Whether this worker is visible in distributed traces |
| Guards | `checkExecutionGuards` or similar before `ExecuteWorkflow` | Whether there's a circuit breaker / frequency limiter |
| Structured activity results | `ActivityExecutionSummary` pattern in activity return types | Whether activities log structured results |
| Event publishing | `JobEventPublisher` or similar called from activities | Whether activity completions emit domain events |
| WorkflowID construction | How the ID is built from business keys | Whether dedup is intentional or accidental |

If `AddTracingToWorkerOptions` is missing, activities in this worker are invisible in traces — add it. If there's no guard before `ExecuteWorkflow`, a runaway caller can trigger unbounded workflow starts — consider adding frequency protection.

---

## Patterns Not in This Repo (But Common in Production)

This learning repo is deliberately simple. In production you'll also encounter:

**mTLS for Temporal Cloud** — connecting to a managed Temporal Cloud namespace requires a certificate/key pair in `client.Options`. The repo connects to `localhost:7233` without TLS; production typically uses:
```go
client.Options{
    HostPort:  "your-namespace.tmprl.cloud:7233",
    Namespace: "your-namespace.your-account",
    ConnectionOptions: client.ConnectionOptions{
        TLS: tlsConfig, // loaded from cert/key files or secrets manager
    },
}
```

**Namespace partitioning** — in multi-tenant systems, different customers or environments (dev/qa/prod) use different Temporal namespaces. The `Namespace` field in `client.Options` controls this.

**Multi-tenant WorkflowID construction** — IDs often embed the tenant/customer identifier: `"tenant-{tenantID}-charge-{paymentID}"` to prevent cross-tenant collision.

**Job event publishing** — workflow completions and failures publish domain events (via Kafka, SNS, webhooks) so downstream services can react. This happens in activities or as a post-workflow hook, never inside the workflow itself (it would be non-deterministic if events fail to publish).

---

> **Your Project**
>
> Apply this survey to your planned architecture:
> - **Tracing:** Will you add `AddTracingToWorkerOptions`? Which tracing backend (Datadog, Jaeger, OpenTelemetry)?
> - **Guards:** Does your trigger endpoint need a frequency guard? A failure circuit breaker?
> - **Structured logs:** Should your activities return an `ActivityExecutionSummary` style struct? What stats are useful?
> - **Production connectivity:** Will you use Temporal Cloud (mTLS) or self-hosted? What namespace strategy?
> - **Monitoring:** What metrics would indicate a problem? (workflow task backlog, activity retry rate, workflow error rate)

---

← [Segment 9](segment-09-testing.md) | Next: [Quick Reference](quick-reference.md) →
