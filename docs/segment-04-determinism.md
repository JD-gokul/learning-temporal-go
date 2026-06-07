# Segment 4 — Determinism & the Workflow Execution Model

← [Segment 3](segment-03-workers-queues.md) | Next: [Segment 5](segment-05-activities.md) →

---

This is the segment that most people find either enlightening or frustrating depending on whether it clicks. Let's make it click.

---

## The Core Contract

A Temporal workflow function is a **pure function from event history to decisions**.

That sentence sounds abstract, so here's what it actually means in practice: if you give the same sequence of events to the same workflow code, you must always get the same sequence of commands out. Every single time. No exceptions.

Why? Because Temporal uses event history as the source of truth for fault recovery. If a worker dies mid-execution, a new worker picks up the task, gets the event history from the server, and **re-runs the workflow function from line 1** to reconstruct the in-memory state. If your code does something different the second time (returns a different timestamp, generates a different random number, calls a different API), the reconstructed state won't match the recorded history — and you get a non-determinism error: `TMPRL1100`.

---

## What Replay Actually Does, Step by Step

Let's say `HelloWorkflow` has executed up to the point where the activity completed. The event history on the server looks like:

```
1. WorkflowExecutionStarted  (input: "World")
2. WorkflowTaskScheduled
3. WorkflowTaskStarted
4. WorkflowTaskCompleted     (command: ScheduleActivity SayHello)
5. ActivityTaskScheduled
6. ActivityTaskStarted
7. ActivityTaskCompleted     (result: "Hello, World!")
8. WorkflowTaskScheduled
9. WorkflowTaskStarted
```

Now the worker picks up event 9 (a new workflow task). Here's what the SDK does:

1. **Re-run from line 1** of `HelloWorkflow`
2. The workflow code calls `workflow.ExecuteActivity(ctx, SayHello, name)`
3. The SDK checks: "did I already schedule this activity? Yes — event 4 says so." → **fast-forward, return a completed future immediately**
4. The code calls `.Get(ctx, &result)`
5. The SDK checks: "did this activity complete? Yes — event 7 says so with result `'Hello, World!'`." → **inject the recorded result**
6. The workflow returns `"Hello, World!, nil"`
7. The SDK emits `WorkflowExecutionCompleted` as a new command

The key insight: steps 1–6 happen in microseconds without any real I/O. The SDK is "fast-forwarding" through already-decided history. Only events that haven't happened yet cause the workflow to actually wait.

---

## Why `time.Now()` Breaks Everything

```go
// BROKEN workflow code
func BrokenWorkflow(ctx workflow.Context) (string, error) {
    t := time.Now() // different value every time this line runs
    if t.Hour() >= 12 {
        return "afternoon!", nil
    }
    return "morning!", nil
}
```

Suppose this workflow first runs at 11:50 AM and returns `"morning!"`. The server records `WorkflowExecutionCompleted: "morning!"`.

Now imagine the worker dies and a new one picks up the task at 12:05 PM. During replay, `time.Now()` returns 12:05 PM. The code takes the "afternoon!" branch. But the server's recorded history says the workflow completed with `"morning!"`. Mismatch → `TMPRL1100 Nondeterminism Error`.

The workflow in [workflow.go](../workflow.go) (`BrokenWorkflow`) has exactly this bug. The violation may not trigger in every run (if the worker survives the whole execution without needing to replay), but the bug is always there, waiting for the moment you need it most — a production deploy, a worker restart, a network blip.

---

## The Allowed/Forbidden Table

| Forbidden in workflow code | SDK-safe alternative | Why |
|---|---|---|
| `time.Now()` | `workflow.Now(ctx)` | `workflow.Now` returns the deterministic timestamp from the event history |
| `time.Sleep(d)` | `workflow.Sleep(ctx, d)` | `time.Sleep` blocks the goroutine; `workflow.Sleep` yields control and the server manages the timer |
| `rand.Intn(n)` | `workflow.SideEffect(ctx, fn)` | Random values differ between runs; SideEffect records the value in history on first run and replays it |
| `uuid.New()` | `workflow.SideEffect(ctx, fn)` | Same reason — UUIDs are random |
| `http.Get(...)` | Wrap in an activity | HTTP calls have side effects and non-deterministic responses |
| `go func() { }()` | `workflow.Go(ctx, fn)` | Goroutines are scheduled by the OS non-deterministically; `workflow.Go` is a replay-safe coroutine |
| `log.Printf(...)` | `workflow.GetLogger(ctx).Info(...)` | `log.Printf` runs on every replay and floods your logs; `workflow.GetLogger` knows it's in replay and suppresses |

> **Go tangent — why `time.Sleep` blocks and why that's bad**
>
> `time.Sleep(d)` parks the current goroutine for duration `d`. The Go scheduler can't run other goroutines on that OS thread while it's parked. In a workflow, this means the workflow task goroutine is tied up — it can't respond to the workflow task timeout, it can't be cancelled, and if the process restarts it needs to re-sleep the full duration on replay. `workflow.Sleep` is completely different: it emits a timer command, returns control to the SDK, and the workflow's goroutine is essentially suspended until the server fires the timer event. Zero CPU, zero memory pressure on the worker during the wait.

---

## `workflow.SideEffect` in Practice

When you genuinely need a random value or a UUID inside a workflow, use `SideEffect`:

```go
var id string
encodedValue := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
    return uuid.New() // only runs ONCE, on first execution
})
encodedValue.Get(&id)
// id is now consistent across replays
```

On first execution, the closure runs and the result is recorded in history. On replay, the closure is skipped and the recorded value is injected. Your workflow sees the same UUID every time.

---

## `BrokenWorkflow` and the Replay Test

Open [replay_test.go](../replay_test.go). The test does something clever:

```go
func TestBrokenWorkflowReplay(t *testing.T) {
    // Fetch the actual event history from a workflow that ran with the OLD code
    // Then register ModifiedBrokenWorkflow under the name "BrokenWorkflow"
    // Run the replayer against the history
    // Expect: TMPRL1100 error
}
```

The test proves: "if we deploy this new workflow code against in-flight workflows that have existing history, those workflows will break." You catch this in CI before it reaches production.

This is why the repo has `ModifiedBrokenWorkflow` in [workflow.go](../workflow.go) — it simulates "the developer tried to fix BrokenWorkflow but introduced a different non-determinism." The replay test is your canary.

**Important:** This test requires you to have previously run `BrokenWorkflow` and saved its history. In the repo's test setup, this history is fetched from a running server. In production, you'd either use saved history files (checked into the repo) or run against a dev server in CI.

---

## Safe Evolution with `workflow.GetVersion`

What if you *need* to change workflow logic, and there are in-flight workflows? You use `workflow.GetVersion`:

```go
func MyWorkflow(ctx workflow.Context) error {
    v := workflow.GetVersion(ctx, "use-new-activity", workflow.DefaultVersion, 1)
    if v == workflow.DefaultVersion {
        // old path — for in-flight workflows that already passed this point
        workflow.ExecuteActivity(ctx, OldActivity).Get(ctx, nil)
    } else {
        // new path — for new workflow executions
        workflow.ExecuteActivity(ctx, NewActivity).Get(ctx, nil)
    }
    return nil
}
```

`GetVersion` records a "marker" event in the history the first time it runs, so replays always get the same version number. This is the sanctioned way to make breaking changes to workflow code without killing in-flight executions.

---

> **Your Project**
>
> List any non-deterministic things you might accidentally put in a workflow. Common culprits: reading config files or environment variables (they can change between deploys), calling `time.Now()` for TTL calculations, generating IDs for downstream calls, logging with a library that adds timestamps, using `map` iteration (Go map iteration order is random — use a sorted slice instead). For each item, note the safe alternative from the table above.

---

## Comprehension Check

1. Explain in your own words why `time.Now()` in a workflow causes a non-determinism error. Walk through the replay scenario.
2. What does `workflow.SideEffect` actually do differently from calling `uuid.New()` directly? When does the closure execute?
3. Why does replaying fast-forward through already-completed activities instead of re-executing them?
4. What is `TMPRL1100` and under what circumstances does it get triggered?
5. You want to change a workflow to call a different activity in place of the old one. How do you do this without breaking in-flight workflows? What would break if you just swapped the activity call directly?

<details>
<summary>Answers</summary>

1. During replay, the workflow function re-runs from line 1. `time.Now()` returns the current wall clock time, which is different from the time when the workflow originally executed. If the code branches on the time value (or uses it in any way that affects subsequent commands emitted), the replay produces a different command sequence than what's recorded in history. Temporal detects this divergence and raises TMPRL1100 because it can no longer trust the in-memory state matches the server-recorded state.

2. `workflow.SideEffect` executes the closure exactly once — on the first (non-replay) execution — and records the returned value as a "marker" event in the workflow's event history. On every subsequent replay, the closure is skipped entirely and the recorded value is returned directly. Calling `uuid.New()` directly executes on every replay and produces a different UUID each time, making the workflow non-deterministic.

3. Fast-forwarding is what makes Temporal practical. Activities can take seconds, minutes, or hours. If replay re-executed every activity, recovery from a worker crash would re-trigger all your side effects (database writes, emails sent, charges made) and could take as long as the original execution. Instead, replay uses the recorded results from history — it reconstructs state instantly without repeating any I/O.

4. TMPRL1100 is the Temporal non-determinism error code. It's triggered when the SDK detects that workflow code, during replay, emits a command that doesn't match the next event in the recorded history. This happens when workflow code uses non-deterministic operations (time, randomness, I/O) or when code is modified in a backward-incompatible way for in-flight workflows (adding/removing activity calls without using `workflow.GetVersion`).

5. Use `workflow.GetVersion` to create a versioned branch. The `DefaultVersion` branch runs the old activity for in-flight workflows that have already progressed past this point, and the new version branch runs the new activity for executions that reach this point fresh. If you just swapped the activity call directly, any in-flight workflow that had already scheduled/completed the old activity would replay and emit a "schedule NewActivity" command where the history says "ActivityTaskCompleted for OldActivity" — a command mismatch → TMPRL1100.

</details>

---

← [Segment 3](segment-03-workers-queues.md) | Next: [Segment 5](segment-05-activities.md) →
