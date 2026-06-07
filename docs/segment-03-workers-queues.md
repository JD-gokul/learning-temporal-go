# Segment 3 — Workers & Task Queues In Depth

← [Segment 2](segment-02-first-workflow.md) | Next: [Segment 4](segment-04-determinism.md) →

---

You've run the hello example. Now let's understand what's actually happening inside the worker, because "a worker polls a task queue" is underselling it. There are two separate polling loops running concurrently, and understanding them explains almost every operational question you'll have.

---

## Inside a Worker: Two Polling Loops

When you call `w.Run(worker.InterruptCh())` in [main.go](../main.go), the worker starts two independent long-poll loops against the Temporal server:

**Loop 1 — Workflow Task Loop**
- Polls the server: "any workflow tasks for `hello-task-queue`?"
- Server holds the request open (long-poll) until a task arrives or a timeout
- When a task arrives: spawn a goroutine, run the workflow function (or replay it), send commands back, done
- This loop is CPU-bound: replaying 10k events can take milliseconds, but it's still computation

**Loop 2 — Activity Task Loop**
- Polls the server: "any activity tasks for `hello-task-queue`?"
- When a task arrives: spawn a goroutine, run the activity function
- This loop is I/O-bound: the activity waits on databases, HTTP calls, file writes

The two loops are completely independent. An activity task has no idea what workflow task is running. This is what lets one worker handle both types — and it's also why you can tune them separately with worker options.

> **Go tangent — goroutines and `sync.WaitGroup`**
>
> A goroutine is a lightweight thread managed by the Go runtime — not an OS thread. Starting one costs about 2–8 KB of stack (vs ~1 MB for an OS thread), so you can run hundreds of thousands concurrently. You start a goroutine with the `go` keyword: `go someFunction()`. The calling goroutine keeps running immediately — it doesn't wait.
>
> `sync.WaitGroup` is how you wait for a group of goroutines to finish. The pattern:
> ```go
> var wg sync.WaitGroup
> wg.Add(3)          // "I'm launching 3 goroutines"
> go func() {
>     defer wg.Done() // "this one is done"
>     doWork()
> }()
> // ... launch 2 more ...
> wg.Wait()           // block until Done() called 3 times
> ```
> `defer wg.Done()` is critical — if you return early or panic, the defer still fires and prevents `wg.Wait()` from hanging forever.

> **Go tangent — the closure capture trap**
>
> Look at [cmd/parallel/main.go](../cmd/parallel/main.go). It launches 4 goroutines, one per `SlowWorkflow` job. A common bug:
> ```go
> // BROKEN — all goroutines capture the same 'i' variable
> for i := 0; i < 4; i++ {
>     go func() {
>         fmt.Println(i) // prints 4,4,4,4 (or random race)
>     }()
> }
>
> // CORRECT — each goroutine gets its own copy
> for i := 0; i < 4; i++ {
>     go func(jobID int) {
>         fmt.Println(jobID) // prints 0,1,2,3 (in some order)
>     }(i)
> }
> ```
> In the broken version, the goroutine's closure holds a *reference* to `i`, not a copy. By the time the goroutine runs, the loop has already incremented `i` to 4. Passing `i` as a parameter creates a copy at call time. The repo's `cmd/parallel/main.go` uses the correct pattern for exactly this reason.

---

## Load-Balancing Experiment

Here's a concrete way to see task queue load balancing in action. You need three terminals:

**Terminal A** — first worker:
```bash
go run .
```

**Terminal B** — second worker (same binary, same task queue):
```bash
go run .
```

**Terminal C** — parallel starter:
```bash
go run ./cmd/parallel
```

[cmd/parallel/main.go](../cmd/parallel/main.go) uses a `sync.WaitGroup` to launch 4 goroutines simultaneously, each calling `ExecuteWorkflow` to start a `SlowWorkflow`. Each `SlowWorkflow` runs `SlowActivity`, which sleeps for 5 seconds.

What you'll observe:
- Each worker gets approximately 2 of the 4 jobs
- Total elapsed time: ~5 seconds, not 20 seconds
- The workers' logs show different workflow IDs being processed

If you only had one worker with default settings (max 1 concurrent activity), it would process them serially: 20 seconds total. Two workers at 2 concurrent activities each: 5 seconds. That's the whole point.

**Reading the logs:** Each worker's log line includes the workflow ID. You can tell which worker handled which job. You'll also see foreshadowing of heartbeats: if you kill a worker mid-sleep you'll see "resuming after retry" on the surviving worker — we cover that in Segment 5.

---

## Worker Options Table

When you create a worker, you can tune it:

```go
w := worker.New(c, "hello-task-queue", worker.Options{
    MaxConcurrentActivityExecutionSize:     10,
    MaxConcurrentWorkflowTaskExecutionSize: 10,
    WorkerActivitiesPerSecond:              100,
    TaskQueueActivitiesPerSecond:           1000,
    MaxConcurrentActivityTaskPollers:       2,
})
```

| Option | What it controls | Default | When to change |
|---|---|---|---|
| `MaxConcurrentActivityExecutionSize` | Max activities running at once on this worker | 1000 | Lower if activities are memory-heavy; raise if activities are I/O-bound and fast |
| `MaxConcurrentWorkflowTaskExecutionSize` | Max workflow tasks (replays) running at once | 1000 | Lower if replays are CPU-heavy; rarely needs changing |
| `WorkerActivitiesPerSecond` | Rate limit for this one worker | unlimited | Use when activities call a rate-limited downstream API |
| `TaskQueueActivitiesPerSecond` | Rate limit across *all* workers on this queue | unlimited | Server-enforced cap; use to protect a shared resource |
| `MaxConcurrentActivityTaskPollers` | How many long-poll connections to the server | 2 | Raise if activities complete very fast and the queue is often non-empty |

The most common production tuning: set `MaxConcurrentActivityExecutionSize` based on your activity's resource profile (CPU/memory/connections), then scale horizontally by adding more worker replicas.

---

## Inspecting the Task Queue via CLI

```bash
temporal task-queue describe --task-queue hello-task-queue
```

Sample output:
```
  TaskQueueType  Pollers  BacklogCount  LastAccessTime
  ─────────────  ───────  ────────────  ──────────────────────
  WORKFLOW       2        0             2024-01-15T10:23:45Z
  ACTIVITY       2        0             2024-01-15T10:23:45Z
```

**What each field means:**

- **`Pollers`** — the number of active long-poll connections from workers. Each worker opens 1–`MaxConcurrentActivityTaskPollers` polling connections per loop type. If `Pollers` is 0 for a task type, no worker is listening — tasks will queue up indefinitely.

- **`BacklogCount`** — tasks sitting in the queue that haven't been picked up yet. Normally 0 in a healthy system. A growing backlog means your workers can't keep up and you need more capacity.

- **`LastAccessTime`** — the last time a task was dispatched from this queue. Useful for detecting a dead queue (old timestamp + zero pollers = problem).

**Operational tip:** If your workflow isn't making progress and you can't tell why, run this command first. `Pollers: 0` means no worker is connected — check if your worker crashed, is on the wrong task queue name (typo!), or hasn't been deployed. This is the fastest triage step for "why is my workflow stuck."

```bash
# See all recent workflows
temporal workflow list

# See the event history of a specific workflow
temporal workflow show --workflow-id hello-workflow
```

---

> **Your Project**
>
> Think about the activities your project will run. Are they I/O-bound (network calls, database queries) or CPU-bound (encoding, compression, ML inference)? How many do you expect to run concurrently at peak? Would you run one worker with high `MaxConcurrentActivityExecutionSize`, or multiple workers with lower limits? Would you need `WorkerActivitiesPerSecond` to protect a rate-limited API? Write down your initial worker configuration as a `worker.Options{}` struct — even if the numbers are guesses, the act of choosing forces clarity.

---

## Comprehension Check

1. Why does a worker have two separate polling loops instead of one? What would break if they were merged?
2. In [cmd/parallel/main.go](../cmd/parallel/main.go), why is the loop written as `go func(jobID int){ }(i)` instead of `go func(){ use i }()`?
3. You have 4 workers, each with `MaxConcurrentActivityExecutionSize: 5`. A burst of 30 activity tasks arrives. What happens?
4. You run `temporal task-queue describe` and see `Pollers: 0` for ACTIVITY type but `Pollers: 2` for WORKFLOW type. What does this tell you, and what's the most likely cause?
5. What's the difference between `WorkerActivitiesPerSecond` and `TaskQueueActivitiesPerSecond`? Give a concrete scenario where you'd set one but not the other.

<details>
<summary>Answers</summary>

1. Workflow tasks and activity tasks have fundamentally different execution characteristics — workflow tasks are short (replay + emit commands, typically milliseconds), while activity tasks can run for minutes doing I/O. A merged loop would mean a slow activity blocks workflow task processing, causing workflow task timeouts and stalling orchestration. Separate loops also allow independent tuning: you might want 100 concurrent activities but only 10 concurrent workflow task replays.

2. The closure capture trap: in the broken version, all goroutines close over the same variable `i`. By the time each goroutine executes, the loop has already incremented `i` to 4, so they all see 4. Passing `i` as a function parameter creates a copy of the current value at the time the goroutine is launched, so each goroutine gets its own distinct integer (0, 1, 2, 3).

3. The 4 workers can handle 4×5 = 20 activities concurrently. The first 20 tasks start immediately. The remaining 10 sit in the task queue backlog. As workers complete tasks and free slots, they pick up the queued ones. All 30 eventually complete — nothing is dropped. You'd see `BacklogCount: 10` briefly in `temporal task-queue describe`.

4. Workers are running and polling for workflow tasks, but no worker is polling for activity tasks. The most likely cause: the worker binary registered workflows but forgot to call `w.RegisterActivity(...)`, or a separate "activity worker" process is supposed to exist but hasn't been deployed/started. Workflows will advance but any `ExecuteActivity` call will block indefinitely — they'll show as `ActivityTaskScheduled` with no `ActivityTaskStarted` in the event history.

5. `WorkerActivitiesPerSecond` is a local throttle on one worker — use it when one specific worker pod should limit its own load (e.g., worker A is co-located with a DB and you want to cap its connection rate). `TaskQueueActivitiesPerSecond` is a server-side cap across all workers on that queue — use it when the downstream system (a shared API, a third-party service) has a global rate limit that all your workers together must respect. Example: Stripe limits you to 100 req/s globally — set `TaskQueueActivitiesPerSecond: 90` as a safety margin, regardless of how many worker replicas you run.

</details>

---

← [Segment 2](segment-02-first-workflow.md) | Next: [Segment 4](segment-04-determinism.md) →
