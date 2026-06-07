# Segment 8 — Timers, ContinueAsNew, Child Workflows

← [Segment 7](segment-07-signals-queries-updates.md) | Next: [Segment 9](segment-09-testing.md) →

---

Temporal is designed for long-running work. "Long-running" can mean 10 minutes, 10 days, or 10 years. This segment covers the tools that make indefinitely-running workflows practical: timers that don't block goroutines, `ContinueAsNew` to prevent history bloat, and child workflows for composing complex orchestrations.

---

## Timer Mechanics

### `workflow.Sleep` vs `time.Sleep`

```go
// In a workflow function:
workflow.Sleep(ctx, 10*time.Minute)  // CORRECT
time.Sleep(10 * time.Minute)         // BROKEN
```

When you call `workflow.Sleep(ctx, 10*time.Minute)`:
1. The SDK emits a `ScheduleTimer` command to the Temporal server
2. The workflow's coroutine is suspended immediately — the goroutine is freed
3. The worker can process other workflow tasks, other activities — it's not blocked
4. After 10 minutes, the Temporal server fires a `TimerFired` event
5. The next workflow task delivery wakes up the coroutine right after `workflow.Sleep`

When you call `time.Sleep(10 * time.Minute)` in a workflow:
- The OS goroutine sleeps for real
- The goroutine is tied up for 10 minutes, during which the worker can't use it for other tasks
- The Temporal server has a workflow task heartbeat timeout — if the workflow task doesn't complete within that window, the server assumes the worker died and reschedules the task
- The rescheduled task replays the workflow… which hits `time.Sleep` again… which causes another task timeout → infinite loop → your workflow task oscillates between "timed out" and "started" forever, poisoning a worker thread

This is not a theoretical risk. It happens in production and is extremely hard to debug when you don't know what to look for.

### Timer Patterns

**Plain delay:**
```go
workflow.Sleep(ctx, 24*time.Hour) // wait until tomorrow
```

**Race: deadline vs work (which comes first?):**
```go
sel := workflow.NewSelector(ctx)
actFuture := workflow.ExecuteActivity(ctx, SlowActivity)
timerFuture := workflow.NewTimer(ctx, 5*time.Minute)

sel.AddFuture(actFuture, func(f workflow.Future) {
    f.Get(ctx, &result) // activity won
})
sel.AddFuture(timerFuture, func(f workflow.Future) {
    timedOut = true // deadline won
})
sel.Select(ctx)
```

**Cancellable timer:**
```go
timerCtx, cancelTimer := workflow.WithCancel(ctx)
timerFuture := workflow.NewTimer(timerCtx, 1*time.Hour)
// ... later, if we want to cancel before it fires:
cancelTimer()
```

Cancellable timers are useful in "cancel if condition changes" patterns — e.g., start a 1-hour reminder timer, but cancel it if the user completes the action before the hour is up.

---

## The 50k Event Cap Problem

Every interaction with a workflow adds events to its history:
- Workflow start: ~3 events
- Each activity execution: ~3–5 events
- Each signal: ~2 events
- Each timer: ~2 events
- Each workflow task: ~3 events

For a workflow that receives a steady stream of signals:
- 10,000 signals × ~3 events each = 30,000 events
- Replay time grows linearly with history size — at 50k events, replay can take seconds
- Temporal's hard cap: ~50,000 events. Workflows that hit the cap are stuck.

For "forever workflows" — order tracking, subscription management, IoT device streams — you will hit this cap unless you plan for it.

---

## ContinueAsNew

`ContinueAsNew` is Temporal's solution. It:
1. Ends the current workflow run
2. Atomically starts a fresh run with the same `WorkflowID` but a new `RunID`
3. Passes your current in-memory state as the new run's input
4. The new run has history starting from zero

From the outside, it looks like one continuous workflow. From the inside, it's a chain of runs, each with a bounded history.

```go
return workflow.NewContinueAsNewError(ctx, LongOrderWorkflow, customerID, cart)
```

You return this special error from the workflow function. That's the mechanism — `ContinueAsNew` is a return value, not a function call that blocks.

---

## `LongOrderWorkflow` Walkthrough

Open [workflow.go](../workflow.go) and find `LongOrderWorkflow`. It's the same as `OrderWorkflow` but with a history cap:

```go
const itemsPerRun = 5

func LongOrderWorkflow(ctx workflow.Context, customerID string, cart []CartItem) (string, error) {
    itemsProcessed := 0
    addItemCh := workflow.GetSignalChannel(ctx, "AddItem")
    checkoutCh := workflow.GetSignalChannel(ctx, "Checkout")

    for {
        if itemsProcessed >= itemsPerRun {
            // Drain any pending signals before continuing-as-new
            for {
                var item CartItem
                if !addItemCh.ReceiveAsync(&item) {
                    break
                }
                cart = append(cart, item)
            }
            return workflow.NewContinueAsNewError(ctx, LongOrderWorkflow, customerID, cart)
        }

        sel := workflow.NewSelector(ctx)
        sel.AddReceive(addItemCh, func(c workflow.ReceiveChannel, more bool) {
            var item CartItem
            c.Receive(ctx, &item)
            cart = append(cart, item)
            itemsProcessed++
        })
        sel.AddReceive(checkoutCh, func(c workflow.ReceiveChannel, more bool) {
            // ... handle checkout ...
        })
        sel.Select(ctx)
    }
}
```

**The drain loop before `ContinueAsNew`** — this is critical and easy to forget. Signals are buffered in the channel. If you return `ContinueAsNew` while signals are pending in the channel buffer, those signals are lost — the new run starts fresh and the buffered signals are gone. The `ReceiveAsync` loop drains all pending signals into `cart` before triggering the continuation.

**The `cart` passed forward** — the new run's input includes the accumulated cart items. The customer's state survives the run boundary.

### The Demo

```bash
# Terminal A: worker
go run .

# Terminal B: long order demo
go run ./cmd/longorder
```

[cmd/longorder/main.go](../cmd/longorder/main.go) sends 12 `AddItem` signals. With `itemsPerRun = 5`, you'll see `ContinueAsNew` trigger at items 5 and 10. Watch the RunID change in the logs — that's the boundary between runs. The final run has a short history (`history length: 7 events`) even though the workflow processed 12 items total. All 12 items are still in the cart because they were carried forward as input.

---

## Child Workflows

A child workflow is a workflow started from inside another workflow:

```go
cwo := workflow.ChildWorkflowOptions{
    WorkflowID: "sub-task-" + taskID,
}
childCtx := workflow.WithChildOptions(ctx, cwo)
err := workflow.ExecuteChildWorkflow(childCtx, ProcessTask, taskInput).Get(ctx, nil)
```

Child workflows are useful when:
- The sub-task has its own retries, timers, and complex multi-step logic (use a child workflow, not an activity)
- You want to run many sub-tasks in parallel with independent histories
- You need the sub-task to survive the parent crashing (via `ParentClosePolicy: Abandon`)

**`ParentClosePolicy`** controls what happens to the child when the parent terminates:
- `Terminate` (default) — parent dies → child is killed
- `Abandon` — parent dies → child continues running independently
- `RequestCancel` — parent dies → child gets a cancellation signal

### Activities vs Children Decision Table

| | Activity | Child Workflow |
|---|---|---|
| Has its own steps / retries / timers | No — single function | Yes |
| Shares event history with parent | No — separate | No — separate |
| Can run in parallel with other children | Yes (via goroutines + futures) | Yes |
| Can survive parent termination | No | Yes (with Abandon policy) |
| Appropriate for | I/O, external calls, single operations | Sub-orchestrations, complex multi-step tasks |
| Performance overhead | Low | Medium (more events, more history) |

**The rule of thumb:** if the sub-task is a single I/O operation, use an activity. If the sub-task is itself a multi-step workflow with error handling and timers, use a child workflow.

---

> **Your Project**
>
> Three questions:
> 1. **Run forever?** Does any of your workflows need to keep running indefinitely (subscription, device management, per-user state machine)? If yes, estimate how many signals/events per day and project when you'd hit the 50k cap. Plan a `ContinueAsNew` boundary.
> 2. **History compaction:** What state do you need to carry forward across `ContinueAsNew` boundaries? Can you summarize/compress it (e.g., totals instead of line items) or do you need the full history?
> 3. **Sub-tasks:** Are any of your activities actually multi-step processes with their own retries and timers? Those are children, not activities.

---

## Comprehension Check

1. Explain what happens at the OS goroutine level when `time.Sleep(10 * time.Minute)` is called inside a workflow function. Why does this cascade into a problem?
2. In `LongOrderWorkflow`, why is the drain loop (`ReceiveAsync`) before `ContinueAsNew` necessary? What concretely happens if you omit it?
3. What's the difference between the RunID and the WorkflowID when `ContinueAsNew` is called?
4. You have a parent workflow that starts 10 child workflows in parallel and then terminates itself. With `ParentClosePolicy: Abandon`, what happens to the children?
5. An activity runs for 5 minutes and does complex multi-step work internally (calling 3 different APIs in sequence). Should you refactor this into a child workflow? What's the key question to ask?

<details>
<summary>Answers</summary>

1. `time.Sleep(10 * time.Minute)` parks the OS goroutine for real — the Go scheduler cannot run other code on that goroutine's thread slot. Meanwhile, the Temporal server has a workflow task heartbeat timeout (default 10 seconds). Since the goroutine is sleeping and not completing the workflow task, the server concludes the worker is dead and schedules a new workflow task. A new goroutine picks it up, replays the workflow, hits `time.Sleep` again, and the cycle repeats — the workflow task oscillates between scheduled and timed-out forever, consuming worker threads and making no progress.

2. Signals sent to the workflow are buffered in the channel even before the workflow reads them. If you call `ContinueAsNew` while signals are sitting in the buffer, those signals are lost — the new run starts fresh with an empty signal channel and no memory of the buffered signals. The `ReceiveAsync` drain loop processes all pending signals into the `cart` slice before triggering the continuation, so every signal is incorporated into the forwarded state.

3. The WorkflowID stays the same across `ContinueAsNew` — it's the stable business identity of the workflow. The RunID changes with each continuation — it uniquely identifies one specific run (one history). If you query the workflow by WorkflowID, you get the current run. If you need to reference a specific historical run, you use the RunID. This is why watching the RunID change in `cmd/longorder` logs is the visible sign that continuation happened.

4. With `ParentClosePolicy: Abandon`, the 10 child workflows become independent executions — they continue running to completion on their own, regardless of the parent's state. They still have their own event histories and can be queried/signaled by their WorkflowIDs. This is useful for "fire-and-forget sub-tasks where results don't need to be reported back to the parent." If you used `Terminate` (default), all 10 children would be killed when the parent terminates.

5. The key question: "Does this sub-task need its own retry policy, timers, or multi-step orchestration logic?" If the 3 API calls have different retry strategies, or if there's a timer between them, or if the failure of API 2 requires compensating logic from API 1 — that's child workflow territory. If all 3 calls share the same retry policy and are logically one atomic unit, keep it as an activity. Activities are cheaper (fewer events, less overhead) and simpler to reason about. Reserve child workflows for genuine sub-orchestrations.

</details>

---

← [Segment 7](segment-07-signals-queries-updates.md) | Next: [Segment 9](segment-09-testing.md) →
