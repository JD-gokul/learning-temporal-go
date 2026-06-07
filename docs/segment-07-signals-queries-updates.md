# Segment 7 — Signals, Queries, Updates

← [Segment 6](segment-06-starting-workflows.md) | Next: [Segment 8](segment-08-timers-continueasnew.md) →

---

A workflow is not just a function that runs and returns. It's a long-lived entity you can interact with while it's running. Signals, queries, and updates are the three interaction primitives. Choosing the right one matters — they have very different guarantees.

---

## The Three Primitives at a Glance

| | Signal | Query | Update |
|---|---|---|---|
| **Direction** | Client → Workflow | Client → Workflow | Client → Workflow |
| **Sync/Async** | Async (fire-and-forget) | Sync (request/response) | Sync (request/response) |
| **Return value** | None | Yes (workflow's internal state) | Yes (acknowledgement or rejection) |
| **Recorded in history** | Yes | No | Yes |
| **Can mutate state** | Yes | No (must be read-only) | Yes |
| **Can run activities** | Yes (indirectly, via workflow code) | No | Yes |
| **Use case** | "Add this item to the cart" | "What's in the cart right now?" | "Checkout (validate + commit atomically)" |

---

## `OrderWorkflow` — A Full Walkthrough

Open [workflow.go](../workflow.go) and find `OrderWorkflow`. This is the most feature-rich workflow in the repo. Let's walk it piece by piece.

### The Data Structures

```go
type CartItem struct {
    Name     string
    Quantity int
    Price    float64
}

type CartView struct {
    Items    []CartItem
    Total    float64
    Customer string
}
```

> **Go tangent — exported fields and JSON serialization**
>
> In Go, a field name starting with a capital letter is "exported" — it's visible outside the package. A lowercase field is "unexported" — private to the package. This matters critically in Temporal: when Temporal serializes your struct to send it across the wire (or store it in history), it uses `encoding/json` under the hood. JSON serialization silently ignores unexported fields. So `CartItem{name: "apple"}` would serialize to `{}` — the name disappears. Always use capital letters for struct fields you intend to pass through Temporal: as workflow/activity inputs, outputs, signal payloads, query results, or update arguments.

### Query Handler

```go
err := workflow.SetQueryHandler(ctx, "GetCart", func() (CartView, error) {
    return CartView{Items: cart, Total: total, Customer: customerID}, nil
})
```

Queries are **read-only** snapshots. The handler runs on the worker that processed the most recent workflow task — Temporal routes query requests to a live worker, not the server. Constraints:
- Cannot call `ExecuteActivity` (no side effects)
- Cannot call `workflow.Sleep` (no yielding)
- Must return quickly — it runs synchronously on the workflow goroutine
- Not recorded in history — no audit trail

Use queries when the caller needs current state but doesn't need to change anything: status pages, dashboards, "what's in my cart" endpoints.

### Update Handler

```go
err := workflow.SetUpdateHandlerWithOptions(ctx, "Checkout",
    func(ctx workflow.Context, _ string) (string, error) {
        // validator already ran — cart is valid
        // now run the real payment activity
        err := workflow.ExecuteActivity(ctx, ChargeCustomer, customerID, total).Get(ctx, nil)
        checkoutDone = true
        return "charged", err
    },
    workflow.UpdateHandlerOptions{
        Validator: func(ctx workflow.Context, _ string) error {
            if len(cart) == 0 {
                return temporal.NewNonRetryableApplicationError("cart is empty", "EmptyCart", nil)
            }
            return nil
        },
    },
)
```

Updates are the newest primitive (Temporal 1.21+). They give you:
- **Validation phase:** runs first, synchronously, before the update is recorded in history. If the validator returns an error, the update is rejected and nothing is written to history — clean.
- **Handler phase:** runs after validation succeeds. Can execute activities, mutate state. The result (or error) is returned to the caller.
- **Atomicity:** the caller can't observe a state between "validated" and "applied" — it either fully commits or fully rejects.

**Important nuance:** `c.UpdateWorkflow(ctx, ...)` returns a handle and a submission error. The submission error only means "I delivered the update." The real acceptance/rejection comes from `handle.Get(ctx, &result)`:

```go
handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
    WorkflowID: workflowID,
    UpdateName: "Checkout",
    Args:       []interface{}{"pay"},
})
// err here = network/delivery error only
var result string
err = handle.Get(ctx, &result) // THIS is where rejection surfaces
```

### Signal Channel

```go
addItemCh := workflow.GetSignalChannel(ctx, "AddItem")
```

Signals are one-way messages. The sender doesn't wait for a response. They're recorded in history (so they're durable — if the worker dies before processing them, the signal is still there). The workflow receives them by reading from the channel.

### The Selector Loop

```go
for !checkoutDone {
    sel := workflow.NewSelector(ctx)
    sel.AddReceive(addItemCh, func(c workflow.ReceiveChannel, more bool) {
        var item CartItem
        c.Receive(ctx, &item)
        cart = append(cart, item)
        total += item.Price * float64(item.Quantity)
    })
    sel.AddFuture(workflow.NewTimer(ctx, 10*time.Minute), func(f workflow.Future) {
        checkoutDone = true // timeout — abandon the cart
    })
    sel.Select(ctx) // block until one case fires
}
```

> **Go tangent — why you can't use Go's `select` statement in workflow code**
>
> Go's `select` statement non-deterministically picks a ready case when multiple are ready simultaneously. In workflow code, if two cases (signal received AND timer fired) are both ready at the same time, `select` might pick either one — and on replay it might pick the *other* one. Different choice = different state = TMPRL1100.
>
> `workflow.NewSelector` is Temporal's deterministic replacement. When multiple cases are ready, it always picks in registration order (the order you called `AddReceive`/`AddFuture`). This is deterministic — replay always makes the same choice. You pay a small ergonomic cost (more verbose) for a critical correctness guarantee.

**The main loop pattern:** A fresh `Selector` is created each iteration. This is intentional — you want to re-register both cases each time, not reuse a stale selector with a fired future. The loop continues until either checkout succeeds or the 10-minute timer fires.

**Single-threaded concurrency:** Notice there are no goroutines, no mutexes, no `sync.Map`. The workflow is entirely single-threaded from a logical standpoint. Signal handlers, update handlers, and the main loop all run on the same "thread" (workflow coroutine). The SDK guarantees they don't interleave. No races. No deadlocks. This is the "workflow as actor" model.

---

## `cmd/order` Demo: The Six-Step Sequence

Open [cmd/order/main.go](../cmd/order/main.go). The demo shows the full interaction lifecycle:

```
1. Start OrderWorkflow
2. Query "GetCart" → empty cart {"Items":[], "Total":0}
3. Update "Checkout" → rejected: "cart is empty"
4. Signal "AddItem" → {Name: "Apple", Quantity: 2, Price: 1.50}
5. Signal "AddItem" → {Name: "Banana", Quantity: 1, Price: 0.75}
6. Query "GetCart" → {"Items": [...], "Total": 3.75}
7. Update "Checkout" → accepted, ChargeCustomer runs, workflow completes
```

Run it:

```bash
# Terminal A: worker
go run .

# Terminal B: demo
go run ./cmd/order
```

Watch the output carefully. The rejection from step 3 shows the validator in action — the update was rejected before `ChargeCustomer` ever ran. The history in the Web UI will show the rejected update and then the successful one.

---

## `order_test.go` — Testing Interactions

Open [order_test.go](../order_test.go). The tests use `RegisterDelayedCallback` to inject signals and updates at specific points during the test execution:

```go
env.RegisterDelayedCallback(func() {
    env.SignalWorkflow("AddItem", CartItem{Name: "Apple", Quantity: 1, Price: 1.0})
}, 0)

env.RegisterDelayedCallback(func() {
    handle, err := env.UpdateWorkflow("Checkout", "", "pay")
    require.NoError(t, err)
    // ...
}, time.Millisecond)
```

`RegisterDelayedCallback` fires after the test environment has run for the specified duration. Duration 0 fires on the first workflow task. This lets you sequence "send signal → wait → send update → verify result" without real time passing.

The `TestUpdateCallback` pattern lets you inspect update lifecycle:

```go
handle, err := env.UpdateWorkflow("Checkout", "", updateID,
    workflow.TestUpdateCallback{
        OnAccept:   func() { accepted = true },
        OnReject:   func(err error) { rejected = true; rejectErr = err },
        OnComplete: func(result interface{}, err error) { completed = true },
    },
)
```

---

## Workflow as Actor

Step back and look at `OrderWorkflow` conceptually. It has:
- A unique identity (the `WorkflowID` = `"order-<customerID>"`)
- Private state (the `cart` slice, `total`, `checkoutDone` flag)
- A message inbox (the signal channel, update handler)
- Behavior in response to messages (add item, checkout)
- A lifecycle (born when started, alive during shopping, dead after checkout or timeout)

This is exactly the actor model. The WorkflowID is the actor's address. Signals and updates are messages. The workflow loop is the message handler. The difference from traditional actors: the state and message history are durably persisted, so the actor can survive worker crashes and still process all in-flight messages.

---

> **Your Project**
>
> Does your workflow need to receive events after it starts? If yes: are those events fire-and-forget (signal) or do callers need confirmation (update)? Does anything need to read current state without modifying it (query)? Sketch the signal/query/update interface for your workflow — what names, what payloads, what return values. If your workflow has a "checkout" equivalent (a terminal action that validates state before committing), that's a strong candidate for an update with a validator.

---

## Comprehension Check

1. You have a query handler that calls `workflow.ExecuteActivity`. The test panics. Why? What's the fix?
2. A client calls `c.UpdateWorkflow(...)` and gets back `err == nil`. Does this mean the update was accepted by the workflow? Explain.
3. Why does `OrderWorkflow` create a new `workflow.NewSelector` on each loop iteration instead of creating one before the loop and reusing it?
4. `CartItem` has exported fields (`Name`, `Quantity`, `Price`). What would happen if they were lowercase? Would you see a compile error or a runtime bug?
5. A signal arrives while the workflow is in the middle of executing an update handler. In what order are they processed? Why is there no race condition?

<details>
<summary>Answers</summary>

1. Queries must be read-only and synchronous — they run on the workflow goroutine during a workflow task and cannot yield control or schedule new work. Calling `workflow.ExecuteActivity` inside a query handler tries to schedule an activity (which requires yielding), violating the read-only constraint. The fix: queries should only read from in-memory state (`cart`, `total`, etc.) that the workflow maintains as it runs. If you need derived data, compute it from in-memory state, don't fetch it live.

2. No. `err == nil` from `c.UpdateWorkflow` only means the update was successfully delivered to the server (and from there to the workflow). The workflow's validator hasn't run yet. The actual acceptance or rejection is surfaced through `handle.Get(ctx, &result)` — that's where you get the validator's error if the cart was empty, or the handler's result if checkout succeeded. This two-phase design lets you do non-blocking submission (fire the update, get a handle, check result later).

3. Once a `Selector` case fires (a future completes or a channel receives), that case's future/channel is consumed and won't fire again. If you created the selector before the loop, after the first iteration the timer future would be permanently "fired" — it would never block again. A fresh selector each iteration correctly re-creates both the signal-receive case and a new 10-minute timer, giving a fresh 10-minute window after each item is added.

4. You'd get a silent runtime bug, not a compile error. Go's `encoding/json` (which Temporal uses for serialization) silently skips unexported fields — they serialize to nothing. An `AddItem` signal with `CartItem{name: "apple", quantity: 2}` would arrive at the workflow as `CartItem{Name: "", Quantity: 0, Price: 0}` — an empty item. The workflow would "work" (no panic, no error) but would add zero-value items to the cart, producing wrong totals with no indication of what went wrong.

5. The workflow SDK's execution model is single-threaded at the logical level — only one handler runs at a time. If the update handler is running when a signal arrives, the signal is queued on the signal channel. After the update handler completes and the workflow's coroutine yields back to the selector, the selector sees the queued signal and processes it on the next iteration. There's no race because there's no actual parallelism — the "concurrency" is cooperative, not preemptive. This is exactly why no mutexes are needed.

</details>

---

← [Segment 6](segment-06-starting-workflows.md) | Next: [Segment 8](segment-08-timers-continueasnew.md) →
