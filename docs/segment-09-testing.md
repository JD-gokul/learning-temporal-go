# Segment 9 — Testing Temporal Code

← [Segment 8](segment-08-timers-continueasnew.md) | Next: [Segment 10](segment-10-production-patterns.md) →

---

Testing Temporal code correctly is one of those things that separates "it works on my laptop" from "I trust this in production." The test suite gives you fast, reproducible, server-free tests with time-skipping. Let's go through every test file in the repo.

---

## Why Use the Test Suite?

Without the test suite, testing a workflow that has a 10-minute timer means waiting 10 minutes. With the suite, the test environment automatically skips time — the timer fires in milliseconds. Without the test suite, activity failures require network errors or real external service failures. With the suite, you mock activities to return exactly the error you want.

**The test suite gives you:**
- No real Temporal server needed
- Milliseconds per test (time-skipping)
- Reproducible results (mocked activities)
- The ability to inject signals, queries, and updates mid-execution
- Panic-safe error reporting (testify's `require` stops the test on first failure)

---

## `WorkflowTestSuite` Anatomy

Every workflow test starts with the same boilerplate:

```go
func TestMyWorkflow(t *testing.T) {
    var ts testsuite.WorkflowTestSuite
    env := ts.NewTestWorkflowEnvironment()

    env.RegisterWorkflow(MyWorkflow)
    env.RegisterActivity(MyActivity)

    env.ExecuteWorkflow(MyWorkflow, inputArg)

    require.True(t, env.IsWorkflowCompleted())
    require.NoError(t, env.GetWorkflowError())

    var result MyResult
    require.NoError(t, env.GetWorkflowResult(&result))
    require.Equal(t, expectedResult, result)
}
```

- `NewTestWorkflowEnvironment()` — creates an isolated test environment with its own fake clock
- `RegisterWorkflow` / `RegisterActivity` — same as in production, needed so the environment knows what to execute
- `ExecuteWorkflow` — runs the workflow synchronously in the test goroutine (not really — it uses coroutines internally, but from your test it looks synchronous)
- `IsWorkflowCompleted()` — returns true if the workflow returned (successfully or with an error)
- `GetWorkflowError()` — returns the workflow's error, or nil if it succeeded
- `GetWorkflowResult(&v)` — deserializes the workflow's return value into `v`

---

## `hello_test.go` Walkthrough

Open [hello_test.go](../hello_test.go).

### `TestHelloWorkflow_HappyPath`

```go
func TestHelloWorkflow_HappyPath(t *testing.T) {
    var ts testsuite.WorkflowTestSuite
    env := ts.NewTestWorkflowEnvironment()

    env.OnActivity(SayHello, mock.Anything, "World").Return("Hello, World!", nil)

    env.RegisterWorkflow(HelloWorkflow)
    env.ExecuteWorkflow(HelloWorkflow, "World")

    require.True(t, env.IsWorkflowCompleted())
    require.NoError(t, env.GetWorkflowError())
    var result string
    require.NoError(t, env.GetWorkflowResult(&result))
    require.Equal(t, "Hello, World!", result)
}
```

`env.OnActivity(SayHello, mock.Anything, "World")` — registers a mock for `SayHello`. The first `mock.Anything` matches the `context.Context` argument (you can't create a real one). `"World"` is an exact match for the `name` parameter. `.Return("Hello, World!", nil)` sets the mock's return value.

> **Go tangent — testify/require vs testify/assert**
>
> Both packages provide assertion functions like `Equal`, `NoError`, `True`. The difference:
> - `require.NoError(t, err)` — if the assertion fails, it calls `t.FailNow()`, which immediately stops the test function (via `runtime.Goexit()`). Subsequent lines don't run.
> - `assert.NoError(t, err)` — if the assertion fails, it calls `t.Fail()`, which marks the test as failed but lets it keep running.
>
> Use `require` for preconditions — things that must be true for the test to make sense. If `IsWorkflowCompleted()` is false, there's no point checking `GetWorkflowError()`. Use `assert` for independent checks where you want to see all failures even if some assertions fail.
>
> `mock.Anything` is a special matcher from `github.com/stretchr/testify/mock` that matches any value. It's the testify equivalent of a wildcard.

### `TestHelloWorkflow_ActivityFails`

```go
func TestHelloWorkflow_ActivityFails(t *testing.T) {
    var ts testsuite.WorkflowTestSuite
    env := ts.NewTestWorkflowEnvironment()

    assertErr := errors.New("something went wrong")
    env.OnActivity(SayHello, mock.Anything, mock.Anything).Return("", assertErr)

    env.RegisterWorkflow(HelloWorkflow)
    env.ExecuteWorkflow(HelloWorkflow, "World")

    require.True(t, env.IsWorkflowCompleted())
    require.Error(t, env.GetWorkflowError())
}
```

Here the mock returns an error. The workflow propagates it. The test verifies that `GetWorkflowError()` returns non-nil. Note: the exact error is wrapped by Temporal's error hierarchy (workflow error → activity error → your error). Use `errors.As` to unwrap specific error types if you need to assert on the error's fields.

---

## `order_test.go` Walkthrough

Open [order_test.go](../order_test.go). These tests are more complex because `OrderWorkflow` has signals, queries, and updates.

### `RegisterDelayedCallback`

```go
env.RegisterDelayedCallback(func() {
    env.SignalWorkflow("AddItem", CartItem{Name: "Apple", Quantity: 1, Price: 1.5})
}, 0)

env.RegisterDelayedCallback(func() {
    handle, err := env.UpdateWorkflow("Checkout", workflowID, "pay")
    require.NoError(t, err)
    var result string
    require.NoError(t, handle.Get(&result))
}, time.Millisecond)
```

`RegisterDelayedCallback(fn, duration)` schedules a callback to fire when the test clock has advanced by `duration` from the start of execution. Duration `0` fires on the first workflow task. `time.Millisecond` fires after 1ms of simulated time.

This is how you sequence interactions without real time passing. The callbacks are queued and fire in order as the test environment advances its internal clock.

### `TestOrderWorkflow_QueryReturnsCurrentState`

After sending signals, the test queries the workflow:

```go
env.RegisterDelayedCallback(func() {
    var cart CartView
    err := env.QueryWorkflow("GetCart", &cart)
    require.NoError(t, err)
    require.Len(t, cart.Items, 2) // verify both items present
}, 2*time.Millisecond)
```

`env.QueryWorkflow` is synchronous — it calls the query handler and returns the result immediately. No real network involved.

### `TestOrderWorkflow_CheckoutEmptyCartRejected`

```go
env.RegisterDelayedCallback(func() {
    env.UpdateWorkflow("Checkout", workflowID, "pay",
        workflow.TestUpdateCallback{
            OnReject: func(err error) {
                var appErr *temporal.ApplicationError
                require.True(t, errors.As(err, &appErr))
                require.Equal(t, "EmptyCart", appErr.Type())
            },
        },
    )
}, 0)
```

`workflow.TestUpdateCallback` lets you inspect the update's lifecycle:
- `OnAccept()` — called when the validator passes and the update is recorded
- `OnReject(err)` — called when the validator returns an error
- `OnComplete(result, err)` — called when the update handler finishes

This is how you assert that the validator correctly rejects invalid state without the update handler running at all.

### Auto-fired timers

When your test runs `OrderWorkflow` and the 10-minute inactivity timer fires, you'll see in the test output:

```
Auto fire timer TimerID 1 TimerDuration 10m0s TimeSkipped 9m57s
```

The test environment saw a 10-minute timer with no other events pending, so it fast-forwarded 9m57s to fire the timer immediately. This is why timer-based workflows test in milliseconds, not minutes.

---

## `activity_test.go` Walkthrough

Open [activity_test.go](../activity_test.go). Activity tests use a separate test environment:

```go
func TestValidatingActivity(t *testing.T) {
    var ts testsuite.WorkflowTestSuite
    env := ts.NewTestActivityEnvironment()
    env.RegisterActivity(ValidatingActivity)

    t.Run("negative input returns NonRetryableApplicationError", func(t *testing.T) {
        _, err := env.ExecuteActivity(ValidatingActivity, -1)
        require.Error(t, err)

        var appErr *temporal.ApplicationError
        require.True(t, errors.As(err, &appErr))
        require.True(t, appErr.NonRetryable())
        require.Equal(t, "InvalidInput", appErr.Type())
    })

    t.Run("zero input returns retryable error", func(t *testing.T) {
        _, err := env.ExecuteActivity(ValidatingActivity, 0)
        require.Error(t, err)

        var appErr *temporal.ApplicationError
        require.False(t, errors.As(err, &appErr)) // not an ApplicationError
    })
}
```

`NewTestActivityEnvironment()` — simpler than the workflow environment. It just executes the activity function directly with a real context. No replay, no history.

`errors.As(err, &appErr)` — unwraps the error chain to find a `*temporal.ApplicationError`. This is how you inspect Temporal-specific error types. `appErr.NonRetryable()` checks the non-retryable flag. `appErr.Type()` returns the type string you passed to `NewNonRetryableApplicationError`.

> **Go tangent — `errors.As` and the error chain**
>
> `errors.As(err, &target)` walks the error chain (unwrapping via `Unwrap()`) until it finds an error assignable to `target`'s type. It's the safe, idiomatic way to extract typed errors from wrapped chains. Compare to `err.(*temporal.ApplicationError)` — a type assertion that panics if the types don't match. Always prefer `errors.As` when you're not sure if the error is exactly that type or might be wrapped.

Subtests in Go (`t.Run("name", func(t *testing.T) { ... })`) let you group related assertions under one test function. Each subtest can fail independently, and you get readable output like `TestValidatingActivity/negative_input_returns_NonRetryableApplicationError`.

---

## `replay_test.go` Walkthrough

Open [replay_test.go](../replay_test.go). This is the most specialized test type.

```go
func TestBrokenWorkflowReplay(t *testing.T) {
    replayer, err := worker.NewWorkflowReplayer()
    require.NoError(t, err)

    // Register the MODIFIED workflow under the ORIGINAL name
    replayer.RegisterWorkflowWithOptions(ModifiedBrokenWorkflow, workflow.RegisterOptions{
        Name: "BrokenWorkflow",
    })

    // Fetch history from a workflow that ran with the original BrokenWorkflow code
    // (fetched from a running server or a saved history file)
    err = replayer.ReplayWorkflowHistory(nil, history)
    require.ErrorContains(t, err, "TMPRL1100")
}
```

**What this proves:** "If we deployed `ModifiedBrokenWorkflow` to production right now, it would break any in-flight `BrokenWorkflow` executions." The test fetches a real event history from a workflow that ran with the old code, then tries to replay it with the new code. The mismatch triggers TMPRL1100.

**When to run this:** Whenever you make changes to a workflow function. You need real event histories — either saved JSON files checked into the repo, or a running dev/staging server with in-flight workflows. In CI, the common pattern is to save event histories as test fixtures.

**`RegisterWorkflowWithOptions` with `Name` override** — this is how you test a renamed function against old history. The original workflow was registered as `"BrokenWorkflow"`, so when replaying its history you must register the replacement under the same name.

---

## When to Use Each Test Type

| Test type | Use for | Key tool |
|---|---|---|
| Workflow test (`NewTestWorkflowEnvironment`) | Orchestration logic: do activities get called? do signals work? does the workflow complete correctly? | `OnActivity` mock, `RegisterDelayedCallback`, time-skipping |
| Activity test (`NewTestActivityEnvironment`) | Activity logic: does it compute the right result? does it return the right error types? | `ExecuteActivity`, `errors.As` |
| Replay test (`NewWorkflowReplayer`) | Deploy safety: will this code change break in-flight workflows? | `ReplayWorkflowHistory`, TMPRL1100 detection |

Don't mock activities in activity tests — you're testing the activity itself. Don't test activity business logic in workflow tests — mock the activity and test only the orchestration. Keep the layers separate.

---

> **Your Project**
>
> Write one workflow test and one activity test for your project, even as pseudocode or skeletons. For the workflow test: what activities would you mock? What input produces what output? For the activity test: what error types should your activity return for different inputs? If your workflow has timers, write a test that verifies the timeout behavior — the test environment will auto-fire the timer in milliseconds, so there's no reason not to test it.

---

## Comprehension Check

1. Why does the test environment auto-fire timers instead of waiting for real time? How does it know it's safe to skip time?
2. In `hello_test.go`, why does `OnActivity` use `mock.Anything` for the context argument instead of a real `context.Context`?
3. What's the difference between `env.GetWorkflowError()` returning non-nil and the actual original error your activity returned? How do you get to the original error?
4. A test for `OrderWorkflow` sends an `AddItem` signal but the cart query still shows 0 items. What's the most likely cause?
5. When would you skip the replay test and when is it mandatory? What risk do you accept by skipping it?

<details>
<summary>Answers</summary>

1. The test environment uses a fake clock that only advances when workflow code explicitly waits (via `workflow.Sleep`, `workflow.NewTimer`, or `sel.Select` with only timer futures pending). When the environment sees that no workflow tasks are ready and the only pending event is a timer, it knows skipping to the timer fire time is safe — nothing else was going to happen between now and then. It's deterministic: if there were pending signals or callbacks, the environment would process those first before advancing the clock.

2. The context argument in activity mocks is `context.Context`, but in a test environment the context is an internal test context, not a predictable value you can create in advance. `mock.Anything` accepts any value for that argument position. Using a real `context.Context` would require constructing exactly the same context the test environment passes internally, which is fragile and unnecessary — you don't care what context it receives, only what it returns.

3. `GetWorkflowError()` returns a `*temporal.WorkflowExecutionError`, which wraps an `*temporal.ActivityError`, which wraps the original error your activity returned. To get to the original error, use `errors.As` to unwrap through the chain: first unwrap `*temporal.ActivityError`, then unwrap your specific error type (e.g., `*temporal.ApplicationError` or your custom error). You can also call `GetWorkflowError().Unwrap().Unwrap()` manually, but `errors.As` is cleaner and handles variable chain depths.

4. The signal was sent with `env.SignalWorkflow("AddItem", item)` but the workflow registered the signal channel as a different name — perhaps `"addItem"` vs `"AddItem"` (case-sensitive). Or the `RegisterDelayedCallback` fired before the workflow had a chance to set up its signal channel, so the signal was delivered before the workflow reached `workflow.GetSignalChannel`. Check that: (a) the signal name matches exactly, (b) the callback fires after the workflow is running (duration > 0), and (c) the test calls `env.ExecuteWorkflow` before registering callbacks.

5. Skip the replay test when you're working on a brand-new workflow that has no in-flight executions (no history to break). It's mandatory whenever you modify an existing workflow that may have running instances — that's any workflow deployed to staging or production. The risk of skipping: you deploy a code change, in-flight workflows hit TMPRL1100 during their next replay, and they're permanently stuck. Recovery requires either rolling back the code or manually terminating and restarting each affected workflow.

</details>

---

← [Segment 8](segment-08-timers-continueasnew.md) | Next: [Segment 10](segment-10-production-patterns.md) →
