# Segment 2 — Your First Workflow + Activity

← [Segment 1](segment-01-mental-model.md) | Next: [Segment 3](segment-03-workers-queues.md) →

---

Let's read actual code. Open [activity.go](../activity.go) and [workflow.go](../workflow.go) side by side. This segment walks every line you need to understand before running `go run .` for the first time.

---

## The Activity: `SayHello`

Activities are the workhorses — they do the real I/O, the database calls, the HTTP requests. In the repo, the simplest one is `SayHello`:

```go
func SayHello(ctx context.Context, name string) (string, error) {
    return fmt.Sprintf("Hello, %s!", name), nil
}
```

That's it. No Temporal imports. No special interfaces. It's just a Go function.

> **Go tangent — multiple return values + the error type**
>
> Go functions can return multiple values, and the convention is: the last return value is always `error`. The `error` type is a built-in interface — any type with an `Error() string` method satisfies it. When there's no error, you return `nil` (the zero value of any interface or pointer). So `(string, error)` means "I'll give you a string, and tell you if something went wrong." The caller *must* check the error — Go won't let you ignore it at compile time (well, you can with `_`, but you shouldn't).

> **Go tangent — `fmt.Sprintf` vs `fmt.Errorf`**
>
> `fmt.Sprintf` formats a string and *returns* it. `fmt.Errorf` formats a string and *returns an error*. Both use the same `%s`, `%d`, `%v` verbs. So `fmt.Sprintf("Hello, %s!", name)` gives you `"Hello, Alice!"` as a `string`, while `fmt.Errorf("invalid input: %s", name)` gives you an `error` you can return. A common pattern: `return "", fmt.Errorf("SayHello failed: %w", err)` — the `%w` verb wraps the original error so callers can unwrap it with `errors.Is` or `errors.As`.

---

## The Workflow: `HelloWorkflow`

Open [workflow.go](../workflow.go) and find `HelloWorkflow`:

```go
func HelloWorkflow(ctx workflow.Context, name string) (string, error) {
    ao := workflow.ActivityOptions{
        StartToCloseTimeout: 10 * time.Second,
    }
    ctx = workflow.WithActivityOptions(ctx, ao)

    var result string
    err := workflow.ExecuteActivity(ctx, SayHello, name).Get(ctx, &result)
    if err != nil {
        return "", err
    }
    return result, nil
}
```

Walk through it line by line:

**`workflow.ActivityOptions`** — a struct that configures how this activity should run. The most important field right now is `StartToCloseTimeout`: if the activity takes longer than 10 seconds from start to completion, Temporal kills it and retries.

> **Go tangent — struct literals with fields**
>
> `workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second}` is a struct literal. You're creating a value of type `workflow.ActivityOptions` and setting only the fields you care about. Unset fields get their zero values (`0`, `""`, `nil`, `false`). This is the standard Go way to configure things — no builder pattern, no fluent interface, just a struct. `time.Second` is a constant of type `time.Duration` (which is just `int64` nanoseconds under the hood), so `10 * time.Second` is 10 seconds.

**`ctx = workflow.WithActivityOptions(ctx, ao)`** — this bakes the options into the context. Any `ExecuteActivity` call using this `ctx` will pick up those options. It's a pure function; it returns a new context, it doesn't modify the old one.

> **Go tangent — `workflow.Context` vs `context.Context`**
>
> Standard Go uses `context.Context` for cancellation and deadlines. Temporal uses its own `workflow.Context` inside workflow functions. They look the same but are completely different types. The reason: `context.Context` uses goroutines and channels under the hood — both are non-deterministic. Temporal's `workflow.Context` is implemented entirely in user-space, in a way that replays correctly. You *cannot* pass a `workflow.Context` where a `context.Context` is expected and vice versa. Activities get a real `context.Context` because they run as normal Go code.

**`workflow.ExecuteActivity(ctx, SayHello, name)`** — schedules the activity. Returns a `workflow.Future` — a handle to work that hasn't finished yet.

**`.Get(ctx, &result)`** — blocks until the activity completes and deserializes the result into `result`.

> **Go tangent — `&pointer` (pass by reference for `.Get`)**
>
> In Go, `&result` gives you the *address* of the variable `result` — a pointer to it. `.Get` needs a pointer because it has to write into your variable. Without `&`, you'd pass a copy of the current (empty) string, `.Get` would write to that copy, and your original `result` would stay empty. Whenever you see a function take `interface{}` or `any` and you need it to fill in a value, you pass `&yourVariable`. This is the same pattern as `json.Unmarshal(data, &v)`.

---

## The Worker: `main.go`

Open [main.go](../main.go). This is what creates the worker process:

```go
c, err := client.Dial(client.Options{})
if err != nil {
    log.Fatalln("unable to create Temporal client", err)
}
defer c.Close()

w := worker.New(c, "hello-task-queue", worker.Options{})

w.RegisterWorkflow(HelloWorkflow)
w.RegisterActivity(SayHello)
// ... other registrations ...

err = w.Run(worker.InterruptCh())
if err != nil {
    log.Fatalln("unable to start Worker", err)
}
```

**`client.Dial`** — opens a gRPC connection to the Temporal server (defaults to `localhost:7233`). Returns a `client.Client` you use for the whole process lifetime.

**`defer c.Close()`** — `defer` runs when the surrounding function returns. This ensures the connection is cleaned up even if something panics. Pattern: always defer cleanup right after acquiring the resource.

**`worker.New(c, "hello-task-queue", worker.Options{})`** — creates a worker that polls the `"hello-task-queue"` task queue on the Temporal server.

**`w.RegisterWorkflow` / `w.RegisterActivity`** — registers the functions by name. When Temporal sends a task saying "run HelloWorkflow," the worker looks up the registered function and executes it.

**`w.Run(worker.InterruptCh())`** — starts the worker and blocks until shutdown.

> **Go tangent — channels and `worker.InterruptCh()`**
>
> A channel is a typed pipe between goroutines. You send a value in with `ch <- value` and receive with `value := <-ch`. `worker.InterruptCh()` returns a `chan interface{}` that gets a value sent into it when the OS delivers SIGINT or SIGTERM (i.e., you press Ctrl+C or the process manager stops the container). `w.Run(...)` internally selects on that channel alongside its polling loops. When the interrupt arrives, it stops polling, finishes in-flight tasks, and returns — a clean shutdown. If you passed `nil`, there'd be no way to stop the worker gracefully.

---

## The Starter: `cmd/starter/main.go`

Open [cmd/starter/main.go](../cmd/starter/main.go):

```go
c, err := client.Dial(client.Options{})
// ...
we, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{
    ID:        "hello-workflow",
    TaskQueue: "hello-task-queue",
}, "HelloWorkflow", "World")
// ...
var result string
err = we.Get(context.Background(), &result)
fmt.Println("Workflow result:", result)
```

A few things to notice:

- **`client.StartWorkflowOptions{ID: "hello-workflow", TaskQueue: "hello-task-queue"}`** — the `ID` is a business key, not a random UUID. Same ID = same workflow execution (dedup). The `TaskQueue` tells Temporal which worker pool should pick this up.

- **`"HelloWorkflow"` as a string** — the starter passes the workflow name as a string, not a function reference. This is intentional: the starter binary doesn't import the worker package. Decoupling the trigger from the worker means you can deploy them separately. The worker knows what `"HelloWorkflow"` is because it called `w.RegisterWorkflow(HelloWorkflow)`, which registers the function under its own name.

- **`we.Get(context.Background(), &result)`** — this blocks until the workflow completes and returns the result. In a production HTTP handler you'd return the `WorkflowID` immediately (HTTP 202) and let the client poll — but for this demo, blocking is fine.

---

## Running It

Open two terminals:

**Terminal A** (the worker):
```bash
cd Temporal_Tries
go run .
```
You should see log lines about polling starting.

**Terminal B** (the starter):
```bash
go run ./cmd/starter
```
You should see: `Workflow result: Hello, World!`

---

## Reading the Web UI Event History

Go to `http://localhost:8233` → find your `hello-workflow` execution → click it.

You'll see an event history like this:

| Event | What it means |
|---|---|
| `WorkflowExecutionStarted` | The server received the start request and created the execution |
| `WorkflowTaskScheduled` | Server assigned a workflow task — time to run workflow code |
| `WorkflowTaskStarted` | A worker picked up the task |
| `WorkflowTaskCompleted` | Worker ran workflow code, emitted commands (schedule activity) |
| `ActivityTaskScheduled` | Server received the "schedule SayHello" command |
| `ActivityTaskStarted` | A worker picked up the activity task |
| `ActivityTaskCompleted` | Activity returned `"Hello, World!"` |
| `WorkflowTaskScheduled/Started/Completed` | Worker ran workflow code again, saw activity result, returned |
| `WorkflowExecutionCompleted` | Workflow returned with result |

This is the event history that makes Temporal fault-tolerant. If the worker dies after `ActivityTaskStarted` but before `ActivityTaskCompleted`, Temporal reschedules the activity. Nothing is lost.

---

> **Your Project**
>
> Sketch the function signature of your first workflow. What inputs does it need? What does it return? What activities would it call, and what I/O do those activities need to do? Write it out in pseudocode or actual Go — it doesn't have to compile yet. The goal is to identify: what's orchestration logic (belongs in the workflow function) and what's side-effect logic (belongs in an activity).

---

## Comprehension Check

1. Why does `HelloWorkflow` use `workflow.Context` instead of `context.Context`, even though they look similar?
2. What would happen if you passed `result` instead of `&result` to `.Get(ctx, result)`?
3. Why does `cmd/starter/main.go` pass `"HelloWorkflow"` as a string instead of a direct function reference?
4. What does `defer c.Close()` guarantee, and why is `defer` used instead of putting `c.Close()` at the end of main?
5. Looking at the event history, which event tells you the activity *actually ran* on a worker (not just that it was scheduled)?

<details>
<summary>Answers</summary>

1. `workflow.Context` is a Temporal-specific type implemented entirely in user-space to be replay-safe. The standard `context.Context` uses goroutines and channels internally, which are non-deterministic — if workflow code used them, different executions of the same history could take different branches, breaking the replay guarantee that makes Temporal fault-tolerant.

2. `.Get` takes an `interface{}` and uses reflection to write the result into it. If you pass `result` (the string value), `.Get` gets a copy — it writes into that copy and your original variable stays empty. You'd see an empty result string. Passing `&result` gives `.Get` the address of your variable so it can write directly into it, the same pattern as `json.Unmarshal`.

3. The starter binary is a separate process that doesn't need to import the worker package (and all its dependencies). Decoupling via string name means you can deploy the worker and the starter independently, and a starter in Python or Java can trigger the same Go workflow. The worker registered the function under its own name via `w.RegisterWorkflow(HelloWorkflow)`.

4. `defer` guarantees `c.Close()` runs when the `main` function returns, regardless of how it returns — normal exit, early `return`, or a recovered panic. Putting `c.Close()` at the end of `main` would skip it if there's an early `return` or `log.Fatalln` call before it (which there are, for error cases).

5. `ActivityTaskStarted` tells you a worker actually polled and picked up the activity. `ActivityTaskScheduled` only means the server put the task in the queue — it might sit there indefinitely if no worker is running. `ActivityTaskCompleted` tells you it finished successfully.

</details>

---

← [Segment 1](segment-01-mental-model.md) | Next: [Segment 3](segment-03-workers-queues.md) →
