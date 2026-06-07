# Learning Temporal with Go — A Hands-On Guide

![Go](https://img.shields.io/badge/Go-1.26-blue)
![Temporal SDK](https://img.shields.io/badge/Temporal_SDK-v1.44-blueviolet)
![License](https://img.shields.io/badge/license-MIT-green)

This repo is a **complete, self-contained learning guide** for [Temporal](https://temporal.io/) using Go. You learn by reading short explanations, running real code, and building something *you* care about.

Every concept is demonstrated with working code in this repo. No external links required to follow along.

---

## Before You Start — Pick Your Project

The guide works best when every concept you learn gets immediately applied to a project you want to build. Before reading Segment 0:

**Write your project idea here (fork this repo and fill this in):**

```
My project: ________________________________________________

What it does: ______________________________________________

Why I'm building it: _______________________________________
```

Not sure what to build? Here are some ideas:

| Project | Main Temporal concepts used |
|---|---|
| Scheduled S3 file cleanup | Timers, activities, heartbeats |
| Order processing with approval | Signals, queries, long-running workflow |
| Notification dispatcher (email/Slack) | Fan-out, error taxonomy, dedup |
| Data pipeline with compensation | Activities, compensation pattern, retry |
| User onboarding (wait for email link) | Signals, timers, ContinueAsNew |
| Background job runner with status | Child workflows, queries |

Don't overthink it — pick anything. You can change it later.

---

## Prerequisites

- macOS or Linux (Windows works too but commands may differ)
- [Go 1.21+](https://go.dev/dl/)
- [Homebrew](https://brew.sh/) (macOS) — for installing the Temporal CLI
- No prior Temporal knowledge required
- Basic programming experience helpful. **New to Go?** The guide covers Go fundamentals as they appear.

---

## Quick Setup

```bash
# 1. Install the Temporal CLI (includes a local dev server + Web UI)
brew install temporal

# 2. Clone this repo
git clone <this-repo-url>
cd Temporal_Tries

# 3. Install Go dependencies
go mod tidy

# 4. Start the local Temporal dev server
#    (leave this running in a terminal — gRPC on :7233, Web UI on :8233)
temporal server start-dev

# 5. Verify everything works
#    Terminal A (keep running):
go run .

#    Terminal B:
go run ./cmd/starter
# Expected: "Workflow result: Hello, World!"
```

Open **http://localhost:8233** to see the Temporal Web UI. You should see a completed workflow called `hello-workflow-1`.

---

## How to Use This Guide

Each segment is a separate document in the [`docs/`](docs/) folder. Work through them in order. Each one:

1. **Explains** the concept in plain language.
2. **Shows** the code in this repo that demonstrates it.
3. **Asks you to run** something and watch what happens in the Web UI.
4. **Applies it to your project** (callout at the end of each segment).
5. **Tests your understanding** with a comprehension check (questions + spoiler answers).

You don't need to write any new code until the Capstone. The repo already has all the examples.

---

## Table of Contents

| | Segment | Key concepts | Code |
|---|---|---|---|
| [0](docs/segment-00-setup.md) | Tooling & Go warm-up | `package`, `import`, `:=`, `context.Context`, `defer` | `main.go` |
| [1](docs/segment-01-mental-model.md) | Mental model | Workflow, Activity, Worker, Task Queue, lifecycle | — |
| [2](docs/segment-02-first-workflow.md) | Your first Workflow + Activity | `workflow.Context`, `ExecuteActivity`, worker, starter | `activity.go`, `workflow.go`, `cmd/starter` |
| [3](docs/segment-03-workers-queues.md) | Workers & Task Queues in depth | Load balancing, goroutines, worker options | `cmd/parallel` |
| [4](docs/segment-04-determinism.md) | Determinism & Replay | Non-determinism errors, replay test, `workflow.GetVersion` | `cmd/broken`, `replay_test.go` |
| [5](docs/segment-05-activities.md) | Activities in depth | 4 timeouts, heartbeats, error taxonomy, idempotency | `cmd/cleanup`, `cmd/validate` |
| [6](docs/segment-06-starting-workflows.md) | Starting workflows | `WorkflowID`, reuse policy, dedup, fire-and-forget | `cmd/pay` |
| [7](docs/segment-07-signals-queries-updates.md) | Signals, Queries, Updates | Bidirectional communication, `workflow.Selector` | `cmd/order`, `order_test.go` |
| [8](docs/segment-08-timers-continueasnew.md) | Timers, ContinueAsNew, Children | Durable sleep, history compaction, child workflows | `cmd/longorder` |
| [9](docs/segment-09-testing.md) | Testing | `WorkflowTestSuite`, mocking, time-skipping | `hello_test.go`, `order_test.go` |
| [10](docs/segment-10-production-patterns.md) | Production patterns | Interceptors, tracing, circuit breakers | — |
| | [Quick Reference](docs/quick-reference.md) | Cheat-sheet | — |

---

## Capstone — Build Your Project

After completing all 10 segments, you have everything you need to build your project. This is the part where you write real code.

### Step 1: Finalize your design

Go back through each segment's "Your Project" callout and fill in the blanks. By the end of Segment 10 you should have answers to:

1. What are my workflow function signatures? (inputs, outputs)
2. What activities does each workflow call?
3. What task queues do I need? What `WorkflowID` format?
4. What are the timeout and retry policy values for each activity?
5. Which activities need heartbeats?
6. Does my workflow need signals, queries, or updates?
7. Does my workflow run forever? If so, where does `ContinueAsNew` go?
8. What tests will I write?

### Step 2: Write the activities first

Activities are plain Go functions. Write them before the workflow. No Temporal SDK needed (except `activity.RecordHeartbeat` if applicable). Test them in isolation with `NewTestActivityEnvironment`.

### Step 3: Write the workflow

Call your activities. Add `WithActivityOptions`. Handle errors. Add signals/queries/updates if needed.

### Step 4: Wire the worker

Copy `main.go` as a template. Register your workflows and activities. Pick a task queue name.

### Step 5: Write a starter

Copy `cmd/starter/main.go` as a template. Set the right `WorkflowID`, `TaskQueue`, and input.

### Step 6: Write tests

One workflow test (mock activities, verify happy path + error paths). One activity test per activity.

### Step 7: Run it

```bash
# Terminal A — start your worker
go run .

# Terminal B — trigger a workflow
go run ./cmd/<your-starter>
```

Open the Web UI at http://localhost:8233 and read your workflow's event history.

### Design Review Checklist

Before calling it done, ask yourself:

- [ ] Does my workflow code call any non-deterministic functions directly (`time.Now`, `rand`, `http.Get`)?
- [ ] Does every activity have a `StartToCloseTimeout`?
- [ ] Have I bounded `MaximumAttempts`? (Unlimited retries hide bugs.)
- [ ] Do long activities (>1 min) heartbeat with progress?
- [ ] Have I classified each error as retryable, non-retryable, or cancellation?
- [ ] Are my activities safe to run twice (idempotent)?
- [ ] Is my `WorkflowID` a meaningful business key, not a random UUID?
- [ ] Have I set `WorkflowIDConflictPolicy: UseExisting` for idempotent starts?
- [ ] Do I have at least one workflow test and one activity test?
- [ ] Would an operator be able to understand a failure from the Web UI alone?

---

## Repository Structure

```
Temporal_Tries/
├── main.go              — Worker: connects to Temporal, registers workflows+activities
├── workflow.go          — All 11 workflow definitions
├── activity.go          — All 7 activity definitions
│
├── cmd/                 — 9 starter programs (one per demo)
│   ├── starter/         — HelloWorkflow
│   ├── retry/           — FlakyActivity retries + exhaustion
│   ├── parallel/        — 4 SlowWorkflows in parallel (load balancing)
│   ├── broken/          — BrokenWorkflow (determinism violation)
│   ├── cleanup/         — HeartbeatingCleanup (kill mid-flight + resume)
│   ├── validate/        — ValidatingActivity (non-retryable errors)
│   ├── order/           — OrderWorkflow (signals + queries + updates)
│   ├── longorder/       — LongOrderWorkflow (ContinueAsNew)
│   └── pay/             — PaymentWorkflow (WorkflowID dedup)
│
├── hello_test.go        — HelloWorkflow test (activity mocking)
├── order_test.go        — OrderWorkflow test (signals + updates)
├── activity_test.go     — ValidatingActivity test (error inspection)
├── replay_test.go       — Determinism replay test
│
├── docs/                — Learning guide (one file per segment)
└── README.md            — This file
```

---

## Running the Tests

```bash
# All tests (no Temporal server needed — the test suite runs in-memory)
go test ./...

# Verbose output
go test -v ./...

# Specific test
go test -run TestHelloWorkflow -v
```

> **Note:** `replay_test.go` requires the `broken-workflow-1` execution to exist in your local dev server. Run `go run ./cmd/broken` once first, then run the replay test.

---

## Contributing

Found a bug, typo, or unclear explanation? Open an issue or PR. This guide is a living document.
