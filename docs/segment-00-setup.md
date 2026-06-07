# Segment 0 — Tooling & Go Warm-Up

← [Back to README](../README.md) | Next: [Segment 1 — Mental Model](segment-01-mental-model.md) →

---

## What this segment covers

Before writing a single line of Temporal code, you need two things working: the Temporal dev server and a basic understanding of the Go file you're about to edit. This segment covers both.

---

## The dev server

The Temporal CLI includes a self-contained dev server. It runs entirely in memory — a fresh start every time you launch it, no external database.

```bash
temporal server start-dev
```

This starts:
- **gRPC server** on `localhost:7233` — your Go code talks to this.
- **Web UI** on `http://localhost:8233` — you watch workflows here.

Leave this running in a dedicated terminal. Kill it with Ctrl-C. **All workflow state is lost on restart** — fine for learning, not for production.

To verify it's running:
```bash
temporal operator cluster health
```

---

## The stub `main.go`

Open [`main.go`](../main.go). Before the Temporal SDK is fully wired up, the file is essentially empty:

```go
package main

import (
    "context"
)

func main() {
    ctx := context.Background()
    ctx.Done()
}
```

Small file, but every line is a Go concept you'll see constantly. Let's decode each one.

---

> **Go tangent — `package main`**
>
> Every Go file belongs to a *package*. A package is a folder of `.go` files that share variables and functions with each other.
>
> The package named `main` is special: it's the one Go compiles into a runnable executable. Every other package name (like `package worker` or `package activity`) produces a library — importable but not directly runnable.
>
> In this repo, `main.go` and every file under `cmd/` uses `package main`. The test files (`*_test.go`) also use `package main` because they test the same package's code.

---

> **Go tangent — `import`**
>
> `import` pulls in another package's code. `"context"` is from Go's **standard library** — code that ships with Go itself, no download needed.
>
> Later you'll write:
> ```go
> import (
>     "go.temporal.io/sdk/workflow"
>     "go.temporal.io/sdk/client"
> )
> ```
>
> Those are **third-party packages** — declared in `go.mod`, downloaded into your module cache on `go mod tidy`. The `go.sum` file records cryptographic checksums so the same versions are used everywhere.

---

> **Go tangent — `:=` (short variable declaration)**
>
> ```go
> ctx := context.Background()
> ```
>
> `:=` means "declare this variable AND assign to it in one step." Go infers the type from the right-hand side — no need to write `var ctx context.Context = ...`.
>
> You can only use `:=` inside a function. For package-level variables, use `var` instead.
>
> The explicit form would be:
> ```go
> var ctx context.Context
> ctx = context.Background()
> ```
> `:=` is just the short version. You'll see it everywhere.

---

> **Go tangent — `context.Context`**
>
> `context.Context` is an interface that travels with every function call doing I/O. Think of it as a "request tray" carrying:
> - A **cancellation signal** — "stop what you're doing"
> - A **deadline** — "stop if you haven't finished by time T"
> - **Key/value metadata** — tracing IDs, auth tokens, etc.
>
> `context.Background()` returns an empty context — no cancellation, no deadline. It's the starting point you create once and thread through your program.
>
> **Convention:** any function that does network I/O, database calls, or anything blocking should take `ctx context.Context` as its **first parameter**. You'll see this in every activity and starter in this repo.

---

> **Go tangent — methods**
>
> ```go
> ctx.Done()
> ```
>
> `Done()` is a *method* on `context.Context`. Methods are functions attached to a type. Syntax: `variable.MethodName(args)`.
>
> `Done()` returns a channel that closes when the context is cancelled. Here we call it and throw away the result — it's just a placeholder that shows the import is used (Go refuses to compile unused imports).

---

> **Go tangent — `defer`**
>
> Not in the stub, but you'll see it immediately in `main.go` after the Temporal SDK is wired up:
>
> ```go
> c, _ := client.Dial(...)
> defer c.Close()
> ```
>
> `defer` schedules a function call to run **when the surrounding function returns**, regardless of how (normal return, panic, error). It's Go's `finally`. Common pattern: open a resource → immediately `defer` its close → never think about cleanup again.
>
> Multiple `defer` calls in one function execute in reverse order (last in, first out).

---

## `go.mod` and the module system

```
module temporal_learn

go 1.26.3

require go.temporal.io/sdk v1.44.0
```

Three things:
- **`module temporal_learn`** — the name of this module. Used in import paths if other modules depend on it.
- **`go 1.26.3`** — minimum Go version required.
- **`require ...`** — the direct dependencies. After `go mod tidy`, indirect (transitive) dependencies appear with `// indirect`.

The companion file `go.sum` stores SHA-256 hashes of every downloaded module version. Never edit it by hand.

Key commands:
```bash
go mod tidy          # add missing / remove unused dependencies
go get <module>@vX   # add or upgrade a dependency
go list -m all       # list all dependencies
```

---

## Running Go programs

```bash
# Compile and run the current package (temporary binary, discarded after)
go run .

# Compile and run a specific package
go run ./cmd/starter

# Build a permanent binary
go build -o myworker .
./myworker
```

`go run` is your iteration tool. `go build` is for deployment.

---

## Your Project — Segment 0

Think about your project idea:

1. What would the input to your first workflow be? What type?
2. What would it return when it finishes?
3. Roughly what would the function signature look like?

For example, for an S3 cleanup project:
```go
func S3CleanupWorkflow(ctx workflow.Context, params CleanupParams) (int, error)
```

Don't worry about getting this exactly right — it will evolve as you learn more.

---

## Comprehension Check

Answer these before reading the answers. Be honest — partial guesses are useful.

**Q1.** What does `:=` do that `=` alone cannot?

**Q2.** If you move a `.go` file to a different directory and change its `package` declaration to match the directory, does anything break? What?

**Q3.** What happens if you import a package but never use it in the file?

**Q4.** You call `defer c.Close()` on line 5 and `defer log.Println("done")` on line 6. In what order do they run when `main` exits?

**Q5.** `context.Background()` vs `context.TODO()` — what's the difference?

---

<details>
<summary>Answers (attempt the questions first)</summary>

**A1.** `:=` declares **and** assigns in one step, inferring the type from the right-hand side. `=` only assigns — you need a prior `var` declaration. `:=` is only allowed inside functions; package-level variables must use `var`.

**A2.** Changing the `package` declaration breaks any other files in the same directory that expected the old package name. Every file in a directory must share the same package name (the one exception: test files can use `package foo_test` for black-box testing). Imports from other packages that reference the old import path also break.

**A3.** The Go compiler refuses to compile with an error: `"context" imported and not used`. This is a hard error, not a warning. Go forces you to either use every import or remove it. The blank identifier `_` can suppress it for side-effect imports: `import _ "some/package"`.

**A4.** Reverse order: `log.Println("done")` runs first, then `c.Close()`. `defer` is last-in, first-out (LIFO). This lets you do nested cleanups safely: open A, open B, `defer close B`, `defer close A` → B closes before A.

**A5.** Functionally identical — both return an empty, non-cancellable context. The convention: use `context.Background()` when you know it's the top-level entry point (e.g. `main`). Use `context.TODO()` as a placeholder when you know you'll eventually pass a real context but haven't wired it up yet. Linters can flag `TODO` usages to remind you to finish the wiring.

</details>

---

← [Back to README](../README.md) | Next: [Segment 1 — Mental Model](segment-01-mental-model.md) →
