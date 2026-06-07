package main

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

func HelloWorkflow(ctx workflow.Context, name string) (string, error) {
	options := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	}
	ctx = workflow.WithActivityOptions(ctx, options)

	var greeting string
	err := workflow.ExecuteActivity(ctx, SayHello, name).Get(ctx, &greeting)
	if err != nil {
		return "", err
	}
	return greeting, nil
}

func SlowWorkflow(ctx workflow.Context, jobID int) (string, error) {
	options := workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
	}
	ctx = workflow.WithActivityOptions(ctx, options)

	var result string
	err := workflow.ExecuteActivity(ctx, SlowActivity, jobID).Get(ctx, &result)
	if err != nil {
		return "", err
	}
	return result, nil
}

// BrokenWorkflow violates determinism by reading wall-clock time directly.
// Each replay sees a different `time.Now()`, so the branch chosen during
// replay can disagree with what's already in history.
func BrokenWorkflow(ctx workflow.Context) (string, error) {
	options := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	}
	ctx = workflow.WithActivityOptions(ctx, options)

	// BAD: reads real wall-clock time inside workflow code.
	if time.Now().UnixNano()%2 == 0 {
		var greeting string
		if err := workflow.ExecuteActivity(ctx, SayHello, "even").Get(ctx, &greeting); err != nil {
			return "", err
		}
		return greeting, nil
	}

	var greeting string
	if err := workflow.ExecuteActivity(ctx, SayHello, "odd").Get(ctx, &greeting); err != nil {
		return "", err
	}
	return greeting, nil
}

type CartItem struct {
	Name  string
	Price int
}

type CartView struct {
	Items       []CartItem
	Total       int
	CheckedOut  bool
}

// OrderWorkflow demonstrates all three external-interaction primitives:
//   - Signal "AddItem"  — pushes items into the workflow's cart.
//   - Query "GetCart"   — returns the current cart state.
//   - Update "Checkout" — validates and finalizes the cart, returns the total.
//
// The workflow runs until Checkout is called, or until 10 minutes pass.
func OrderWorkflow(ctx workflow.Context, customerID string) (CartView, error) {
	logger := workflow.GetLogger(ctx)
	cart := CartView{}

	// Query handler — read-only access to cart state.
	if err := workflow.SetQueryHandler(ctx, "GetCart", func() (CartView, error) {
		return cart, nil
	}); err != nil {
		return cart, err
	}

	// Update handler — validate + mutate + return.
	checkoutDone := false
	err := workflow.SetUpdateHandlerWithOptions(ctx, "Checkout",
		func(ctx workflow.Context) (int, error) {
			cart.CheckedOut = true
			checkoutDone = true
			logger.Info("checkout accepted", "customer", customerID, "total", cart.Total)
			return cart.Total, nil
		},
		workflow.UpdateHandlerOptions{
			Validator: func(ctx workflow.Context) error {
				if len(cart.Items) == 0 {
					return fmt.Errorf("cannot checkout an empty cart")
				}
				if cart.CheckedOut {
					return fmt.Errorf("cart already checked out")
				}
				return nil
			},
		},
	)
	if err != nil {
		return cart, err
	}

	// Signal channel — receives AddItem messages.
	addCh := workflow.GetSignalChannel(ctx, "AddItem")

	for !checkoutDone {
		selector := workflow.NewSelector(ctx)
		selector.AddReceive(addCh, func(ch workflow.ReceiveChannel, more bool) {
			var item CartItem
			ch.Receive(ctx, &item)
			cart.Items = append(cart.Items, item)
			cart.Total += item.Price
			logger.Info("item added", "item", item.Name, "total", cart.Total)
		})
		selector.AddFuture(workflow.NewTimer(ctx, 10*time.Minute), func(f workflow.Future) {
			logger.Info("session timed out, abandoning cart")
			checkoutDone = true
		})
		selector.Select(ctx)
	}

	return cart, nil
}

// LongOrderWorkflow is the "production-grade" version of OrderWorkflow.
// After every 5 AddItem signals, it ContinueAsNew's itself with the current
// cart as input — bounding the history per run while keeping the same
// WorkflowID so external clients can keep signaling and querying.
func LongOrderWorkflow(ctx workflow.Context, customerID string, cart CartView) (CartView, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("LongOrderWorkflow run started",
		"customer", customerID,
		"items", len(cart.Items),
		"runID", workflow.GetInfo(ctx).WorkflowExecution.RunID)

	if err := workflow.SetQueryHandler(ctx, "GetCart", func() (CartView, error) {
		return cart, nil
	}); err != nil {
		return cart, err
	}

	checkoutDone := false
	if err := workflow.SetUpdateHandlerWithOptions(ctx, "Checkout",
		func(ctx workflow.Context) (int, error) {
			cart.CheckedOut = true
			checkoutDone = true
			return cart.Total, nil
		},
		workflow.UpdateHandlerOptions{
			Validator: func(ctx workflow.Context) error {
				if len(cart.Items) == 0 {
					return fmt.Errorf("cannot checkout an empty cart")
				}
				if cart.CheckedOut {
					return fmt.Errorf("cart already checked out")
				}
				return nil
			},
		},
	); err != nil {
		return cart, err
	}

	addCh := workflow.GetSignalChannel(ctx, "AddItem")

	// Process up to 5 items in this run, then ContinueAsNew.
	const itemsPerRun = 5
	itemsThisRun := 0

	for !checkoutDone && itemsThisRun < itemsPerRun {
		selector := workflow.NewSelector(ctx)
		selector.AddReceive(addCh, func(ch workflow.ReceiveChannel, more bool) {
			var item CartItem
			ch.Receive(ctx, &item)
			cart.Items = append(cart.Items, item)
			cart.Total += item.Price
			itemsThisRun++
			logger.Info("item added", "item", item.Name, "itemsThisRun", itemsThisRun)
		})
		selector.AddFuture(workflow.NewTimer(ctx, 10*time.Minute), func(f workflow.Future) {
			logger.Info("idle timeout, abandoning cart")
			checkoutDone = true
		})
		selector.Select(ctx)
	}

	// If we hit the per-run cap (not because of checkout/timeout), drain any
	// pending signals into the cart before continuing as new.
	for {
		var item CartItem
		if !addCh.ReceiveAsync(&item) {
			break
		}
		cart.Items = append(cart.Items, item)
		cart.Total += item.Price
	}

	if checkoutDone {
		logger.Info("workflow completing", "checkedOut", cart.CheckedOut)
		return cart, nil
	}

	// History compaction: hand current cart to a fresh run.
	logger.Info("ContinueAsNew", "items", len(cart.Items))
	return cart, workflow.NewContinueAsNewError(ctx, LongOrderWorkflow, customerID, cart)
}

// PaymentWorkflow takes a payment ID and amount, sleeps briefly to simulate
// the charge call, and returns a confirmation. We'll use this to demonstrate
// WorkflowID dedup: starting two workflows with the same ID should not result
// in two charges.
func PaymentWorkflow(ctx workflow.Context, paymentID string, amount int) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
	})
	var confirmation string
	if err := workflow.ExecuteActivity(ctx, ChargeCustomer, paymentID, amount).Get(ctx, &confirmation); err != nil {
		return "", err
	}
	return confirmation, nil
}

// CleanupWorkflow runs HeartbeatingCleanup with a tight HeartbeatTimeout.
// If the worker dies, the next attempt picks up where progress left off
// thanks to the recorded heartbeat.
func CleanupWorkflow(ctx workflow.Context, totalKeys int) (int, error) {
	options := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		HeartbeatTimeout:    5 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second,
			MaximumAttempts: 3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, options)

	var deleted int
	if err := workflow.ExecuteActivity(ctx, HeartbeatingCleanup, totalKeys).Get(ctx, &deleted); err != nil {
		return 0, err
	}
	return deleted, nil
}

// ValidationWorkflow demonstrates non-retryable errors. Negative input is
// rejected on the first try; zero retries up to MaximumAttempts.
func ValidationWorkflow(ctx workflow.Context, n int) (string, error) {
	options := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval: time.Second,
			MaximumAttempts: 4,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, options)

	var result string
	if err := workflow.ExecuteActivity(ctx, ValidatingActivity, n).Get(ctx, &result); err != nil {
		return "", err
	}
	return result, nil
}

// ModifiedBrokenWorkflow is "the code as of today": where the original
// BrokenWorkflow scheduled an activity, this version starts a timer first.
// History recorded an ActivityScheduled event at this point; the modified
// code emits a StartTimer command instead. Different command type =
// guaranteed non-determinism error on replay.
func ModifiedBrokenWorkflow(ctx workflow.Context) (string, error) {
	if err := workflow.Sleep(ctx, time.Second); err != nil {
		return "", err
	}
	return "modified", nil
}

func RetryWorkflow(ctx workflow.Context) (string, error) {
	options := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    1 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    10 * time.Second,
			MaximumAttempts:    5,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, options)

	var result string
	err := workflow.ExecuteActivity(ctx, FlakyActivity).Get(ctx, &result)
	if err != nil {
		return "", err
	}
	return result, nil
}
