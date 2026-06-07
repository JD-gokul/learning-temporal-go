package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

func TestOrderWorkflow_AddItemsAndCheckout(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(OrderWorkflow)

	// Schedule two signals to arrive at different points in simulated time.
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow("AddItem", CartItem{Name: "Shoe", Price: 50})
	}, 1*time.Second)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow("AddItem", CartItem{Name: "Hat", Price: 20})
	}, 2*time.Second)

	// Schedule the checkout update — fires after both signals.
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow("Checkout", "uid-1", &testsuite.TestUpdateCallback{
			OnAccept:   func() {},
			OnReject:   func(err error) { t.Errorf("update unexpectedly rejected: %v", err) },
			OnComplete: func(result interface{}, err error) {},
		})
	}, 3*time.Second)

	env.ExecuteWorkflow(OrderWorkflow, "CUST-TEST")

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var final CartView
	require.NoError(t, env.GetWorkflowResult(&final))
	require.Len(t, final.Items, 2)
	require.Equal(t, 70, final.Total)
	require.True(t, final.CheckedOut)
}

func TestOrderWorkflow_QueryReturnsCurrentState(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(OrderWorkflow)

	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow("AddItem", CartItem{Name: "Bag", Price: 80})
	}, 1*time.Second)

	// At simulated t=2s, query the cart and verify the item was added.
	env.RegisterDelayedCallback(func() {
		val, err := env.QueryWorkflow("GetCart")
		require.NoError(t, err)
		var cart CartView
		require.NoError(t, val.Get(&cart))
		require.Len(t, cart.Items, 1)
		require.Equal(t, "Bag", cart.Items[0].Name)
		require.Equal(t, 80, cart.Total)

		// Trigger checkout so the workflow ends.
		env.UpdateWorkflow("Checkout", "uid-2", &testsuite.TestUpdateCallback{
			OnAccept:   func() {},
			OnReject:   func(err error) {},
			OnComplete: func(result interface{}, err error) {},
		})
	}, 2*time.Second)

	env.ExecuteWorkflow(OrderWorkflow, "CUST-Q")
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
}

func TestOrderWorkflow_CheckoutEmptyCartRejected(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(OrderWorkflow)

	rejectedAsExpected := false
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow("Checkout", "uid-empty", &testsuite.TestUpdateCallback{
			OnAccept: func() {},
			OnReject: func(err error) {
				rejectedAsExpected = true
			},
			OnComplete: func(result interface{}, err error) {},
		})
	}, 1*time.Second)

	// We don't call checkout-success — workflow will time out at 10min.
	// But the validator should reject the update before that.
	// To avoid the test waiting 10min in simulated time, send a real checkout
	// later with at least one item.
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow("AddItem", CartItem{Name: "Coat", Price: 200})
	}, 2*time.Second)
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow("Checkout", "uid-good", &testsuite.TestUpdateCallback{
			OnAccept:   func() {},
			OnReject:   func(err error) { t.Errorf("good checkout rejected: %v", err) },
			OnComplete: func(result interface{}, err error) {},
		})
	}, 3*time.Second)

	env.ExecuteWorkflow(OrderWorkflow, "CUST-EMPTY")

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	require.True(t, rejectedAsExpected, "empty cart checkout should have been rejected by validator")
}
