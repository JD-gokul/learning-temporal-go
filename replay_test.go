package main

import (
	"context"
	"testing"

	"go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func TestBrokenWorkflowReplay(t *testing.T) {
	c, err := client.Dial(client.Options{HostPort: client.DefaultHostPort})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	const workflowID = "broken-workflow-1"

	history := fetchHistory(t, c, workflowID)

	replayer := worker.NewWorkflowReplayer()
	// Register the *modified* code under the original workflow's registered
	// name. Now replay treats this as the same workflow type but runs the
	// new code, so the determinism check has something to disagree about.
	replayer.RegisterWorkflowWithOptions(
		ModifiedBrokenWorkflow,
		workflow.RegisterOptions{Name: "BrokenWorkflow"},
	)

	err = replayer.ReplayWorkflowHistory(nil, history)
	if err != nil {
		t.Logf("NON-DETERMINISM DETECTED (this is the expected outcome):\n  %v", err)
		return
	}
	t.Fatalf("expected a non-determinism error but replay succeeded")
}

func fetchHistory(t *testing.T, c client.Client, workflowID string) *historypb.History {
	t.Helper()
	iter := c.GetWorkflowHistory(
		context.Background(),
		workflowID,
		"",
		false,
		enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT,
	)

	var events []*historypb.HistoryEvent
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			t.Fatalf("history iter: %v", err)
		}
		events = append(events, ev)
	}
	return &historypb.History{Events: events}
}
