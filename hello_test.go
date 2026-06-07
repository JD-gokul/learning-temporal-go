package main

import (
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

func TestHelloWorkflow_HappyPath(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	env.OnActivity(SayHello, mock.Anything, "World").Return("Hello, World!", nil)
	env.RegisterWorkflow(HelloWorkflow)

	env.ExecuteWorkflow(HelloWorkflow, "World")

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var got string
	require.NoError(t, env.GetWorkflowResult(&got))
	require.Equal(t, "Hello, World!", got)
}

func TestHelloWorkflow_ActivityFails(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	env.OnActivity(SayHello, mock.Anything, mock.Anything).
		Return("", assertErr("activity blew up"))
	env.RegisterWorkflow(HelloWorkflow)

	env.ExecuteWorkflow(HelloWorkflow, "World")

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
}

type assertErr string

func (a assertErr) Error() string { return string(a) }
