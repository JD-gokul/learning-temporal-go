package main

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

func TestValidatingActivity(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()

	env.RegisterActivity(ValidatingActivity)

	t.Run("positive input succeeds", func(t *testing.T) {
		val, err := env.ExecuteActivity(ValidatingActivity, 5)
		require.NoError(t, err)
		var got string
		require.NoError(t, val.Get(&got))
		require.Equal(t, "validated n=5", got)
	})

	t.Run("zero is retryable error", func(t *testing.T) {
		_, err := env.ExecuteActivity(ValidatingActivity, 0)
		require.Error(t, err)
		// Plain fmt.Errorf — should NOT be marked non-retryable.
		var appErr *temporal.ApplicationError
		if errors.As(err, &appErr) {
			require.False(t, appErr.NonRetryable())
		}
	})

	t.Run("negative is non-retryable", func(t *testing.T) {
		_, err := env.ExecuteActivity(ValidatingActivity, -1)
		require.Error(t, err)
		var appErr *temporal.ApplicationError
		require.True(t, errors.As(err, &appErr))
		require.True(t, appErr.NonRetryable())
		require.Equal(t, "InvalidInput", appErr.Type())
	})
}
