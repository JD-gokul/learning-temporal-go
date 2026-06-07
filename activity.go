package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
)

func SayHello(ctx context.Context, name string) (string, error) {
	greeting := fmt.Sprintf("Hello, %s!", name)
	return greeting, nil
}

func SlowActivity(ctx context.Context, jobID int) (string, error) {
	logger := activity.GetLogger(ctx)
	hostname, _ := os.Hostname()
	pid := os.Getpid()
	tag := fmt.Sprintf("%s/pid=%d", hostname, pid)

	logger.Info("SlowActivity started", "jobID", jobID, "worker", tag)
	time.Sleep(5 * time.Second)
	logger.Info("SlowActivity finished", "jobID", jobID, "worker", tag)

	return fmt.Sprintf("job %d done by %s", jobID, tag), nil
}

// ChargeCustomer simulates calling a billing API. It sleeps briefly so a
// concurrent duplicate start has time to land while this one is in flight,
// then returns a confirmation string that proves *which* attempt succeeded.
func ChargeCustomer(ctx context.Context, paymentID string, amount int) (string, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("ChargeCustomer running", "paymentID", paymentID, "amount", amount)
	time.Sleep(3 * time.Second)
	return fmt.Sprintf("charged %s for $%d at %s", paymentID, amount, time.Now().Format(time.RFC3339Nano)), nil
}

// HeartbeatingCleanup pretends to delete N keys, sleeping briefly between
// each "deletion" so you can see heartbeats arrive in the UI. It records its
// progress in the heartbeat so a retry can resume where it left off instead
// of redoing every key.
func HeartbeatingCleanup(ctx context.Context, totalKeys int) (int, error) {
	logger := activity.GetLogger(ctx)

	var startFrom int
	if activity.HasHeartbeatDetails(ctx) {
		if err := activity.GetHeartbeatDetails(ctx, &startFrom); err != nil {
			logger.Warn("could not decode heartbeat details", "err", err)
		} else {
			logger.Info("resuming after retry", "startFrom", startFrom)
		}
	}

	for i := startFrom; i < totalKeys; i++ {
		// pretend to delete key i — this is where the real S3 call would go
		time.Sleep(500 * time.Millisecond)
		logger.Info("deleted key", "i", i)

		// remember progress; on retry the next attempt will resume at i+1
		activity.RecordHeartbeat(ctx, i+1)
	}

	return totalKeys, nil
}

// ValidatingActivity demonstrates non-retryable errors. If the input is
// negative we treat it as a permanent caller bug and refuse to retry.
func ValidatingActivity(ctx context.Context, n int) (string, error) {
	if n < 0 {
		return "", temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("n must be non-negative, got %d", n),
			"InvalidInput",
			nil,
		)
	}
	if n == 0 {
		// retryable error — pretend this is a transient blip
		return "", fmt.Errorf("transient: zero is unlucky, try again")
	}
	return fmt.Sprintf("validated n=%d", n), nil
}

func FlakyActivity(ctx context.Context) (string, error) {
	info := activity.GetInfo(ctx)
	logger := activity.GetLogger(ctx)
	logger.Info("FlakyActivity running", "attempt", info.Attempt)

	if info.Attempt < 3 {
		return "", fmt.Errorf("simulated failure on attempt %d", info.Attempt)
	}
	return fmt.Sprintf("succeeded on attempt %d", info.Attempt), nil
}
