package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sync"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
)

func main() {
	paymentID := flag.String("id", "PMT-1", "payment ID to use as WorkflowID")
	amount := flag.Int("amount", 50, "amount to charge")
	duplicateFires := flag.Int("fires", 2, "how many times to call ExecuteWorkflow with the same ID (simulating webhook duplicates)")
	flag.Parse()

	c, err := client.Dial(client.Options{HostPort: client.DefaultHostPort})
	if err != nil {
		log.Fatalln("dial:", err)
	}
	defer c.Close()

	workflowID := fmt.Sprintf("charge-%s", *paymentID)

	var wg sync.WaitGroup
	wg.Add(*duplicateFires)
	for i := 1; i <= *duplicateFires; i++ {
		go func(caller int) {
			defer wg.Done()

			opts := client.StartWorkflowOptions{
				ID:                       workflowID,
				TaskQueue:                "hello-task-queue",
				WorkflowIDReusePolicy:    enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
				WorkflowIDConflictPolicy: enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
			}

			start := time.Now()
			we, err := c.ExecuteWorkflow(context.Background(), opts, "PaymentWorkflow", *paymentID, *amount)
			if err != nil {
				log.Printf("[caller %d] start failed: %v", caller, err)
				return
			}
			log.Printf("[caller %d] handle: WorkflowID=%s RunID=%s (returned in %s)",
				caller, we.GetID(), we.GetRunID(), time.Since(start))

			var result string
			if err := we.Get(context.Background(), &result); err != nil {
				log.Printf("[caller %d] get failed: %v", caller, err)
				return
			}
			log.Printf("[caller %d] result: %s", caller, result)
		}(i)
	}
	wg.Wait()
}
