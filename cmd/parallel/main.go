package main

import (
	"context"
	"fmt"
	"log"
	"sync"

	"go.temporal.io/sdk/client"
)

func main() {
	c, err := client.Dial(client.Options{
		HostPort: client.DefaultHostPort,
	})
	if err != nil {
		log.Fatalln("unable to create Temporal client:", err)
	}
	defer c.Close()

	const N = 4
	var wg sync.WaitGroup
	wg.Add(N)

	for i := 1; i <= N; i++ {
		go func(jobID int) {
			defer wg.Done()

			options := client.StartWorkflowOptions{
				ID:        fmt.Sprintf("slow-workflow-%d", jobID),
				TaskQueue: "hello-task-queue",
			}

			we, err := c.ExecuteWorkflow(context.Background(), options, "SlowWorkflow", jobID)
			if err != nil {
				log.Printf("[job %d] start failed: %v", jobID, err)
				return
			}
			log.Printf("[job %d] started, RunID=%s", jobID, we.GetRunID())

			var result string
			if err := we.Get(context.Background(), &result); err != nil {
				log.Printf("[job %d] failed: %v", jobID, err)
				return
			}
			log.Printf("[job %d] result: %s", jobID, result)
		}(i)
	}

	wg.Wait()
	log.Println("All jobs done.")
}
