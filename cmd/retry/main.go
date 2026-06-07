package main

import (
	"context"
	"log"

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

	options := client.StartWorkflowOptions{
		ID:        "retry-workflow-exhaust",
		TaskQueue: "hello-task-queue",
	}

	we, err := c.ExecuteWorkflow(context.Background(), options, "RetryWorkflow")
	if err != nil {
		log.Fatalln("unable to start workflow:", err)
	}
	log.Println("Started workflow. WorkflowID:", we.GetID(), "RunID:", we.GetRunID())

	var result string
	if err := we.Get(context.Background(), &result); err != nil {
		log.Fatalln("workflow failed:", err)
	}
	log.Println("Workflow result:", result)
}
