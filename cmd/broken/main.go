package main

import (
	"context"
	"log"

	"go.temporal.io/sdk/client"
)

func main() {
	c, err := client.Dial(client.Options{HostPort: client.DefaultHostPort})
	if err != nil {
		log.Fatalln("dial:", err)
	}
	defer c.Close()

	options := client.StartWorkflowOptions{
		ID:        "broken-workflow-1",
		TaskQueue: "hello-task-queue",
	}

	we, err := c.ExecuteWorkflow(context.Background(), options, "BrokenWorkflow")
	if err != nil {
		log.Fatalln("execute:", err)
	}
	log.Println("Started:", we.GetID(), we.GetRunID())

	var result string
	if err := we.Get(context.Background(), &result); err != nil {
		log.Fatalln("get:", err)
	}
	log.Println("Result:", result)
}
