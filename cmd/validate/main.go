package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"go.temporal.io/sdk/client"
)

func main() {
	n := flag.Int("n", 5, "input to ValidatingActivity (try 5, 0, -1)")
	flag.Parse()

	c, err := client.Dial(client.Options{HostPort: client.DefaultHostPort})
	if err != nil {
		log.Fatalln("dial:", err)
	}
	defer c.Close()

	options := client.StartWorkflowOptions{
		ID:        fmt.Sprintf("validate-%d", time.Now().Unix()),
		TaskQueue: "hello-task-queue",
	}

	we, err := c.ExecuteWorkflow(context.Background(), options, "ValidationWorkflow", *n)
	if err != nil {
		log.Fatalln("execute:", err)
	}
	log.Println("Started:", we.GetID(), we.GetRunID())

	var result string
	if err := we.Get(context.Background(), &result); err != nil {
		log.Println("workflow ended with error:", err)
		return
	}
	log.Println("Result:", result)
}
