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
	keys := flag.Int("keys", 20, "how many keys the cleanup activity should pretend to delete")
	flag.Parse()

	c, err := client.Dial(client.Options{HostPort: client.DefaultHostPort})
	if err != nil {
		log.Fatalln("dial:", err)
	}
	defer c.Close()

	options := client.StartWorkflowOptions{
		ID:        fmt.Sprintf("cleanup-%d", time.Now().Unix()),
		TaskQueue: "hello-task-queue",
	}

	we, err := c.ExecuteWorkflow(context.Background(), options, "CleanupWorkflow", *keys)
	if err != nil {
		log.Fatalln("execute:", err)
	}
	log.Println("Started:", we.GetID(), we.GetRunID())

	var deleted int
	if err := we.Get(context.Background(), &deleted); err != nil {
		log.Fatalln("get:", err)
	}
	log.Println("Deleted total keys:", deleted)
}
