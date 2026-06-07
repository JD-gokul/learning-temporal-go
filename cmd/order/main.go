package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"go.temporal.io/sdk/client"
)

type CartItem struct {
	Name  string
	Price int
}

type CartView struct {
	Items      []CartItem
	Total      int
	CheckedOut bool
}

func main() {
	c, err := client.Dial(client.Options{HostPort: client.DefaultHostPort})
	if err != nil {
		log.Fatalln("dial:", err)
	}
	defer c.Close()

	ctx := context.Background()
	customerID := "CUST-1"
	workflowID := fmt.Sprintf("order-%s-%d", customerID, time.Now().Unix())

	// Start the workflow.
	we, err := c.ExecuteWorkflow(ctx,
		client.StartWorkflowOptions{ID: workflowID, TaskQueue: "hello-task-queue"},
		"OrderWorkflow", customerID,
	)
	if err != nil {
		log.Fatalln("execute:", err)
	}
	log.Printf("started OrderWorkflow id=%s run=%s", we.GetID(), we.GetRunID())

	// 1) QUERY an empty cart.
	val, err := c.QueryWorkflow(ctx, workflowID, "", "GetCart")
	if err != nil {
		log.Fatalln("query:", err)
	}
	var cart CartView
	if err := val.Get(&cart); err != nil {
		log.Fatalln("query decode:", err)
	}
	log.Printf("query (empty): %s", mustJSON(cart))

	// 2) UPDATE: try to checkout with an empty cart -> validator rejects.
	ur0, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowID,
		UpdateName:   "Checkout",
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		log.Printf("update (empty cart) REJECTED at submit: %v", err)
	} else {
		var unused int
		if err := ur0.Get(ctx, &unused); err != nil {
			log.Printf("update (empty cart) REJECTED by validator: %v", err)
		} else {
			log.Printf("update (empty cart) UNEXPECTEDLY ACCEPTED — bug")
		}
	}

	// 3) SIGNAL: add two items.
	for _, item := range []CartItem{{"Shoe", 50}, {"Hat", 20}} {
		if err := c.SignalWorkflow(ctx, workflowID, "", "AddItem", item); err != nil {
			log.Fatalln("signal:", err)
		}
		log.Printf("signaled AddItem: %s ($%d)", item.Name, item.Price)
	}
	time.Sleep(200 * time.Millisecond) // give the workflow a beat to process

	// 4) QUERY again.
	val, _ = c.QueryWorkflow(ctx, workflowID, "", "GetCart")
	val.Get(&cart)
	log.Printf("query (after signals): %s", mustJSON(cart))

	// 5) UPDATE: valid checkout -> validator accepts, returns total.
	ur, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   workflowID,
		UpdateName:   "Checkout",
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		log.Fatalln("update:", err)
	}
	var total int
	if err := ur.Get(ctx, &total); err != nil {
		log.Fatalln("update decode:", err)
	}
	log.Printf("update (valid checkout): total=$%d", total)

	// 6) Wait for workflow to finish, get final result.
	var final CartView
	if err := we.Get(ctx, &final); err != nil {
		log.Fatalln("workflow get:", err)
	}
	log.Printf("workflow result: %s", mustJSON(final))
}

func mustJSON(v any) string {
	b, _ := json.MarshalIndent(v, "", "  ")
	return string(b)
}
