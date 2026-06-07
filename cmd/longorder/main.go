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
	customerID := "CUST-LONG"
	workflowID := fmt.Sprintf("longorder-%s-%d", customerID, time.Now().Unix())

	we, err := c.ExecuteWorkflow(ctx,
		client.StartWorkflowOptions{ID: workflowID, TaskQueue: "hello-task-queue"},
		"LongOrderWorkflow", customerID, CartView{},
	)
	if err != nil {
		log.Fatalln("execute:", err)
	}
	log.Printf("started LongOrderWorkflow id=%s initial run=%s", we.GetID(), we.GetRunID())

	// Send 12 items — workflow caps at 5/run, so this triggers 2 ContinueAsNew cycles.
	items := []CartItem{
		{"Shoe", 50}, {"Hat", 20}, {"Bag", 80}, {"Belt", 25}, {"Wallet", 60},
		{"Ring", 100}, {"Cap", 15}, {"Tie", 30}, {"Sock", 10}, {"Coat", 200},
		{"Glove", 18}, {"Scarf", 22},
	}
	for i, item := range items {
		if err := c.SignalWorkflow(ctx, workflowID, "", "AddItem", item); err != nil {
			log.Fatalln("signal:", err)
		}
		log.Printf("[%2d] signaled AddItem: %s ($%d)", i+1, item.Name, item.Price)
		time.Sleep(150 * time.Millisecond)
	}

	// Query — note the RunID has changed because of ContinueAsNew.
	val, err := c.QueryWorkflow(ctx, workflowID, "", "GetCart")
	if err != nil {
		log.Fatalln("query:", err)
	}
	var cart CartView
	val.Get(&cart)
	log.Printf("query: %s", mustJSON(cart))

	// Look up the workflow's *current* RunID (different from the original).
	desc, err := c.DescribeWorkflowExecution(ctx, workflowID, "")
	if err != nil {
		log.Fatalln("describe:", err)
	}
	log.Printf("current run ID: %s", desc.WorkflowExecutionInfo.Execution.RunId)
	log.Printf("history length: %d events", desc.WorkflowExecutionInfo.HistoryLength)

	// Checkout to terminate the workflow.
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
		log.Fatalln("update get:", err)
	}
	log.Printf("checkout total: $%d", total)
}

func mustJSON(v any) string {
	b, _ := json.MarshalIndent(v, "", "  ")
	return string(b)
}
