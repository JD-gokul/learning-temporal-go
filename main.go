package main

import (
	"log"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

const TaskQueue = "hello-task-queue"

func main() {
	c, err := client.Dial(client.Options{
		HostPort: client.DefaultHostPort,
	})
	if err != nil {
		log.Fatalln("unable to create Temporal client:", err)
	}
	defer c.Close()

	w := worker.New(c, TaskQueue, worker.Options{})
	w.RegisterWorkflow(HelloWorkflow)
	w.RegisterActivity(SayHello)
	w.RegisterWorkflow(RetryWorkflow)
	w.RegisterActivity(FlakyActivity)
	w.RegisterWorkflow(SlowWorkflow)
	w.RegisterActivity(SlowActivity)
	w.RegisterWorkflow(BrokenWorkflow)
	w.RegisterWorkflow(CleanupWorkflow)
	w.RegisterActivity(HeartbeatingCleanup)
	w.RegisterWorkflow(ValidationWorkflow)
	w.RegisterActivity(ValidatingActivity)
	w.RegisterWorkflow(PaymentWorkflow)
	w.RegisterActivity(ChargeCustomer)
	w.RegisterWorkflow(OrderWorkflow)
	w.RegisterWorkflow(LongOrderWorkflow)

	log.Println("Worker started. Listening on task queue:", TaskQueue)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalln("worker stopped:", err)
	}
}
