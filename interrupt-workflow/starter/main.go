package main

import (
	"context"
	"interrupt-project"
	"log"

	"go.temporal.io/sdk/client"
)

func main() {
	temporalClient, err := client.Dial(client.Options{
		HostPort: client.DefaultHostPort,
	})
	if err != nil {
		log.Fatalln("Unable to create client", err)
	}
	defer temporalClient.Close()
	workflowOptions := client.StartWorkflowOptions{
		ID:        interrupt.WorkflowId,
		TaskQueue: interrupt.TaskQueueName,
	}
	we, err := temporalClient.ExecuteWorkflow(context.Background(), workflowOptions, interrupt.YourWorkflow)
	if err != nil {
		log.Fatalln("Unable to execute workflow", err)
	}
	log.Println("Started workflow", "WorkflowID", we.GetID(), "RunID", we.GetRunID())
}
