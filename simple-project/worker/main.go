package main

import (
	"log"
	greeting "temporal-simple-project"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func main() {
	c, err := client.Dial(client.Options{})
	if err != nil {
		log.Fatalln("Unable to create client", err)
	}
	defer c.Close()

	// Create a new Worker.
	w := worker.New(c, "my-task-queue", worker.Options{})

	// Register your Workflow Definitions with the Worker.
	// Use the RegisterWorkflow or RegisterWorkflowWithOptions method for each Workflow registration.
	w.RegisterWorkflow(greeting.SayHelloWorkflow)

	// Register your Activity Definitons with the Worker.
	// Use this technique for registering all Activities that are part of a struct and set the shared variable values.
	w.RegisterActivity(greeting.Greet)

	// Run the Worker
	err = w.Run(worker.InterruptCh())
	if err != nil {
		log.Fatalln("Unable to start worker", err)
	}
}
