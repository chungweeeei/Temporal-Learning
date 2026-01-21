package main

import (
	"greetings"
	"log"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func main() {
	// The client and worker are heavyweight objects that should be created once per process.
	c, err := client.Dial(client.Options{
		HostPort: client.DefaultHostPort,
	})
	if err != nil {
		log.Fatalln("Unable to create client", err)
	}
	defer c.Close()

	w := worker.New(c, "greetings", worker.Options{})

	// w.RegisterWorkflow(greetings.GreetingSample)
	w.RegisterWorkflowWithOptions(
		greetings.GreetingSample,
		workflow.RegisterOptions{
			Name: "Custom_Greeting_Workflow_Name",
		},
	)
	/*
		When using RegisterWorkflow function -> Workflow Type Name is derived from function name
		You can also use w.RegisterWorkflowWithOptions to specify a custom name
		eg: w.RegisterWorkflowWithOptions(greetings.GreetingSample, workflow.RegisterOptions{Name: "MyCustom_Workflow_Name"})
	*/

	activities := &greetings.Activities{Name: "Temporal", Greeting: "Hello"}
	w.RegisterActivity(activities)

	err = w.Run(worker.InterruptCh())
	if err != nil {
		log.Fatalln("Unable to start worker", err)
	}
}
