package sleepfordays

import (
	"time"

	"go.temporal.io/sdk/workflow"
)

func SleepForDaysWorkflow(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	})

	isComplete := false

	// Register a signal channel to receive "complete" signal
	sigChan := workflow.GetSignalChannel(ctx, "complete")

	for !isComplete {
		workflow.ExecuteActivity(ctx, SendEmailActivity, "Sleeping for 30 days")

		// Temporal workflow selectors allow workflows to wait on multiple events simultaneously
		selector := workflow.NewSelector(ctx)

		// Add a Timer Future and Signal Receive Channel to the Selector
		selector.AddFuture(workflow.NewTimer(ctx, 1*time.Minute), func(f workflow.Future) {})
		selector.AddReceive(sigChan, func(c workflow.ReceiveChannel, more bool) {
			isComplete = true
		})

		// Select function will block until one of the registered Future is ready
		selector.Select(ctx)
	}

	return "done", nil
}
