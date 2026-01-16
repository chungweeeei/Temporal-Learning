package sleepfordays

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"
)

func SleepForDaysWorkflow(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	})

	isComplete := false
	sigChan := workflow.GetSignalChannel(ctx, "complete")

	for !isComplete {
		workflow.ExecuteActivity(ctx, SendEmailActivity, "Sleeping for 30 days")
		// Temporal Selector can listen on multiple Future(Like Timer / Activity Result)
		selector := workflow.NewSelector(ctx)
		selector.AddFuture(workflow.NewTimer(ctx, 1*time.Minute), func(f workflow.Future) {})
		selector.AddReceive(sigChan, func(c workflow.ReceiveChannel, more bool) {
			isComplete = true
		})

		// Select function will block until one of the registered Future is ready
		selector.Select(ctx)
	}

	return "done", nil
}

// A stub Activity for sending an email.
func SendEmailActivity(ctx context.Context, msg string) error {
	activity.GetLogger(ctx).Info(fmt.Sprintf(`Sending email: "%v"\n`, msg))
	return nil
}
