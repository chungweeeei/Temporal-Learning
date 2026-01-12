package greeting

import (
	"time"

	"go.temporal.io/sdk/workflow"
)

func SayHelloWorkflow(ctx workflow.Context, name string) (string, error) {

	// workflow activity options
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 3 * time.Second,
	}

	ctx = workflow.WithActivityOptions(ctx, ao)

	// execute activity
	var result string
	err := workflow.ExecuteActivity(ctx, Greet, name).Get(ctx, &result)
	if err != nil {
		return "", err
	}
	return result, nil
}
