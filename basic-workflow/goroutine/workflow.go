package goroutine

import (
	"fmt"
	"math/rand"
	"time"

	"go.temporal.io/sdk/workflow"
)

func SampleGoroutineWorkflow(ctx workflow.Context, parallelism int) (results []string, err error) {

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	for i := 0; i < parallelism; i++ {
		input1 := fmt.Sprintf("input-%d", i)

		workflow.Go(ctx, func(gCtx workflow.Context) {
			var result string
			err = workflow.ExecuteActivity(gCtx, Step1, input1).Get(gCtx, &result)
			if err != nil {
				return
			}

			err = workflow.ExecuteActivity(gCtx, Step2, result).Get(gCtx, &result)
			if err != nil {
				return
			}

			results = append(results, result)
		})
	}

	// Wait for Goroutines to complete. Await blocks until the condition function returns true.
	// The function is evaluated on every workflow state change. Consider using `workflow.AwaitWithTimeout` to
	// limit duration of the wait.
	_ = workflow.Await(ctx, func() bool {
		return err != nil || len(results) == parallelism
	})
	return
}

func Step1(input string) (output string, err error) {
	time.Sleep(time.Duration(rand.Intn(10)) * time.Second)
	return input + ", Step1", nil
}

func Step2(input string) (output string, err error) {
	time.Sleep(time.Duration(rand.Intn(10)) * time.Second)
	return input + ", Step2", nil
}
