package retryactivity

import (
	"context"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
)

// BatchProcessingActivity process batchSize of jobs starting from firstTaskID. This activity will heartbeat to report
// progress, and it could fail sometimes. Use retry policy to retry when it failed, and resume from reported progress.
func BatchProcessingActivity(ctx context.Context, firstTaskID, batchSize int, processDelay time.Duration) error {

	// firstTaskID: 0
	// batchSize: 20
	// processDelay: time.Second

	logger := activity.GetLogger(ctx)

	i := firstTaskID

	// we are retry from a failed attempt, and there is reported progress that we should resume from.
	if activity.HasHeartbeatDetails(ctx) {
		var completedIdx int
		if err := activity.GetHeartbeatDetails(ctx, &completedIdx); err == nil {
			i = completedIdx + 1
			logger.Info("Resuming from failed attempt", "ReportedProgress", completedIdx)
		}
	}

	taskProcessedInThisAttempt := 0 // used to determine when to fail (simulate failure)
	for ; i < firstTaskID+batchSize; i++ {
		// process task i
		logger.Info("processing task", "TaskID", i)
		time.Sleep(processDelay) // simulate time spend on processing each task
		activity.RecordHeartbeat(ctx, i)
		taskProcessedInThisAttempt++

		// simulate failure after process 1/3 of the tasks
		if taskProcessedInThisAttempt >= batchSize/3 && i < firstTaskID+batchSize-1 {
			logger.Info("Activity failed, will retry...")
			// Activity could return *ApplicationError which is always retryable.
			// To return non-retryable error use temporal.NewNonRetryableApplicationError() constructor.
			return temporal.NewApplicationError("some retryable error", "SomeType")
		}
	}

	logger.Info("Activity succeed.")
	return nil
}
