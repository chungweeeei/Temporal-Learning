package timer

import (
	"context"
	"math/rand"
	"time"

	"go.temporal.io/sdk/activity"
)

func OrderProcessingActivity(ctx context.Context) error {
	logger := activity.GetLogger(ctx)
	logger.Info("OrderProcessingActivity processing started.")

	timeNeededToProcess := time.Second * time.Duration(rand.Intn(10))
	time.Sleep(timeNeededToProcess)

	logger.Info("OrderProcessingActivity done.", "duration", timeNeededToProcess)
	return nil
}

func SendEmailActivity(ctx context.Context) error {
	logger := activity.GetLogger(ctx)
	logger.Info("SendEmailActivity sending notification email as the process takes long time.")

	return nil
}
