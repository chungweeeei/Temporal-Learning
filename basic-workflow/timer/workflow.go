package timer

import (
	"context"
	"math/rand"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"
)

func SampleTimerWorkflow(ctx workflow.Context, processingTimeThreshold time.Duration) error {

	ao := workflow.ActivityOptions{
		ScheduleToStartTimeout: time.Minute,
		StartToCloseTimeout:    time.Minute,
		HeartbeatTimeout:       time.Second * 20,
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	childCtx, cancelHandler := workflow.WithCancel(ctx)
	selector := workflow.NewSelector(ctx)

	var processingDone bool
	f := workflow.ExecuteActivity(ctx, OrderProcessingActivity)
	selector.AddFuture(f, func(f workflow.Future) {
		processingDone = true
		// 這會把那個還在倒數的Timer給取消掉
		cancelHandler()
	})

	timerFuture := workflow.NewTimer(childCtx, processingTimeThreshold)
	selector.AddFuture(timerFuture, func(f workflow.Future) {
		// 如果Timer時間到, 檢查OrderProcessingActivity是否完成
		// 未完成則發送通知Email
		if !processingDone {
			_ = workflow.ExecuteActivity(ctx, SendEmailActivity).Get(ctx, nil)
		}
	})

	// 等待其中一個事件發生
	// selector.Select(ctx)，一次只消耗掉了一個事件。
	selector.Select(ctx)

	// 如果OrderProcessingActivity還沒完成, 繼續等它完成.
	if !processingDone {
		selector.Select(ctx)
	}

	workflow.GetLogger(ctx).Info("Workflow completed.")
	return nil
}

func OrderProcessingActivity(ctx context.Context) error {
	logger := activity.GetLogger(ctx)
	logger.Info("OrderProcessingActivity processing started.")

	timeNeededToProcess := time.Second * time.Duration(rand.Intn(10))
	time.Sleep(timeNeededToProcess)

	logger.Info("OrderProcessingActivity done.", "duration", timeNeededToProcess)
	return nil
}

func SendEmailActivity(ctx context.Context) error {
	activity.GetLogger(ctx).Info("SendEmailActivity sending notification email as the process takes long time.")
	return nil
}
