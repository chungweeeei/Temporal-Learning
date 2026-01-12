package await_signals

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// SignalToSignalTimeout is them maximum time between signals
var SignalToSignalTimeout = 30 * time.Second

// FromFirstSignalTimeout is the maximum time to receive all signals
var FromFirstSignalTimeout = 60 * time.Second

type AwaitSignals struct {
	FirstSignalTime time.Time
	Signal1Received bool
	Signal2Received bool
	Signal3Received bool
}

func (a *AwaitSignals) Listen(ctx workflow.Context) {

	log := workflow.GetLogger(ctx)

	for {
		selector := workflow.NewSelector(ctx)
		selector.AddReceive(workflow.GetSignalChannel(ctx, "Signal1"), func(c workflow.ReceiveChannel, more bool) {
			c.Receive(ctx, nil)
			a.Signal1Received = true
			log.Info("Received signal 1")
		})
		selector.AddReceive(workflow.GetSignalChannel(ctx, "Signal2"), func(c workflow.ReceiveChannel, more bool) {
			c.Receive(ctx, nil)
			a.Signal2Received = true
			log.Info("Received signal 2")
		})
		selector.AddReceive(workflow.GetSignalChannel(ctx, "Signal3"), func(c workflow.ReceiveChannel, more bool) {
			c.Receive(ctx, nil)
			a.Signal3Received = true
			log.Info("Received signal 3")
		})
		selector.Select(ctx)
		if a.FirstSignalTime.IsZero() {
			a.FirstSignalTime = workflow.Now(ctx)
		}
	}
}

func (a *AwaitSignals) GetNextTimeout(ctx workflow.Context) (time.Duration, error) {

	// 1. 安全檢查：如果第一個訊號都還沒來，就不應該呼叫這個函式
	if a.FirstSignalTime.IsZero() {
		panic("FirstSignalTime is not yet set")
	}

	// 2. 計算「已經用掉多少時間」
	total := workflow.Now(ctx).Sub(a.FirstSignalTime)
	// 3. 計算「總共還剩多少壽命」
	totalLeft := FromFirstSignalTimeout - total

	// 4. 如果壽命已經用完了 (<= 0)，直接報錯 Timeout
	if totalLeft <= 0 {
		return 0, temporal.NewApplicationError("FromFirstSignalTimeout", "timeout")
	}

	// 5. 比較兩種限制，取最小者
	if SignalToSignalTimeout < totalLeft {
		return SignalToSignalTimeout, nil
	}
	return totalLeft, nil
}

func AwaitSignalsWorkflow(ctx workflow.Context) (err error) {
	log := workflow.GetLogger(ctx)

	var a AwaitSignals
	// Listen to signals in a different goroutine
	workflow.Go(ctx, a.Listen)

	// Wait for Signal1
	err = workflow.Await(ctx, func() bool {
		return a.Signal1Received
	})
	// Cancellation
	if err != nil {
		return
	}
	log.Info("Signal1 Processed")

	// Wait for Signal2
	timeout, err := a.GetNextTimeout(ctx)
	// No time left. At this point this cannot really happen.
	if err != nil {
		return
	}
	ok, err := workflow.AwaitWithTimeout(ctx, timeout, func() bool {
		return a.Signal2Received
	})
	// Cancellation
	if err != nil {
		return
	}
	// timeout
	if !ok {
		return temporal.NewApplicationError("Timed out waiting for signal2", "timeout")
	}
	log.Info("Signal2 Processed")

	// Wait for Signal3
	timeout, err = a.GetNextTimeout(ctx)
	// No time left.
	if err != nil {
		return
	}
	ok, err = workflow.AwaitWithTimeout(ctx, timeout, func() bool {
		return a.Signal3Received
	})
	// Cancellation
	if err != nil {
		return
	}
	// timeout
	if !ok {
		return temporal.NewApplicationError("Timed out waiting for signal3", "timeout")
	}
	log.Info("Signal3 Processed")
	return nil
}
