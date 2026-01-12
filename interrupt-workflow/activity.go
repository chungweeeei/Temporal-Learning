package cancellation

import (
	"context"
	"time"

	"github.com/fatih/color"
	"go.temporal.io/sdk/activity"
)

type Activities struct{}

func (a *Activities) ActivityToBeCanceled(ctx context.Context) (string, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("Activity started, to cancel the Workflow Execution and this Activity, use 'go run cancel/cancel/main.go " +
		"-w <WorkflowID>' or use the CLI: 'temporal workflow cancel --workflow-id <WorkflowID>'")

	// Go的time.After是一個微小的陷阱
	// 當你使用 time.After(1 * time.Second) 放在 for 迴圈裡時，每一次迴圈都會創建一個新的計時器。
	// 雖然 Go 的 select 在多個 case 同時滿足時會隨機選一個（公平競爭），但在這種連續的 for-select 迴圈中，如果網路或系統稍微有一點延遲（Cancel 訊號處理），程式很容易就「滑進」了下一個 1 秒的等待中。
	// Ticker 寫法，這在 Go 社群中通常被認為是比在 loop 中使用 time.After 更好的實踐，因為它對資源更友善，且行為更可預測。
	// select {
	// case <-time.After(1 * time.Second):
	// 	// 印出 Heartbeat
	// case <-ctx.Done():
	// 	// 停止
	// }

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if ctx.Err() != nil {
				return "I am canceled (detected in ticker)", ctx.Err()
			}
			color.Green("Heartbeating alive at " + time.Now().Format(time.RFC3339))
			activity.RecordHeartbeat(ctx, "")
		case <-ctx.Done():
			// Activity 會收到 ctx.Done()的通知（也就是收到Cancel訊號）的時機，主要有以下幾種狀況
			// 1.「大老闆」不做了 (Workflow 被取消)
			// 	  這是最常見的情況。當你在外部下達指令（例如 temporal workflow cancel）要取消整個 Workflow 時，Workflow 就會通知底下正在跑的所有 Activity：「不用忙了，大家收工」。

			// 2.「時間」到了 (Timeout)
			//    你在前面設定的 StartToCloseTimeout (30分鐘)。如果時間一到工作還沒回傳結果，系統就會判定這項工作失敗/逾時，這時候 ctx.Done() 也會收到通知，告訴你「時間到了，請停止」。

			// 3.「報平安」失敗時 (Heartbeat Error)
			//    這是一個很重要的細節。當你呼叫 activity.RecordHeartbeat(ctx, "") 時，如果 Workflow 已經被取消（或者 Server 認為你已經掛了），這個函式會回傳錯誤，或者 ctx.Done() 會同時被觸發。
			color.Red("This Activity is canceled!")
			return "I am canceled by Done", nil
		}
	}
}

func (a *Activities) CleanupActivity(ctx context.Context) error {
	logger := activity.GetLogger(ctx)
	logger.Info("Cleanup Activity running.")
	return nil
}

func (a *Activities) ActivityToBeSkipped(ctx context.Context) error {
	logger := activity.GetLogger(ctx)
	logger.Info("This Activity is skipped due to cancellation.")
	return nil
}
