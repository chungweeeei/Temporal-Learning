package cancellation

import (
	"errors"
	"fmt"
	"time"

	"github.com/fatih/color"
	"go.temporal.io/sdk/workflow"
)

const WorkflowId = "example-cancellation-workflow"
const TaskQueueName = "cancellation"

func YourWorkflow(ctx workflow.Context) error {
	var a *Activities
	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Minute,
		// StartToCloseTimeout: 這件工作我最多給你 30 分鐘的時間，時間一到如果還沒做完，我就當作失敗了。
		HeartbeatTimeout: 5 * time.Second,
		// HeartbeatTimeout:    因為這件工作可能要做很久，所以我每 5 秒鐘就要確認你還活著。如果你超過 5 秒沒跟我報平安（發送 Heartbeat），我就當作你發生意外（例如電腦當機）掛掉了，然後我會安排重做這件工作。
		WaitForCancellation: true,
		// WaitForCancellation: 如果我（老闆/Workflow）突然決定要取消這件工作，我會等你把手邊的清理工作做完才真的結束，而不是直接把你踢出門外。
	}
	defer func() {
		if !errors.Is(ctx.Err(), workflow.ErrCanceled) {
			return
		}
		// 為何需要建立 Disconnected Context 和 Context（上下文）生命週期機制有關

		// 1.為什麼原本的 ctx 不能用？
		// 	 當 Workflow 接到 Cancel 指令時，原本的 ctx 就像被「切斷電源」了一樣（狀態變成 Canceled）。
		//   在 Temporal（以及 Go 語言規範）中，如果你拿著一個已經「斷電（Canceled）」的 Context 去啟動任何新任務，系統會直接檢查到沒電了，然後立刻拒絕執行。

		// 2.NewDisconnectedContext 是做什麼的？
		//   它就像是在主電源被切斷後，幫你接上一個「獨立電池」。
		//   這個新的 Context (newCtx) 會保留原本的設定（例如 ActivityOptions），但它切斷了與原本「取消訊號」的連結。
		newCtx, _ := workflow.NewDisconnectedContext(ctx)

		// 你可以為清理工作設定專屬的 Options (例如只要 5 分鐘就夠了)
		cleanupOptions := workflow.ActivityOptions{
			StartToCloseTimeout: 5 * time.Minute,
		}

		newCtx = workflow.WithActivityOptions(newCtx, cleanupOptions)

		err := workflow.ExecuteActivity(newCtx, a.CleanupActivity).Get(newCtx, nil)
		if err != nil {
			color.Red(fmt.Sprintf("CleanupActivity failed: %v", err))
		}
	}()

	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	var result string
	err := workflow.ExecuteActivity(ctx, a.ActivityToBeCanceled).Get(ctx, &result)
	color.Cyan(fmt.Sprintf("ActivityToBeCanceled returns %v, %v", result, err))
	// This call to execute the Activity is expected to return an error "canceled".
	// And the Activity Execution is skipped.
	err = workflow.ExecuteActivity(ctx, a.ActivityToBeSkipped).Get(ctx, nil)
	color.Red(fmt.Sprintf("Error from ActivityToBeSkipped: %v", err))
	// Return any errors.
	// If a CanceledError is returned, the Workflow changes to a Canceled state.
	return err
}
