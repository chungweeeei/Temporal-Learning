package saga

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"go.uber.org/multierr"
)

func TransferMoney(ctx workflow.Context, transferDetails TransferDetails) error {

	retryPolicy := &temporal.RetryPolicy{
		InitialInterval:    time.Second,
		BackoffCoefficient: 2.0,
		MaximumInterval:    time.Minute,
		MaximumAttempts:    3,
	}

	options := workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy:         retryPolicy,
	}

	ctx = workflow.WithActivityOptions(ctx, options)

	// Execute Withdraw Activity
	err := workflow.ExecuteActivity(ctx, Withdraw, transferDetails).Get(ctx, nil)
	if err != nil {
		return err
	}

	// 成功執行後，程式碼立刻利用 defer 註冊了一個補償邏輯
	defer func() {
		if err != nil {
			errCompensation := workflow.ExecuteActivity(ctx, WithdrawCompensation, transferDetails).Get(ctx, nil)
			err = multierr.Append(err, errCompensation)
		}
	}()

	// Execute Deposit Activity
	err = workflow.ExecuteActivity(ctx, Deposit, transferDetails).Get(ctx, nil)
	if err != nil {
		return err
	}

	// 成功執行後，程式碼立刻利用 defer 註冊了一個補償邏輯
	defer func() {
		if err != nil {
			errCompensation := workflow.ExecuteActivity(ctx, DepositCompensation, transferDetails).Get(ctx, nil)
			err = multierr.Append(err, errCompensation)
		}

		// uncomment to have time to shut down worker to simulate worker rolling update and ensure that compensation sequence preserves after restart
		// workflow.Sleep(ctx, 10*time.Second)
	}()

	// Execute StepWithError Activity to simulate failure
	err = workflow.ExecuteActivity(ctx, StepWithError, transferDetails).Get(ctx, nil)
	if err != nil {
		return err
	}

	return nil
}

/*
在golang中, defer是採用後進先出(LIFO)的。所以補償會依照反向順序執行，就像倒帶一樣：
- 先執行存款補償
- 後執行提款補償

這種寫法 (使用 defer) 是 Temporal 在 Go SDK 中實現 Saga 的慣用模式：

代碼簡潔: 不需要寫複雜的 if-else 巢狀結構來判斷哪裡失敗要回滾到哪裡。
自動化管理: 只要 Activity 成功，就立刻把它的「解藥 (補償)」放進堆疊，無論之後哪一步失敗，都會自動依序把解藥吃下去
*/
