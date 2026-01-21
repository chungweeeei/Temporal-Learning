package sleepfordays

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/activity"
)

// A stub Activity for sending an email.
func SendEmailActivity(ctx context.Context, msg string) error {
	logger := activity.GetLogger(ctx)
	logger.Info(fmt.Sprintf(`Sending email: "%v"\n`, msg))
	return nil
}
