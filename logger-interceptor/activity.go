package loggerinterceptor

import (
	"context"

	"go.temporal.io/sdk/activity"
)

func Activity(ctx context.Context, name string) (string, error) {
	logger := activity.GetLogger(ctx)
	logger.Info("HelloWorld activity started", "name", name)
	return "Hello " + name + "!", nil
}
