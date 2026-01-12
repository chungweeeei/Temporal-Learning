package greeting

import (
	"context"
	"fmt"
	"time"

	"github.com/fatih/color"
)

func Greet(ctx context.Context, namd string) (string, error) {
	select {
	case <-time.After(1 * time.Second):
		color.Cyan("Finished sleeping")
		return fmt.Sprintf("Hello, %s!", namd), nil
	case <-ctx.Done():
		color.Red("Receive context cancel signal")
		return "", ctx.Err()
	}
}
