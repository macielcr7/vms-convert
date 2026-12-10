package dependency

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestTCPCheckerName(t *testing.T) {
	t.Parallel()

	checker := NewTCPChecker("rabbitmq", "127.0.0.1:5672")
	if checker.Name() != "rabbitmq" {
		t.Fatalf("Name()=%q", checker.Name())
	}
}

func TestTCPCheckerCheck_MissingPort(t *testing.T) {
	t.Parallel()

	checker := NewTCPChecker("rabbitmq", "127.0.0.1")
	err := checker.Check(context.Background())
	if err == nil || err.Error() != "missing port" {
		t.Fatalf("err=%v", err)
	}
}

func TestTCPCheckerCheck_Success(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	checker := NewTCPChecker("rabbitmq", ln.Addr().String())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := checker.Check(ctx); err != nil {
		t.Fatalf("Check() err=%v", err)
	}
}
