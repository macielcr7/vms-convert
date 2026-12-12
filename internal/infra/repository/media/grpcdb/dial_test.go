package grpcdb

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
)

func TestDial_EmptyAddressReturnsWrappedError(t *testing.T) {
	t.Parallel()

	_, err := Dial(context.Background(), "", 100*time.Millisecond, time.Second)
	if err == nil {
		t.Fatalf("expected error")
	}
	if !strings.Contains(err.Error(), "dial vms-database media:") {
		t.Fatalf("err=%v", err)
	}
}

func TestDial_ReturnsClients(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	server := grpc.NewServer()
	defer server.Stop()

	go func() {
		_ = server.Serve(ln)
	}()

	result, err := Dial(context.Background(), ln.Addr().String(), time.Second, time.Second)
	if err != nil {
		t.Fatalf("Dial() err=%v", err)
	}
	defer result.Conn.Close()

	if result.Conn == nil || result.Media == nil || result.System == nil {
		t.Fatalf("result=%+v", result)
	}
}
