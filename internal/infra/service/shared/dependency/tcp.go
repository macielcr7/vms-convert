package dependency

import (
	"context"
	"fmt"
	"net"
	"strings"
)

// TCPChecker valida disponibilidade TCP de uma dependência.
type TCPChecker struct {
	name    string
	address string
}

// NewTCPChecker cria uma checagem TCP por nome lógico e endereço.
func NewTCPChecker(name, address string) TCPChecker {
	return TCPChecker{
		name:    name,
		address: address,
	}
}

func (c TCPChecker) Name() string {
	return c.name
}

func (c TCPChecker) Check(ctx context.Context) error {
	if !strings.Contains(c.address, ":") {
		return fmt.Errorf("missing port")
	}

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", c.address)
	if err != nil {
		return err
	}
	_ = conn.Close()
	return nil
}
