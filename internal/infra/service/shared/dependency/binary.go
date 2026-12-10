package dependency

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
)

// BinaryChecker validates whether a required runtime binary is available in PATH.
type BinaryChecker struct {
	name    string
	command string
}

// NewBinaryChecker creates a readiness checker for a required binary.
func NewBinaryChecker(name, command string) BinaryChecker {
	return BinaryChecker{
		name:    name,
		command: command,
	}
}

func (c BinaryChecker) Name() string {
	return c.name
}

func (c BinaryChecker) Check(_ context.Context) error {
	if strings.TrimSpace(c.command) == "" {
		return fmt.Errorf("command is required")
	}
	if _, err := exec.LookPath(c.command); err != nil {
		return err
	}
	return nil
}
