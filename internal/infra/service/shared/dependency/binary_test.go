package dependency

import (
	"context"
	"testing"
)

func TestBinaryCheckerCheck(t *testing.T) {
	checker := NewBinaryChecker("go", "go")
	if err := checker.Check(context.Background()); err != nil {
		t.Fatalf("Check() err=%v", err)
	}
}
