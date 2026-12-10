package shared

import (
	"context"
	"testing"
)

type testRuntimeComponent struct {
	name string
	err  error
}

func (c testRuntimeComponent) Name() string { return c.name }
func (c testRuntimeComponent) Run(context.Context) error {
	return c.err
}

type testDependencyChecker struct {
	name string
	err  error
}

func (c testDependencyChecker) Name() string { return c.name }
func (c testDependencyChecker) Check(context.Context) error {
	return c.err
}

var _ RuntimeComponent = testRuntimeComponent{}
var _ DependencyChecker = testDependencyChecker{}

func TestRuntimeComponentContract(t *testing.T) {
	component := testRuntimeComponent{name: "worker"}

	if component.Name() != "worker" {
		t.Fatalf("Name() = %q", component.Name())
	}
	if err := component.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestDependencyCheckerContract(t *testing.T) {
	checker := testDependencyChecker{name: "database"}

	if checker.Name() != "database" {
		t.Fatalf("Name() = %q", checker.Name())
	}
	if err := checker.Check(context.Background()); err != nil {
		t.Fatalf("Check() error = %v", err)
	}
}
