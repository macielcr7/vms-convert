package shared

import "context"

// RuntimeComponent representa um componente de runtime controlado pelo bootstrap.
type RuntimeComponent interface {
	Name() string
	Run(ctx context.Context) error
}

// DependencyChecker representa uma dependência verificada pelo readiness.
type DependencyChecker interface {
	Name() string
	Check(ctx context.Context) error
}
