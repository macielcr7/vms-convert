package shared

import (
	"context"
	"time"
)

// ReadinessService agrega checagens de dependências do serviço.
type ReadinessService struct {
	timeout time.Duration
	deps    []DependencyChecker
}

// NewReadinessService cria um agregador de readiness para o serviço.
func NewReadinessService(timeout time.Duration, deps ...DependencyChecker) *ReadinessService {
	if timeout <= 0 {
		timeout = 250 * time.Millisecond
	}

	return &ReadinessService{
		timeout: timeout,
		deps:    deps,
	}
}

// Check executa todas as checagens e retorna o mapa de status textual.
func (s *ReadinessService) Check(ctx context.Context) (bool, map[string]string) {
	status := make(map[string]string, len(s.deps))
	ready := true

	for _, dep := range s.deps {
		checkCtx, cancel := context.WithTimeout(ctx, s.timeout)
		err := dep.Check(checkCtx)
		cancel()

		if err != nil {
			ready = false
			status[dep.Name()] = err.Error()
			continue
		}

		status[dep.Name()] = "ok"
	}

	return ready, status
}
