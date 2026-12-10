package httpapi

import (
	"context"
	"net/http"
)

type readinessChecker interface {
	Check(ctx context.Context) (bool, map[string]string)
}

func NewRouter(readiness readinessChecker, metrics http.Handler) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	mux.HandleFunc("/readyz", func(w http.ResponseWriter, req *http.Request) {
		if readiness == nil {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ready"))
			return
		}

		ready, _ := readiness.Check(req.Context())
		if ready {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ready"))
			return
		}

		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("not_ready"))
	})

	if metrics != nil {
		mux.Handle("/metrics", metrics)
	}

	return mux
}
