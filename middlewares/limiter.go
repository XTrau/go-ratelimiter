package middlewares

import (
	"context"
	"net/http"
)

type Limiter interface {
	Allow(ctx context.Context, key string, cost int) (bool, error)
}

func LimiterMiddleware(h http.Handler, l Limiter) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		allowed, err := l.Allow(r.Context(), r.RemoteAddr, 1)
		if err != nil {
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			return
		}

		if !allowed {
			http.Error(w, http.StatusText(http.StatusTooManyRequests), http.StatusTooManyRequests)
			return
		}

		h.ServeHTTP(w, r)
	})
}
