package controllers

import (
	"log/slog"
	"net/http"
	"time"
)

// statusRecorder wraps http.ResponseWriter to capture the HTTP status code
// written by a handler. Without this, we can only see the response body —
// the status code is swallowed inside WriteHeader and inaccessible after the fact.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

// WriteHeader intercepts the status code before passing it to the real writer.
func (sr *statusRecorder) WriteHeader(status int) {
	sr.status = status
	sr.ResponseWriter.WriteHeader(status)
}

// WithTiming wraps any http.HandlerFunc and logs:
//   - handler name (for multi-route services like this one)
//   - HTTP method and path
//   - response status code (200 = ACK, 500 = NACK/retry)
//   - total wall-clock duration in milliseconds
//
// Usage — wrap at the route registration site in main.go:
//
//	mux.HandleFunc(path, controllers.WithTiming("HandleWalletPush", controllers.HandleWalletPush(cfg, pub)))
//
// No changes required inside any controller. This is a pure decorator.
func WithTiming(name string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Wrap the ResponseWriter so we can read the status code after the fact
		rec := &statusRecorder{
			ResponseWriter: w,
			status:         http.StatusOK, // default if handler never calls WriteHeader
		}

		next(rec, r)

		duration := time.Since(start)

		slog.Info("[TIMING ⏱️] Handler completed",
			"handler", name,
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", duration.Milliseconds(),
			"duration_us", duration.Microseconds(), // finer granularity for sub-ms ops
		)
	}
}
