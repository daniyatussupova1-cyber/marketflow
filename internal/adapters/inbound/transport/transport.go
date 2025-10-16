package transport

import (
	"context"
	"fmt"
	"log/slog"
	"marketflow/internal/adapters/inbound/handler"
	"net/http"
	"time"
)

type Server struct {
	httpServer *http.Server
	handler    *handler.Handler
}

func NewServer(port int, h *handler.Handler) *Server {
	mux := http.NewServeMux()

	// Маршруты для работы с ценами
	mux.HandleFunc("/prices/latest/", h.GetLatestPrice)
	mux.HandleFunc("/prices/highest/", h.GetHighestPrice)
	mux.HandleFunc("/prices/lowest/", h.GetLowestPrice)
	mux.HandleFunc("/prices/average/", h.GetAveragePrice)

	// Маршруты для переключения режимов
	mux.HandleFunc("/mode/test", h.SwitchMode)
	mux.HandleFunc("/mode/live", h.SwitchMode)

	// Маршрут проверки здоровья
	mux.HandleFunc("/health", h.HealthCheck)

	server := &http.Server{
		Addr:         fmt.Sprintf(":%d", port),
		Handler:      logMiddleware(mux),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	return &Server{
		httpServer: server,
		handler:    h,
	}
}

func (s *Server) Start() error {
	slog.Info("Starting HTTP server", "port", s.httpServer.Addr)
	return s.httpServer.ListenAndServe()
}

func (s *Server) Stop(ctx context.Context) error {
	slog.Info("Stopping HTTP server")
	return s.httpServer.Shutdown(ctx)
}

func logMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}

		next.ServeHTTP(sw, r)

		slog.Info("HTTP request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", sw.status,
			"duration", time.Since(start),
		)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}
