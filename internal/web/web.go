// HTTP-слой: страница статуса для человека, JSON для мониторинга и healthz.
package web

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"html/template"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"time"

	"stocksync/internal/state"
)

//go:embed templates/*.html templates/parts/*.html static/*
var assets embed.FS

const (
	readHeaderTimeout = 5 * time.Second
	shutdownTimeout   = 5 * time.Second
)

type Server struct {
	opts  Options
	store *state.Store
	log   *slog.Logger
	pages *template.Template
	http  *http.Server
}

func NewServer(addr string, opts Options, store *state.Store, log *slog.Logger) (*Server, error) {
	pages, err := template.ParseFS(assets, "templates/*.html", "templates/parts/*.html")
	if err != nil {
		return nil, err
	}
	static, err := fs.Sub(assets, "static")
	if err != nil {
		return nil, err
	}

	server := &Server{opts: opts, store: store, log: log, pages: pages}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /", server.handlePage)
	mux.HandleFunc("GET /api/status", server.handleStatus)
	mux.HandleFunc("GET /healthz", server.handleHealth)
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServer(http.FS(static))))

	server.http = &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
	}
	return server, nil
}

// поднимает сервер и гасит его по отмене контекста, чтобы проход успел сохранить состояние.
func (s *Server) Run(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.http.Addr)
	if err != nil {
		return err
	}
	s.log.Info("web ui listening", "addr", listener.Addr().String(), "url", "http://"+listener.Addr().String())

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := s.http.Shutdown(shutdownCtx); err != nil {
			s.log.Warn("web ui shutdown failed", "error", err)
		}
	}()

	if err := s.http.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// отдаёт маршруты наружу: тесты поднимают httptest на том же обработчике.
func (s *Server) Handler() http.Handler {
	return s.http.Handler
}

func (s *Server) status() Status {
	return Build(time.Now(), s.opts, s.store.Snapshot())
}

func (s *Server) handlePage(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}

	var page bytes.Buffer
	if err := s.pages.ExecuteTemplate(&page, "layout", s.status()); err != nil {
		s.log.Error("status page render failed", "error", err)
		http.Error(w, "не удалось собрать страницу", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = page.WriteTo(w)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	status := s.status()

	body, err := json.Marshal(status)
	if err != nil {
		s.log.Error("status json failed", "error", err)
		http.Error(w, "не удалось собрать статус", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(body)
}

// healthz отвечает 503 только когда сервис действительно не может работать:
// устаревший файл или недостоверная выгрузка — это проблема данных, а не сервиса.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	status := s.status()

	code := http.StatusOK
	reason := ""
	switch {
	case status.Queue.AuthStuck:
		code, reason = http.StatusServiceUnavailable, "WB token rejected, sending stopped"
	case status.Pass.Stuck:
		code, reason = http.StatusServiceUnavailable, "pass is stuck"
	case !status.File.Exists:
		code, reason = http.StatusServiceUnavailable, "export file is missing"
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)

	body := map[string]any{"status": "ok", "health": status.Health, "lastPassAt": "", "stale": status.File.Stale}
	if reason != "" {
		body["status"] = "fail"
		body["reason"] = reason
	}
	if status.LastPass != nil {
		body["lastPassAt"] = status.LastPass.StartedAt
	}
	_ = json.NewEncoder(w).Encode(body)
}
