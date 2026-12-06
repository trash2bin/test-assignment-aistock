// HTTP-слой: страница статуса для человека, JSON для мониторинга и healthz.
package web

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"html/template"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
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
	opts    Options
	store   *state.Store
	log     *slog.Logger
	pages   *template.Template
	http    *http.Server
	ops     *Ops
	actions *Actions
	// хост из WEB_ADDR: единственное имя, которому разрешено менять остатки
	allowedHost string
}

// Deps — то, что нужно странице и кнопкам; nil-поля отключают действия.
type Deps struct {
	Actions *Actions
	// Base отменяется при остановке сервиса: ручной проход не должен жить после SIGTERM.
	Base context.Context
}

func NewServer(addr string, opts Options, store *state.Store, log *slog.Logger, deps Deps) (*Server, error) {
	pages, err := template.ParseFS(assets, "templates/*.html", "templates/parts/*.html")
	if err != nil {
		return nil, err
	}
	static, err := fs.Sub(assets, "static")
	if err != nil {
		return nil, err
	}

	base := deps.Base
	if base == nil {
		base = context.Background()
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	server := &Server{
		opts: opts, store: store, log: log, pages: pages,
		ops: NewOps(base, log), actions: deps.Actions, allowedHost: host,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /", server.handlePage)
	mux.HandleFunc("GET /api/status", server.handleStatus)
	mux.HandleFunc("GET /healthz", server.handleHealth)
	mux.HandleFunc("GET /api/ops", server.handleOps)
	mux.HandleFunc("POST /actions/{kind}", server.handleAction)
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServer(http.FS(static))))

	server.http = &http.Server{
		Addr:              addr,
		Handler:           securityHeaders(mux),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 16,
	}
	return server, nil
}

// страницу нельзя вставить в чужой iframe: иначе клик по «Включить запись»
// подсовывается человеку с чужого сайта.
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		header.Set("X-Frame-Options", "DENY")
		header.Set("Content-Security-Policy", "frame-ancestors 'none'")
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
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
	opts := s.opts
	// CONFIRMED=true в настройках тоже включает запись: страница не должна врать
	opts.Confirmed = opts.Confirmed || s.store.Confirmed()
	if opts.Runtime.DryRun != nil {
		opts.DryRun = opts.Runtime.DryRun()
	}

	status := Build(time.Now(), opts, s.store.Snapshot())
	status.Ops = s.ops.Snapshot()
	status.CanAct = s.actions != nil
	// рядом с кнопками уже написано, что запись выключена: второй раз не повторяем
	if status.CanAct {
		status.Attention = withoutKeys(status.Attention, "dry_run", "first_run")
		status.Notes = withoutKeys(status.Notes, "dry_run", "first_run")
	}
	// плановый проход тоже мешает нажать кнопку: иначе человек получает 409, которого не ждал
	status.Busy = s.ops.Running() || status.Pass.InProgress
	status.ReloadKey = reloadKey(status)
	return status
}

func withoutKeys(banners []Banner, keys ...string) []Banner {
	kept := banners[:0]
	for _, banner := range banners {
		skip := false
		for _, key := range keys {
			if banner.Key == key {
				skip = true
				break
			}
		}
		if !skip {
			kept = append(kept, banner)
		}
	}
	return kept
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

func (s *Server) handleOps(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ops": s.ops.Snapshot(), "running": s.ops.Running()})
}

// действие отвечает сразу идентификатором: проход идёт минуты, браузер столько не ждёт.
const maxActionBody = 4 << 10

func (s *Server) handleAction(w http.ResponseWriter, r *http.Request) {
	kind := r.PathValue("kind")
	title, ok := actionTitle(kind)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "неизвестное действие"})
		return
	}
	// тело действиям не нужно: читаем в никуда, но с ограничением, чтобы его нельзя было залить
	r.Body = http.MaxBytesReader(w, r.Body, maxActionBody)
	if _, err := io.Copy(io.Discard, r.Body); err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "request body is too large"})
		return
	}
	if !s.sameOrigin(r) {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "cross-origin request is not allowed"})
		return
	}
	if s.actions == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": errNoActions.Error()})
		return
	}

	op, err := s.ops.Start(kind, title, func(ctx context.Context) (string, []OpDetail, error) {
		return s.actions.Run(ctx, kind)
	})
	if errors.Is(err, ErrBusy) {
		writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error()})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusAccepted, op)
}

// страница и действия живут на одном адресе, поэтому чужой Origin — это чужая вкладка:
// без проверки любой сайт мог бы POST-формой включить запись остатков.
func (s *Server) sameOrigin(r *http.Request) bool {
	if site := r.Header.Get("Sec-Fetch-Site"); site != "" && site != "same-origin" && site != "none" {
		return false
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	parsed, err := url.Parse(origin)
	if err != nil {
		return false
	}
	if parsed.Host != r.Host {
		return false
	}
	// совпадение Host с Origin ничего не значит при DNS-rebinding: чужой домен
	// резолвится в наш адрес и присылает свой же Host. Свой адрес — только
	// localhost или IP-литерал, домен в Host считаем чужим.
	host := r.Host
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	host = strings.Trim(host, "[]")
	if host == "localhost" || net.ParseIP(host) != nil {
		return true
	}
	return host == s.allowedHost
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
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
// устаревший файл, недостоверная выгрузка и её отсутствие — проблема данных, а не сервиса.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	status := s.status()

	code := http.StatusOK
	reason := ""
	switch {
	case status.Queue.AuthStuck:
		code, reason = http.StatusServiceUnavailable, "WB token rejected, sending stopped"
	case status.Pass.Stuck:
		code, reason = http.StatusServiceUnavailable, "pass is stuck"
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
