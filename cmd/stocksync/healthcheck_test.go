// Проверка флага -healthcheck: адрес для контейнера и код выхода по ответу /healthz.
package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"stocksync/internal/config"
)

// внутри контейнера сервис слушает 0.0.0.0, но проверять себя должен по петле.
func TestHealthURLReplacesWildcardHost(t *testing.T) {
	cases := map[string]string{
		"0.0.0.0:8080":   "http://127.0.0.1:8080/healthz",
		":8080":          "http://127.0.0.1:8080/healthz",
		"[::]:8080":      "http://127.0.0.1:8080/healthz",
		"127.0.0.1:8080": "http://127.0.0.1:8080/healthz",
		"localhost:9000": "http://localhost:9000/healthz",
	}

	for addr, want := range cases {
		got := healthURL(&config.Config{WebAddr: addr})
		if got != want {
			t.Errorf("%s → %s, ожидалось %s", addr, got, want)
		}
	}
}

func TestHealthcheckSucceedsOnOK(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			t.Errorf("запрошен %s, ожидался /healthz", r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	t.Setenv("WEB_ADDR", strings.TrimPrefix(server.URL, "http://"))
	if err := runHealthcheck(""); err != nil {
		t.Fatalf("healthcheck должен пройти: %v", err)
	}
}

func TestHealthcheckFailsOnUnavailable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	t.Setenv("WEB_ADDR", strings.TrimPrefix(server.URL, "http://"))
	err := runHealthcheck("")
	if err == nil {
		t.Fatal("503 должен считаться неуспехом")
	}
	if !strings.Contains(err.Error(), "остатки не отправляются") {
		t.Fatalf("в ошибке нет объяснения: %v", err)
	}
}

func TestHealthcheckFailsWhenNothingListens(t *testing.T) {
	// порт из закрытого соединения: слушателя там заведомо нет
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	addr := strings.TrimPrefix(server.URL, "http://")
	server.Close()

	t.Setenv("WEB_ADDR", addr)
	if err := runHealthcheck(""); err == nil {
		t.Fatal("недоступный сервис должен считаться неуспехом")
	}
}
