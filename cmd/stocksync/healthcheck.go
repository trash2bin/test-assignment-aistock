// Проверка живости для контейнера: distroless не содержит ни curl, ни shell,
// поэтому healthcheck выполняет сам бинарник.
package main

import (
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	"stocksync/internal/config"
)

// адрес для проверки: в контейнере сервис слушает 0.0.0.0, но зайти к нему можно только по петле.
func healthURL(cfg *config.Config) string {
	addr := "127.0.0.1:8080"
	if cfg != nil && cfg.WebAddr != "" {
		addr = cfg.WebAddr
	} else if env := os.Getenv("WEB_ADDR"); env != "" {
		addr = env
	}

	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "http://" + addr + "/healthz"
	}
	switch host {
	case "", "0.0.0.0", "::", "[::]":
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port) + "/healthz"
}

func runHealthcheck(configPath string) error {
	cfg, _ := config.Load(configPath)

	client := &http.Client{Timeout: 3 * time.Second}
	response, err := client.Get(healthURL(cfg))
	if err != nil {
		return fmt.Errorf("healthz недоступен: %w", err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("healthz ответил %d: %s", response.StatusCode, healthHint(response.StatusCode))
	}
	return nil
}

// 503 значит, что сервис жив, но остатки не отправляются: это и есть смысл healthcheck.
func healthHint(code int) string {
	if code == http.StatusServiceUnavailable {
		return "сервис работает, но остатки не отправляются"
	}
	return "сервис не отвечает как ожидалось"
}
