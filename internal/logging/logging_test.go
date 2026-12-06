package logging

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
)

const secret = "eyJhbGciOiJFUzI1NiJ9.secret-payload.signature"

func TestSecretsAreMaskedEverywhere(t *testing.T) {
	var buf bytes.Buffer
	log := newWithWriter(&buf, Options{Level: "debug", Secrets: []string{secret}})

	log.Info("запрос с токеном "+secret, "authorization", secret)
	log.With("component", "wb", "token", secret).Warn("дочерний логгер", slog.Group("req", "header", secret))

	out := buf.String()
	if strings.Contains(out, "secret-payload") {
		t.Fatalf("секрет попал в лог:\n%s", out)
	}
	if !strings.Contains(out, masked) {
		t.Errorf("маска не проставлена:\n%s", out)
	}

	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		var v map[string]any
		if err := json.Unmarshal([]byte(line), &v); err != nil {
			t.Errorf("строка лога не JSON: %v\n%s", err, line)
		}
	}
}

func TestLevelFiltering(t *testing.T) {
	var buf bytes.Buffer
	log := newWithWriter(&buf, Options{Level: "warn"})

	log.Debug("отладка")
	log.Info("информация")
	log.Warn("предупреждение")

	out := buf.String()
	if strings.Contains(out, "отладка") || strings.Contains(out, "информация") {
		t.Errorf("уровень не фильтруется:\n%s", out)
	}
	if !strings.Contains(out, "предупреждение") {
		t.Errorf("WARN потерялся:\n%s", out)
	}
}

func TestEmptySecretIgnored(t *testing.T) {
	var buf bytes.Buffer
	log := newWithWriter(&buf, Options{Level: "info", Secrets: []string{"", "   "}})
	log.Info("обычное сообщение")
	if !strings.Contains(buf.String(), "обычное сообщение") {
		t.Errorf("сообщение потерялось:\n%s", buf.String())
	}
}

func TestNewWritesFile(t *testing.T) {
	path := t.TempDir() + "/logs/service.log"
	log, closeFn, err := New(Options{File: path, Level: "info", MaxSizeMB: 1, MaxBackups: 1, MaxAgeDays: 1})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	log.Info("проверка записи в файл")
	if err := closeFn(); err != nil {
		t.Fatalf("close: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("чтение лога: %v", err)
	}
	if !strings.Contains(string(data), "проверка записи в файл") {
		t.Errorf("в файле нет записи:\n%s", data)
	}
}

// токен может прийти в тексте ошибки от WB: маскировать нужно любое поле, не только строку.
func TestRedactsSecretInErrorAndAnyAttrs(t *testing.T) {
	var buf bytes.Buffer
	log := newWithWriter(&buf, Options{Level: "info", Secrets: []string{"s3cr3t-token"}})

	log.Error("wb failed", "error", errors.New("401 unauthorized: s3cr3t-token"),
		"body", map[string]string{"token": "s3cr3t-token"})

	out := buf.String()
	if strings.Contains(out, "s3cr3t-token") {
		t.Fatalf("секрет попал в лог через поле не-строкового типа: %s", out)
	}
}
