// Чтение .env из рабочего каталога: одна команда запуска без ручного export.
// Файл необязателен, настоящие переменные окружения главнее.
package config

import (
	"os"
	"strings"
)

// читает .env и добавляет только те ключи, которых нет в окружении.
func loadDotEnv(path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	// блокнот Windows пишет BOM: без него BOM прилипает к имени первого ключа
	text := strings.TrimPrefix(string(data), "\ufeff")
	for _, line := range strings.Split(text, "\n") {
		key, value, ok := parseDotEnvLine(line)
		if !ok {
			continue
		}
		// пустая переменная в оболочке считается незаданной: .env её дополняет
		if os.Getenv(key) != "" {
			continue
		}
		_ = os.Setenv(key, value)
	}
}

// строка вида KEY=value, с export, комментариями и кавычками.
func parseDotEnvLine(line string) (string, string, bool) {
	line = strings.TrimSpace(line)
	if line == "" || strings.HasPrefix(line, "#") {
		return "", "", false
	}
	line = strings.TrimPrefix(line, "export ")
	key, value, found := strings.Cut(line, "=")
	if !found {
		return "", "", false
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return "", "", false
	}
	value = strings.TrimSpace(value)
	if len(value) >= 2 {
		if (value[0] == '"' && value[len(value)-1] == '"') || (value[0] == '\'' && value[len(value)-1] == '\'') {
			return key, value[1 : len(value)-1], true
		}
	}
	// в кавычках решётка остаётся частью значения, без кавычек — начало комментария
	if cut := strings.Index(value, " #"); cut >= 0 {
		value = value[:cut]
	}
	if cut := strings.Index(value, "\t#"); cut >= 0 {
		value = value[:cut]
	}
	value = strings.TrimSpace(value)
	return key, value, true
}
