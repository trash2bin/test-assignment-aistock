package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDefaultsAreValid(t *testing.T) {
	cfg := Defaults()
	cfg.Token = "test-token-value"
	cfg.WarehouseID = 918681
	if err := cfg.Validate(); err != nil {
		t.Fatalf("дефолтный конфиг должен быть валиден: %v", err)
	}
}

func TestValidateCollectsAllProblems(t *testing.T) {
	cfg := Defaults()
	cfg.WarehouseID = 918681
	cfg.Token = ""
	cfg.WarehouseID = 0
	cfg.RPS = 50
	cfg.SendMode = "fast"
	cfg.BatchSize = 5000
	cfg.ContentURL = "ftp://example.com"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("ожидалась ошибка валидации")
	}
	msg := err.Error()
	for _, want := range []string{"WB_TOKEN", "WB_WAREHOUSE_ID", "RPS", "SEND_MODE", "BATCH_SIZE", "WB_CONTENT_URL"} {
		if !strings.Contains(msg, want) {
			t.Errorf("в ошибке нет %s:\n%s", want, msg)
		}
	}
}

func TestLoadFileMergesDefaults(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	body := `{"token":"abc","interval":"15s","warehouse_id":42,"quota_reserve":0.5}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Interval.D() != 15*time.Second {
		t.Errorf("interval = %v, ожидалось 15s", cfg.Interval.D())
	}
	if cfg.WarehouseID != 42 {
		t.Errorf("warehouse_id = %d, ожидалось 42", cfg.WarehouseID)
	}
	if cfg.QuotaReserve != 0.5 {
		t.Errorf("quota_reserve = %v, ожидалось 0.5", cfg.QuotaReserve)
	}
	if cfg.BatchSize != Defaults().BatchSize {
		t.Errorf("batch_size должен остаться дефолтным, получено %d", cfg.BatchSize)
	}
	if cfg.ContentURL != Defaults().ContentURL {
		t.Errorf("content_url должен остаться дефолтным, получено %q", cfg.ContentURL)
	}
}

func TestLoadMissingFileUsesDefaults(t *testing.T) {
	cfg, err := Load(filepath.Join(t.TempDir(), "absent.json"))
	if err == nil {
		t.Fatal("без токена конфиг не должен проходить валидацию")
	}
	if cfg != nil {
		t.Fatal("при ошибке конфиг не возвращается")
	}
	if !strings.Contains(err.Error(), "WB_TOKEN") {
		t.Errorf("ожидалась жалоба на токен, получено: %v", err)
	}
}

func TestEnvOverridesFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(`{"token":"from-file","interval":"90s"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("WB_TOKEN", "from-env")
	t.Setenv("WB_WAREHOUSE_ID", "918681")
	t.Setenv("SYNC_INTERVAL", "5s")
	t.Setenv("VERIFY_AFTER_SEND", "false")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Token != "from-env" {
		t.Errorf("токен из окружения должен побеждать файл, получено %q", cfg.Token)
	}
	if cfg.Interval.D() != 5*time.Second {
		t.Errorf("интервал = %v, ожидалось 5s", cfg.Interval.D())
	}
	if cfg.VerifyAfterSend {
		t.Error("VERIFY_AFTER_SEND=false не применился")
	}
}

func TestEnvBadValueReportsKey(t *testing.T) {
	t.Setenv("RPS", "много")
	_, err := Load(filepath.Join(t.TempDir(), "absent.json"))
	if err == nil || !strings.Contains(err.Error(), "RPS") {
		t.Fatalf("ожидалась ошибка про RPS, получено: %v", err)
	}
}

func TestDurationJSONRoundTrip(t *testing.T) {
	var d Duration
	if err := json.Unmarshal([]byte(`"2m30s"`), &d); err != nil {
		t.Fatalf("строка: %v", err)
	}
	if d.D() != 150*time.Second {
		t.Errorf("получено %v, ожидалось 2m30s", d.D())
	}

	if err := json.Unmarshal([]byte(`150000000000`), &d); err != nil {
		t.Fatalf("число: %v", err)
	}
	if d.D() != 150*time.Second {
		t.Errorf("получено %v, ожидалось 2m30s", d.D())
	}

	out, err := json.Marshal(Duration(time.Minute))
	if err != nil || string(out) != `"1m0s"` {
		t.Errorf("маршалинг: %s, %v", out, err)
	}
}

func TestMaskedToken(t *testing.T) {
	cfg := Defaults()
	if got := cfg.MaskedToken(); got != "(не задан)" {
		t.Errorf("пустой токен: %q", got)
	}
	cfg.Token = "short"
	if got := cfg.MaskedToken(); got != "***" {
		t.Errorf("короткий токен: %q", got)
	}
	cfg.Token = "eyJhbGciOiJFUzI1NiIs-demo-1234"
	if got := cfg.MaskedToken(); got != "***1234" {
		t.Errorf("длинный токен: %q", got)
	}
	if got := cfg.Redacted().Token; strings.Contains(got, "eyJhbGci") {
		t.Errorf("в redacted остался токен: %q", got)
	}
}

func TestEffectiveDryRun(t *testing.T) {
	cases := []struct {
		name      string
		mutate    func(*Config)
		confirmed bool
		want      bool
	}{
		{"по умолчанию ждём подтверждения", func(c *Config) {}, false, true},
		{"подтверждено в состоянии", func(c *Config) {}, true, false},
		{"подтверждено в конфиге", func(c *Config) { c.Confirmed = true }, false, false},
		{"пауза отключена настройкой", func(c *Config) { c.FirstRunConfirm = false }, false, false},
		{"явный dry-run сильнее подтверждения", func(c *Config) { c.DryRun = true }, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Defaults()
			cfg.Token = "t"
			tc.mutate(cfg)
			if got := cfg.EffectiveDryRun(tc.confirmed); got != tc.want {
				t.Errorf("EffectiveDryRun = %t, ожидалось %t", got, tc.want)
			}
		})
	}
}

func TestZeroConfirmationsValidation(t *testing.T) {
	cases := map[int]bool{-2: false, -1: true, 0: true, 1: true, 2: true}
	for value, ok := range cases {
		cfg := Defaults()
		cfg.Token = "test-token"
		cfg.WarehouseID = 918681
		cfg.ZeroConfirmations = value
		err := cfg.Validate()
		if ok && err != nil {
			t.Fatalf("ZERO_CONFIRMATIONS=%d отвергнут: %v", value, err)
		}
		if !ok && err == nil {
			t.Fatalf("ZERO_CONFIRMATIONS=%d должен быть отвергнут", value)
		}
	}
}

// блокнот Windows сохраняет .env с BOM: без снятия BOM первый ключ не применяется.
func TestDotEnvWithBOMIsRead(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	body := append([]byte{0xEF, 0xBB, 0xBF}, []byte("WB_TOKEN=from-dotenv\nWB_WAREHOUSE_ID=918681\n")...)
	if err := os.WriteFile(".env", body, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WB_TOKEN", "")
	t.Setenv("WB_WAREHOUSE_ID", "")
	t.Setenv("STATE_PATH", filepath.Join(dir, "state.json"))

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Token != "from-dotenv" {
		t.Fatalf("WB_TOKEN = %q, ожидалось from-dotenv: BOM попал в имя ключа", cfg.Token)
	}
}

func TestDotEnvInlineCommentIsStripped(t *testing.T) {
	cases := []struct{ line, want string }{
		{"WB_TOKEN=abc123 # боевой токен", "abc123"},
		{"WB_TOKEN=abc123\t# боевой токен", "abc123"},
		{"WB_TOKEN=\"abc # не комментарий\"", "abc # не комментарий"},
		{"WB_TOKEN=abc#5", "abc#5"},
	}
	for _, tc := range cases {
		_, value, ok := parseDotEnvLine(tc.line)
		if !ok {
			t.Fatalf("%q не разобрана", tc.line)
		}
		if value != tc.want {
			t.Errorf("%q → %q, ожидалось %q", tc.line, value, tc.want)
		}
	}
}

func TestLoadReadsDotEnv(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.WriteFile(".env", []byte(
		"# комментарий\nWB_TOKEN=from-dotenv\nWB_WAREHOUSE_ID=918681\nSTOCKS_PATH=\"/tmp/s.csv\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WB_TOKEN", "")
	t.Setenv("WB_WAREHOUSE_ID", "")
	t.Setenv("STOCKS_PATH", "")
	t.Setenv("STATE_PATH", filepath.Join(dir, "state.json"))

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Token != "from-dotenv" || cfg.WarehouseID != 918681 || cfg.StocksPath != "/tmp/s.csv" {
		t.Fatalf("значения из .env не применились: token=%q склад=%d файл=%q",
			cfg.Token, cfg.WarehouseID, cfg.StocksPath)
	}
}

func TestDotEnvDoesNotOverrideEnvironment(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.WriteFile(".env", []byte("WB_TOKEN=from-dotenv\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WB_TOKEN", "from-shell")

	loadDotEnv(".env")
	if got := os.Getenv("WB_TOKEN"); got != "from-shell" {
		t.Fatalf("настоящее окружение главнее .env: %q", got)
	}
}

// срок предупреждения об истечении токена настраивается, по умолчанию неделя.
func TestTokenWarnDays(t *testing.T) {
	t.Setenv("WB_TOKEN", "token")
	t.Setenv("WB_WAREHOUSE_ID", "918681")

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.TokenWarnDays != 7 {
		t.Fatalf("по умолчанию TokenWarnDays = %d, ожидалось 7", cfg.TokenWarnDays)
	}

	t.Setenv("TOKEN_WARN_DAYS", "0")
	cfg, err = Load("")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.TokenWarnDays != 0 {
		t.Fatalf("TokenWarnDays = %d, ожидалось 0", cfg.TokenWarnDays)
	}
}
