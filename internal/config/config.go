// Пакет config собирает настройки сервиса из дефолтов, config.json и переменных окружения.
// Приоритет: переменные окружения > config.json > дефолты; невалидный конфиг не даёт сервису стартовать.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Режимы отправки остатков.
const (
	SendAuto    = "auto"
	SendPerItem = "per_item"
	SendBatch   = "batch"
)

// Область обнуления остатков, которых нет в выгрузке.
const (
	ZeroCatalog   = "catalog"
	ZeroLastKnown = "last_known"
	ZeroWarehouse = "warehouse"
)

// Политики разбора некорректных данных.
const (
	DupMin  = "min"
	DupLast = "last"
	DupMax  = "max"
	DupSum  = "sum"

	AmountZero = "zero"
	AmountSkip = "skip_row"

	BarcodeSkip     = "skip_row"
	BarcodeSkipPass = "skip_pass"
)

// Duration — time.Duration, который в config.json читается как "60s", а не как число наносекунд.
type Duration time.Duration

func (d Duration) D() time.Duration { return time.Duration(d) }

func (d Duration) String() string { return time.Duration(d).String() }

func (d *Duration) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		v, perr := time.ParseDuration(s)
		if perr != nil {
			return fmt.Errorf("длительность %q: %w", s, perr)
		}
		*d = Duration(v)
		return nil
	}
	var n int64
	if err := json.Unmarshal(data, &n); err != nil {
		return fmt.Errorf("длительность: ожидается строка вида \"60s\"")
	}
	*d = Duration(n)
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(d.String()) }

// полный набор настроек сервиса. Поля сгруппированы по смыслу, чтобы README и .env.example читались как один список.
type Config struct {
	Token          string `json:"token"`
	WarehouseID    int64  `json:"warehouse_id"`
	ContentURL     string `json:"content_url"`
	MarketplaceURL string `json:"marketplace_url"`
	CommonURL      string `json:"common_url"`

	StocksPath string `json:"stocks_path"`
	StatePath  string `json:"state_path"`

	Interval           Duration `json:"interval"`
	WatchInterval      Duration `json:"watch_interval"`
	StaleAfter         Duration `json:"stale_after"`
	RPS                float64  `json:"rps"`
	ContentRPS         float64  `json:"content_rps"`
	QuotaReserve       float64  `json:"quota_reserve"`
	PriorityAging      Duration `json:"priority_aging"`
	RetryInterval      Duration `json:"retry_interval"`
	FullResyncInterval Duration `json:"full_resync_interval"`
	AuthRetryInterval  Duration `json:"auth_retry_interval"`
	TokenWarnDays      int      `json:"token_warn_days"`
	CatalogTTL         Duration `json:"catalog_ttl"`
	BatchSize          int      `json:"batch_size"`
	SmallDelta         int      `json:"small_delta"`
	IsolationBudget    int      `json:"isolation_budget"`
	SendMode           string   `json:"send_mode"`
	ZeroScope          string   `json:"zero_scope"`
	ZeroConfirmations  int      `json:"zero_confirmations"`

	DuplicatePolicy      string  `json:"duplicate_policy"`
	InvalidAmountPolicy  string  `json:"invalid_amount_policy"`
	InvalidBarcodePolicy string  `json:"invalid_barcode_policy"`
	MaxBadRatio          float64 `json:"max_bad_ratio"`
	MaxAmount            int     `json:"max_amount"`
	MaxExportMB          int     `json:"max_export_mb"`

	HTTPTimeout     Duration `json:"http_timeout"`
	ConnectTimeout  Duration `json:"connect_timeout"`
	VerifyAfterSend bool     `json:"verify_after_send"`

	DryRun          bool `json:"dry_run"`
	FirstRunConfirm bool `json:"first_run_confirm"`
	Confirmed       bool `json:"confirmed"`

	WebAddr string `json:"web_addr"`

	LogFile       string `json:"log_file"`
	LogLevel      string `json:"log_level"`
	LogMaxSizeMB  int    `json:"log_max_size_mb"`
	LogMaxBackups int    `json:"log_max_backups"`
	LogMaxAgeDays int    `json:"log_max_age_days"`
}

// возвращает безопасные настройки: запись выключена до подтверждения, политики щадящие.
func Defaults() *Config {
	return &Config{
		ContentURL:     "https://content-api.essentq.ru",
		MarketplaceURL: "https://marketplace-api.essentq.ru",
		CommonURL:      "https://common-api.essentq.ru",

		StocksPath: "stocks.csv",
		StatePath:  "data/state.json",

		Interval:           Duration(60 * time.Second),
		WatchInterval:      Duration(5 * time.Second),
		StaleAfter:         Duration(30 * time.Minute),
		RPS:                1,
		ContentRPS:         5,
		QuotaReserve:       0.25,
		PriorityAging:      Duration(10 * time.Minute),
		RetryInterval:      Duration(30 * time.Second),
		FullResyncInterval: Duration(15 * time.Minute),
		AuthRetryInterval:  Duration(5 * time.Minute),
		CatalogTTL:         Duration(10 * time.Minute),
		BatchSize:          1000,
		SmallDelta:         20,
		IsolationBudget:    20,
		SendMode:           SendAuto,
		ZeroScope:          ZeroCatalog,
		ZeroConfirmations:  2,
		TokenWarnDays:      7,

		DuplicatePolicy:      DupMin,
		InvalidAmountPolicy:  AmountZero,
		InvalidBarcodePolicy: BarcodeSkip,
		MaxBadRatio:          0.05,
		MaxAmount:            100000,
		MaxExportMB:          64,

		HTTPTimeout:     Duration(30 * time.Second),
		ConnectTimeout:  Duration(10 * time.Second),
		VerifyAfterSend: true,

		DryRun:          false,
		FirstRunConfirm: true,
		Confirmed:       false,

		WebAddr: "127.0.0.1:8080",

		LogFile:       "logs/stocksync.log",
		LogLevel:      "info",
		LogMaxSizeMB:  50,
		LogMaxBackups: 5,
		LogMaxAgeDays: 14,
	}
}

// список всех найденных проблем конфигурации, чтобы показать их разом, а не по одной.
type Problems []string

func (p Problems) Error() string {
	return "конфигурация:\n  - " + strings.Join(p, "\n  - ")
}

// читает конфиг по пути (пустой путь — CONFIG_PATH, затем config.json рядом с бинарником),
// накладывает окружение и валидирует результат. Отсутствие файла — не ошибка.
func Load(path string) (*Config, error) {
	loadDotEnv(".env")
	cfg := Defaults()

	if path == "" {
		path = os.Getenv("CONFIG_PATH")
	}
	if path == "" {
		path = "config.json"
	}

	data, err := os.ReadFile(path)
	switch {
	case err == nil:
		if uerr := json.Unmarshal(data, cfg); uerr != nil {
			return nil, fmt.Errorf("config %s: %w", path, uerr)
		}
	case errors.Is(err, fs.ErrNotExist):
		// работаем на дефолтах и окружении
	default:
		return nil, fmt.Errorf("config %s: %w", path, err)
	}

	if err := cfg.applyEnv(os.LookupEnv); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

type envSetter func(c *Config, v string) error

func setStr(dst func(*Config) *string) envSetter {
	return func(c *Config, v string) error { *dst(c) = v; return nil }
}

func setBool(dst func(*Config) *bool) envSetter {
	return func(c *Config, v string) error {
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("ожидается true/false, получено %q", v)
		}
		*dst(c) = b
		return nil
	}
}

func setInt(dst func(*Config) *int) envSetter {
	return func(c *Config, v string) error {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("ожидается целое число, получено %q", v)
		}
		*dst(c) = n
		return nil
	}
}

func setInt64(dst func(*Config) *int64) envSetter {
	return func(c *Config, v string) error {
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return fmt.Errorf("ожидается целое число, получено %q", v)
		}
		*dst(c) = n
		return nil
	}
}

func setFloat(dst func(*Config) *float64) envSetter {
	return func(c *Config, v string) error {
		f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil {
			return fmt.Errorf("ожидается число, получено %q", v)
		}
		*dst(c) = f
		return nil
	}
}

func setDur(dst func(*Config) *Duration) envSetter {
	return func(c *Config, v string) error {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("ожидается длительность вида \"60s\", получено %q", v)
		}
		*dst(c) = Duration(d)
		return nil
	}
}

var envBindings = []struct {
	key string
	set envSetter
}{
	{"WB_TOKEN", setStr(func(c *Config) *string { return &c.Token })},
	{"WB_WAREHOUSE_ID", setInt64(func(c *Config) *int64 { return &c.WarehouseID })},
	{"WB_CONTENT_URL", setStr(func(c *Config) *string { return &c.ContentURL })},
	{"WB_MARKETPLACE_URL", setStr(func(c *Config) *string { return &c.MarketplaceURL })},
	{"WB_COMMON_URL", setStr(func(c *Config) *string { return &c.CommonURL })},

	{"STOCKS_PATH", setStr(func(c *Config) *string { return &c.StocksPath })},
	{"STATE_PATH", setStr(func(c *Config) *string { return &c.StatePath })},

	{"SYNC_INTERVAL", setDur(func(c *Config) *Duration { return &c.Interval })},
	{"WATCH_INTERVAL", setDur(func(c *Config) *Duration { return &c.WatchInterval })},
	{"STALE_AFTER", setDur(func(c *Config) *Duration { return &c.StaleAfter })},
	{"RPS", setFloat(func(c *Config) *float64 { return &c.RPS })},
	{"CONTENT_RPS", setFloat(func(c *Config) *float64 { return &c.ContentRPS })},
	{"QUOTA_RESERVE", setFloat(func(c *Config) *float64 { return &c.QuotaReserve })},
	{"PRIORITY_AGING", setDur(func(c *Config) *Duration { return &c.PriorityAging })},
	{"RETRY_INTERVAL", setDur(func(c *Config) *Duration { return &c.RetryInterval })},
	{"FULL_RESYNC_INTERVAL", setDur(func(c *Config) *Duration { return &c.FullResyncInterval })},
	{"AUTH_RETRY_INTERVAL", setDur(func(c *Config) *Duration { return &c.AuthRetryInterval })},
	{"TOKEN_WARN_DAYS", setInt(func(c *Config) *int { return &c.TokenWarnDays })},
	{"CATALOG_TTL", setDur(func(c *Config) *Duration { return &c.CatalogTTL })},
	{"BATCH_SIZE", setInt(func(c *Config) *int { return &c.BatchSize })},
	{"SMALL_DELTA", setInt(func(c *Config) *int { return &c.SmallDelta })},
	{"ISOLATION_BUDGET", setInt(func(c *Config) *int { return &c.IsolationBudget })},
	{"SEND_MODE", setStr(func(c *Config) *string { return &c.SendMode })},
	{"ZERO_SCOPE", setStr(func(c *Config) *string { return &c.ZeroScope })},
	{"ZERO_CONFIRMATIONS", setInt(func(c *Config) *int { return &c.ZeroConfirmations })},

	{"DUPLICATE_POLICY", setStr(func(c *Config) *string { return &c.DuplicatePolicy })},
	{"INVALID_AMOUNT_POLICY", setStr(func(c *Config) *string { return &c.InvalidAmountPolicy })},
	{"INVALID_BARCODE_POLICY", setStr(func(c *Config) *string { return &c.InvalidBarcodePolicy })},
	{"MAX_BAD_RATIO", setFloat(func(c *Config) *float64 { return &c.MaxBadRatio })},
	{"MAX_AMOUNT", setInt(func(c *Config) *int { return &c.MaxAmount })},
	{"MAX_EXPORT_MB", setInt(func(c *Config) *int { return &c.MaxExportMB })},

	{"HTTP_TIMEOUT", setDur(func(c *Config) *Duration { return &c.HTTPTimeout })},
	{"CONNECT_TIMEOUT", setDur(func(c *Config) *Duration { return &c.ConnectTimeout })},
	{"VERIFY_AFTER_SEND", setBool(func(c *Config) *bool { return &c.VerifyAfterSend })},

	{"DRY_RUN", setBool(func(c *Config) *bool { return &c.DryRun })},
	{"FIRST_RUN_CONFIRM", setBool(func(c *Config) *bool { return &c.FirstRunConfirm })},
	{"CONFIRMED", setBool(func(c *Config) *bool { return &c.Confirmed })},

	{"WEB_ADDR", setStr(func(c *Config) *string { return &c.WebAddr })},

	{"LOG_FILE", setStr(func(c *Config) *string { return &c.LogFile })},
	{"LOG_LEVEL", setStr(func(c *Config) *string { return &c.LogLevel })},
	{"LOG_MAX_SIZE_MB", setInt(func(c *Config) *int { return &c.LogMaxSizeMB })},
	{"LOG_MAX_BACKUPS", setInt(func(c *Config) *int { return &c.LogMaxBackups })},
	{"LOG_MAX_AGE_DAYS", setInt(func(c *Config) *int { return &c.LogMaxAgeDays })},
}

func (c *Config) applyEnv(lookup func(string) (string, bool)) error {
	for _, b := range envBindings {
		v, ok := lookup(b.key)
		if !ok || strings.TrimSpace(v) == "" {
			continue
		}
		if err := b.set(c, v); err != nil {
			return fmt.Errorf("%s: %w", b.key, err)
		}
	}
	return nil
}

// собирает все проблемы конфигурации разом: человек должен увидеть полный список, а не первую строку.
func (c *Config) Validate() error {
	var p Problems

	if strings.TrimSpace(c.Token) == "" {
		p = append(p, "WB_TOKEN не задан (токен берётся из окружения или config.json)")
	}
	if c.WarehouseID <= 0 {
		p = append(p, "WB_WAREHOUSE_ID должен быть положительным")
	}
	for name, raw := range map[string]string{
		"WB_CONTENT_URL":     c.ContentURL,
		"WB_MARKETPLACE_URL": c.MarketplaceURL,
		"WB_COMMON_URL":      c.CommonURL,
	} {
		if err := checkURL(raw); err != nil {
			p = append(p, fmt.Sprintf("%s: %v", name, err))
		}
	}
	if strings.TrimSpace(c.StocksPath) == "" {
		p = append(p, "STOCKS_PATH не задан")
	}
	if strings.TrimSpace(c.StatePath) == "" {
		p = append(p, "STATE_PATH не задан")
	}

	if c.Interval.D() < time.Second {
		p = append(p, "SYNC_INTERVAL не может быть меньше 1s")
	}
	if c.WatchInterval.D() < time.Second {
		p = append(p, "WATCH_INTERVAL не может быть меньше 1s")
	}
	if c.StaleAfter.D() < c.Interval.D() {
		p = append(p, "STALE_AFTER не может быть меньше SYNC_INTERVAL")
	}
	if c.RPS <= 0 || c.RPS > 10 {
		p = append(p, "RPS должен быть в диапазоне (0, 10]")
	}
	if c.ContentRPS <= 0 || c.ContentRPS > 20 {
		p = append(p, "CONTENT_RPS должен быть в диапазоне (0, 20]")
	}
	if c.QuotaReserve < 0 || c.QuotaReserve > 0.9 {
		p = append(p, "QUOTA_RESERVE должен быть в диапазоне [0, 0.9]")
	}
	if c.PriorityAging.D() <= 0 {
		p = append(p, "PRIORITY_AGING должен быть положительным")
	}
	if c.RetryInterval.D() < time.Second {
		p = append(p, "RETRY_INTERVAL не может быть меньше 1s")
	}
	if c.CatalogTTL.D() < time.Minute {
		p = append(p, "CATALOG_TTL не может быть меньше 1m")
	}
	if c.FullResyncInterval.D() < c.Interval.D() {
		p = append(p, "FULL_RESYNC_INTERVAL не может быть меньше SYNC_INTERVAL")
	}
	if c.BatchSize < 1 || c.BatchSize > 1000 {
		p = append(p, "BATCH_SIZE должен быть в диапазоне [1, 1000] (ограничение WB)")
	}
	if c.SmallDelta < 0 || c.SmallDelta > c.BatchSize {
		p = append(p, "SMALL_DELTA должен быть в диапазоне [0, BATCH_SIZE]")
	}
	if c.IsolationBudget < 0 || c.IsolationBudget > 60 {
		p = append(p, "ISOLATION_BUDGET должен быть в диапазоне [0, 60]")
	}
	p = appendEnum(p, "SEND_MODE", c.SendMode, SendAuto, SendPerItem, SendBatch)
	p = appendEnum(p, "ZERO_SCOPE", c.ZeroScope, ZeroCatalog, ZeroLastKnown, ZeroWarehouse)
	p = appendEnum(p, "DUPLICATE_POLICY", c.DuplicatePolicy, DupMin, DupLast, DupMax, DupSum)
	p = appendEnum(p, "INVALID_AMOUNT_POLICY", c.InvalidAmountPolicy, AmountZero, AmountSkip)
	p = appendEnum(p, "INVALID_BARCODE_POLICY", c.InvalidBarcodePolicy, BarcodeSkip, BarcodeSkipPass)

	if c.ZeroConfirmations < -1 {
		p = append(p, "ZERO_CONFIRMATIONS не может быть меньше -1 (-1 отключает обнуление, 0 — обнулять сразу)")
	}
	if c.MaxBadRatio <= 0 || c.MaxBadRatio > 1 {
		p = append(p, "MAX_BAD_RATIO должен быть в диапазоне (0, 1]")
	}
	if c.MaxAmount <= 0 {
		p = append(p, "MAX_AMOUNT должен быть положительным")
	}
	if c.MaxExportMB < 1 || c.MaxExportMB > 4096 {
		p = append(p, "MAX_EXPORT_MB должен быть в диапазоне [1, 4096]")
	}
	if c.HTTPTimeout.D() <= 0 {
		p = append(p, "HTTP_TIMEOUT должен быть положительным")
	}
	if c.ConnectTimeout.D() <= 0 {
		p = append(p, "CONNECT_TIMEOUT должен быть положительным")
	}
	if strings.TrimSpace(c.WebAddr) == "" {
		p = append(p, "WEB_ADDR не задан")
	}
	if strings.TrimSpace(c.LogFile) == "" {
		p = append(p, "LOG_FILE не задан")
	}

	if len(p) > 0 {
		return p
	}
	return nil
}

func appendEnum(p Problems, name, value string, allowed ...string) Problems {
	for _, a := range allowed {
		if value == a {
			return p
		}
	}
	return append(p, fmt.Sprintf("%s=%q не поддерживается, допустимо: %s", name, value, strings.Join(allowed, ", ")))
}

func checkURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("ожидается http/https, получено %q", raw)
	}
	if u.Host == "" {
		return fmt.Errorf("нет хоста в %q", raw)
	}
	return nil
}

// отвечает, можно ли писать в WB: либо явный DRY_RUN, либо первый запуск без подтверждения.
func (c *Config) EffectiveDryRun(confirmedInState bool) bool {
	if c.DryRun {
		return true
	}
	if !c.FirstRunConfirm {
		return false
	}
	return !(c.Confirmed || confirmedInState)
}

// возвращает токен, пригодный для печати: видно только последние 4 символа.
func (c *Config) MaskedToken() string {
	t := strings.TrimSpace(c.Token)
	if t == "" {
		return "(не задан)"
	}
	if len(t) <= 8 {
		return "***"
	}
	return "***" + t[len(t)-4:]
}

// копия конфига без секрета, безопасная для логов, /api/status и флага -check.
func (c *Config) Redacted() Config {
	cp := *c
	cp.Token = c.MaskedToken()
	return cp
}
