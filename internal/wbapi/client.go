// Пакет wbapi — HTTP-клиент к API Wildberries: общий транспорт, лимитеры и полное логирование вызовов.
package wbapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	maxBodyLog      = 8 << 10
	maxResponseSize = 16 << 20
)

// адреса и таймауты, собранные из настроек сервиса.
type Config struct {
	Token          string
	ContentURL     string
	MarketplaceURL string
	CommonURL      string
	HTTPTimeout    time.Duration
	ConnectTimeout time.Duration
	MarketplaceRPS float64
	ContentRPS     float64
	UserAgent      string
}

// держит один транспорт на все хосты: соединения переиспользуются, лимитеры у каждого хоста свои.
// Token возвращает токен для разбора срока: сам токен наружу не уходит.
func (c *Client) Token() string { return c.cfg.Token }

type Client struct {
	cfg  Config
	http *http.Client
	log  *slog.Logger

	content *Limiter
	market  *Limiter
	common  *Limiter

	mu          sync.Mutex
	consec429   int
	bannedUntil time.Time
	// рабочий вариант маршрута добавления задания в поставку: 0 — ещё не найден
	supplyAttach int
}

func New(cfg Config, log *slog.Logger) *Client {
	if cfg.UserAgent == "" {
		cfg.UserAgent = "stocksync/0.1"
	}
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   cfg.ConnectTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout: cfg.ConnectTimeout,
		MaxIdleConnsPerHost: 2,
		IdleConnTimeout:     90 * time.Second,
	}
	c := &Client{
		cfg:     cfg,
		http:    &http.Client{Transport: transport, Timeout: cfg.HTTPTimeout},
		log:     log,
		content: NewLimiter(cfg.ContentRPS),
		// common и marketplace делят один лимит токена: два отдельных лимитера давали два
		// запроса в одну секунду и 429 на первом же проходе.
		market: NewLimiter(cfg.MarketplaceRPS),
	}
	c.common = c.market
	return c
}

// описывает отказ WB. RetryAfter приходит от сервера при 429 и важнее любых наших настроек.
type APIError struct {
	Method     string
	URL        string
	Status     int
	Code       string
	Message    string
	RetryAfter time.Duration
	Body       string
	Raw        []byte
}

func (e *APIError) Error() string {
	parts := []string{fmt.Sprintf("%s %s: %d", e.Method, e.URL, e.Status)}
	if e.Code != "" {
		parts = append(parts, e.Code)
	}
	if e.Message != "" {
		parts = append(parts, e.Message)
	}
	return strings.Join(parts, " ")
}

// сообщает, имеет ли смысл повторять запрос без вмешательства человека.
func (e *APIError) IsRetryable() bool {
	switch {
	case e.Status == http.StatusTooManyRequests:
		return true
	case e.Status >= 500:
		return true
	default:
		return false
	}
}

// сообщает, что тело не принято целиком: помогает только дробление батча.
func (e *APIError) NeedsSplit() bool {
	return e.Status == http.StatusBadRequest || e.Status == http.StatusUnprocessableEntity
}

// сообщает, что дело в токене: повторять бессмысленно, нужен человек.
func (e *APIError) IsAuth() bool {
	return e.Status == http.StatusUnauthorized || e.Status == http.StatusForbidden
}

func (c *Client) doJSON(ctx context.Context, lim *Limiter, method, rawURL string, reqBody, out any) error {
	if err := lim.Wait(ctx); err != nil {
		return err
	}

	var payload []byte
	if reqBody != nil {
		var err error
		payload, err = json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("marshal request: %w", err)
		}
	}

	req, err := http.NewRequestWithContext(ctx, method, rawURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", c.cfg.Token)
	req.Header.Set("User-Agent", c.cfg.UserAgent)
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	start := time.Now()
	resp, err := c.http.Do(req)
	elapsed := time.Since(start)
	if err != nil {
		c.log.Warn("wb request failed",
			"method", method, "url", rawURL, "duration_ms", elapsed.Milliseconds(), "error", err)
		return fmt.Errorf("%s %s: %w", method, rawURL, err)
	}
	defer resp.Body.Close()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseSize))
	lim.Observe()
	if readErr != nil {
		c.log.Warn("wb response read failed",
			"method", method, "url", rawURL, "status", resp.StatusCode, "error", readErr)
		return fmt.Errorf("%s %s: read response: %w", method, rawURL, readErr)
	}

	attrs := []any{
		"method", method,
		"url", rawURL,
		"status", resp.StatusCode,
		"duration_ms", elapsed.Milliseconds(),
		"request_bytes", len(payload),
		"response_bytes", len(body),
	}
	// ТЗ требует логировать запрос и ответ целиком. На info тела обрезаем до 8 КБ,
	// чтобы страницы каталога не вытесняли события остатков, а полный текст пишем на debug.
	attrs = append(attrs, "request", truncate(payload), "response", truncate(body))
	c.log.Info("wb request", attrs...)
	if len(payload) > maxBodyLog || len(body) > maxBodyLog {
		c.log.Debug("wb request body",
			"method", method, "url", rawURL,
			"request", string(payload), "response", string(body))
	}

	if resp.StatusCode == http.StatusTooManyRequests {
		apiErr := newAPIError(method, rawURL, resp, body)
		c.noteRateLimit(lim, apiErr.RetryAfter)
		return apiErr
	}
	c.noteSuccess()
	if resp.StatusCode >= http.StatusBadRequest {
		return newAPIError(method, rawURL, resp, body)
	}
	if out == nil || len(body) == 0 {
		return nil
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("%s %s: decode response: %w", method, rawURL, err)
	}
	return nil
}

func newAPIError(method, rawURL string, resp *http.Response, body []byte) *APIError {
	err := &APIError{
		Method:     method,
		URL:        rawURL,
		Status:     resp.StatusCode,
		Body:       truncate(body),
		Raw:        body,
		RetryAfter: retryAfter(resp.Header),
	}
	code, message := parseErrorBody(body)
	err.Code = code
	err.Message = message
	return err
}

func retryAfter(h http.Header) time.Duration {
	for _, key := range []string{"X-Ratelimit-Retry", "Retry-After"} {
		raw := strings.TrimSpace(h.Get(key))
		if raw == "" {
			continue
		}
		if seconds, err := strconv.Atoi(raw); err == nil && seconds > 0 {
			return time.Duration(seconds) * time.Second
		}
		// RFC допускает и дату: WB так не делает, но прокси перед ним может
		if at, err := http.ParseTime(raw); err == nil {
			if wait := time.Until(at); wait > 0 {
				return wait
			}
		}
	}
	return 0
}

// разбирает и объект, и массив: WB отвечает по-разному в разных методах.
func parseErrorBody(body []byte) (code, message string) {
	type payload struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	var single payload
	if err := json.Unmarshal(body, &single); err == nil && (single.Code != "" || single.Message != "") {
		return single.Code, single.Message
	}
	var many []payload
	if err := json.Unmarshal(body, &many); err == nil && len(many) > 0 {
		return many[0].Code, many[0].Message
	}
	return "", ""
}

func truncate(data []byte) string {
	if len(data) <= maxBodyLog {
		return string(data)
	}
	return string(data[:maxBodyLog]) + fmt.Sprintf("... (обрезано, всего %d байт)", len(data))
}

// достаёт типизированную ошибку из цепочки, чтобы вызывающий мог решить, повторять или нет.
func AsAPIError(err error) (*APIError, bool) {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr, true
	}
	return nil, false
}
