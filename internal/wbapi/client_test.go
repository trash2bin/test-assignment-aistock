package wbapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func testClient(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	return New(Config{
		Token:          "test-token",
		ContentURL:     srv.URL,
		MarketplaceURL: srv.URL,
		CommonURL:      srv.URL,
		HTTPTimeout:    5 * time.Second,
		ConnectTimeout: 2 * time.Second,
		MarketplaceRPS: 1000,
		ContentRPS:     1000,
	}, log)
}

func makeCards(from, count int) []Card {
	cards := make([]Card, 0, count)
	for i := 0; i < count; i++ {
		n := from + i
		cards = append(cards, Card{
			NmID:       int64(n),
			VendorCode: fmt.Sprintf("vendor-%d", n),
			Sizes: []CardSize{{
				ChrtID:   int64(100000 + n),
				TechSize: "0",
				SKUs:     []string{fmt.Sprintf("20%011d", n)},
			}},
		})
	}
	return cards
}

func TestCardsPagination(t *testing.T) {
	var (
		requests int
		bodies   []map[string]any
	)

	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		requests++
		if got := r.Header.Get("Authorization"); got != "test-token" {
			t.Errorf("Authorization = %q", got)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("тело запроса: %v", err)
		}
		bodies = append(bodies, body)

		w.Header().Set("Content-Type", "application/json")
		switch requests {
		case 1:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"cards":  makeCards(0, 100),
				"cursor": map[string]any{"updatedAt": "2026-01-01T00:00:00Z", "nmID": 99, "total": 100},
			})
		case 2:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"cards":  makeCards(100, 100),
				"cursor": map[string]any{"updatedAt": "2026-01-02T00:00:00Z", "nmID": 199, "total": 100},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"cards":  makeCards(200, 5),
				"cursor": map[string]any{"updatedAt": "2026-01-03T00:00:00Z", "nmID": 204, "total": 5},
			})
		}
	})

	var cards []Card
	err := client.Cards(context.Background(), func(page []Card) error {
		cards = append(cards, page...)
		return nil
	})
	if err != nil {
		t.Fatalf("Cards: %v", err)
	}

	if requests != 3 {
		t.Errorf("запросов = %d, ожидалось 3", requests)
	}
	if len(cards) != 205 {
		t.Errorf("карточек = %d, ожидалось 205", len(cards))
	}

	cursor := func(i int) map[string]any {
		return bodies[i]["settings"].(map[string]any)["cursor"].(map[string]any)
	}
	if limit := cursor(0)["limit"].(float64); limit != 100 {
		t.Errorf("limit первой страницы = %v", limit)
	}
	if _, ok := cursor(0)["updatedAt"]; ok {
		t.Error("в первом запросе курсора быть не должно")
	}
	if got := cursor(1)["updatedAt"]; got != "2026-01-01T00:00:00Z" {
		t.Errorf("updatedAt второй страницы = %v", got)
	}
	if got := cursor(1)["nmID"].(float64); got != 99 {
		t.Errorf("nmID второй страницы = %v", got)
	}
	if got := cursor(2)["nmID"].(float64); got != 199 {
		t.Errorf("nmID третьей страницы = %v", got)
	}
}

func TestAPIErrorClassification(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		header    map[string]string
		body      string
		wantAuth  bool
		wantRetry bool
		wantAfter time.Duration
		wantCode  string
	}{
		{
			name: "токен просрочен", status: http.StatusUnauthorized,
			body:     `{"code":"Unauthorized","message":"token expired"}`,
			wantAuth: true, wantCode: "Unauthorized",
		},
		{
			name: "бан на минуту", status: http.StatusTooManyRequests,
			header:    map[string]string{"X-Ratelimit-Retry": "60"},
			body:      `{"code":"429","message":"too many requests"}`,
			wantRetry: true, wantAfter: 60 * time.Second,
		},
		{
			name: "сервер упал", status: http.StatusInternalServerError,
			body: `{"code":"500","message":"internal"}`, wantRetry: true,
		},
		{
			name: "частичный успех", status: http.StatusConflict,
			body: `[{"code":"NotFound","message":"Not found","data":[{"chrtId":1}]}]`, wantCode: "NotFound",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				for k, v := range tc.header {
					w.Header().Set(k, v)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})

			var out map[string]any
			err := client.doJSON(context.Background(), client.market, http.MethodPost, client.cfg.MarketplaceURL, map[string]any{"x": 1}, &out)
			if err == nil {
				t.Fatal("ожидалась ошибка")
			}
			apiErr, ok := AsAPIError(err)
			if !ok {
				t.Fatalf("ожидалась APIError, получено %T: %v", err, err)
			}
			if apiErr.IsAuth() != tc.wantAuth {
				t.Errorf("IsAuth = %t", apiErr.IsAuth())
			}
			if apiErr.IsRetryable() != tc.wantRetry {
				t.Errorf("IsRetryable = %t", apiErr.IsRetryable())
			}
			if apiErr.RetryAfter != tc.wantAfter {
				t.Errorf("RetryAfter = %v, ожидалось %v", apiErr.RetryAfter, tc.wantAfter)
			}
			if tc.wantCode != "" && apiErr.Code != tc.wantCode {
				t.Errorf("Code = %q, ожидалось %q", apiErr.Code, tc.wantCode)
			}
		})
	}
}

func TestLimiterSpacing(t *testing.T) {
	lim := NewLimiter(100) // слот каждые 10 мс
	start := time.Now()
	for i := 0; i < 5; i++ {
		if err := lim.Wait(context.Background()); err != nil {
			t.Fatalf("Wait: %v", err)
		}
	}
	if elapsed := time.Since(start); elapsed < 35*time.Millisecond {
		t.Errorf("5 запросов за %v: лимитер пропускает всплески", elapsed)
	}
}

func TestLimiterBlock(t *testing.T) {
	lim := NewLimiter(1000)
	lim.Block(80 * time.Millisecond)

	start := time.Now()
	if err := lim.Wait(context.Background()); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 60*time.Millisecond {
		t.Errorf("пауза не соблюдена: %v", elapsed)
	}
}

func TestLimiterRespectsContext(t *testing.T) {
	lim := NewLimiter(1)
	if err := lim.Wait(context.Background()); err != nil {
		t.Fatalf("первый слот должен выдаваться сразу: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := lim.Wait(ctx); err == nil {
		t.Fatal("ожидалась отмена по контексту на втором слоте")
	}
}

func testClientWithLog(t *testing.T, handler http.HandlerFunc) (*Client, *bytes.Buffer) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	buf := &bytes.Buffer{}
	log := slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	client := New(Config{
		Token:          "test-token",
		ContentURL:     srv.URL,
		MarketplaceURL: srv.URL,
		CommonURL:      srv.URL,
		HTTPTimeout:    5 * time.Second,
		ConnectTimeout: 2 * time.Second,
		MarketplaceRPS: 1000,
		ContentRPS:     1000,
	}, log)
	return client, buf
}

func TestRequestLogRecordHasNoToken(t *testing.T) {
	client, buf := testClientWithLog(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"stocks":[{"chrtId":111,"amount":2}]}`))
	})

	if _, err := client.Stocks(context.Background(), 918681, []int64{111}); err != nil {
		t.Fatalf("stocks: %v", err)
	}

	out := buf.String()
	for _, want := range []string{`"msg":"wb request"`, `"method":"POST"`, `"status":200`, `"duration_ms"`, `"request"`, `"response"`} {
		if !strings.Contains(out, want) {
			t.Errorf("log record lacks %s: %s", want, out)
		}
	}
	if strings.Contains(out, "test-token") {
		t.Fatalf("token leaked into log: %s", out)
	}
}

// ТЗ п.7: каждый запрос и ответ целиком. Тело записи на 200 позиций больше прежнего
// порога 4 КБ, и раньше уходило только на debug — то есть в лог по умолчанию не попадало.
func TestBatchWriteBodyIsLoggedAtInfoLevel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	buf := &bytes.Buffer{}
	log := slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	client := New(Config{
		Token:          "test-token",
		MarketplaceURL: srv.URL,
		CommonURL:      srv.URL,
		ContentURL:     srv.URL,
		HTTPTimeout:    5 * time.Second,
		ConnectTimeout: 2 * time.Second,
		MarketplaceRPS: 1000,
		ContentRPS:     1000,
	}, log)

	items := make([]StockItem, 0, 200)
	for i := 0; i < 200; i++ {
		items = append(items, StockItem{ChrtID: int64(100000 + i), Amount: i})
	}
	if _, err := client.SetStocks(context.Background(), 918681, items); err != nil {
		t.Fatalf("put stocks: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, `"msg":"wb request"`) {
		t.Fatalf("нет записи о запросе: %s", out)
	}
	if !strings.Contains(out, `"request":"{\"stocks\":[{\"chrtId\":100000`) || !strings.Contains(out, "100199") {
		t.Fatalf("тело запроса на 200 позиций не попало в лог на уровне info: %s", out)
	}
}

func TestLargeBodyIsTruncatedAndMovedToDebug(t *testing.T) {
	client, buf := testClientWithLog(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"stocks":[{"chrtId":111,"amount":2}],"pad":"` + strings.Repeat("x", maxBodyLog+100) + `"}`))
	})

	if _, err := client.Stocks(context.Background(), 918681, []int64{111}); err != nil {
		t.Fatalf("stocks: %v", err)
	}

	out := buf.String()
	if !strings.Contains(out, "обрезано, всего") {
		t.Fatalf("large body is not truncated: %s", out)
	}
	if strings.Count(out, `"msg":"wb request"`) != 1 {
		t.Fatalf("expected one summary record: %s", out)
	}
}

func TestLimiterCountsFromResponseEnd(t *testing.T) {
	limiter := NewLimiter(10)
	if err := limiter.Wait(context.Background()); err != nil {
		t.Fatalf("wait: %v", err)
	}

	time.Sleep(100 * time.Millisecond)
	limiter.Observe()

	start := time.Now()
	if err := limiter.Wait(context.Background()); err != nil {
		t.Fatalf("wait: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 80*time.Millisecond {
		t.Fatalf("second slot came after %s, want a full interval after the response", elapsed)
	}
}

func TestRetryAfterAcceptsHTTPDate(t *testing.T) {
	at := time.Now().Add(30 * time.Second).UTC().Format(http.TimeFormat)
	header := http.Header{}
	header.Set("Retry-After", at)

	got := retryAfter(header)
	if got <= 0 || got > time.Minute {
		t.Fatalf("дата в Retry-After должна давать паузу, получено %v", got)
	}
}
