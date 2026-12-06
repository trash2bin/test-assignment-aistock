package wbapi

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestWarehouses(t *testing.T) {
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v3/warehouses" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "test-token" {
			t.Errorf("authorization header = %q", got)
		}
		_, _ = w.Write([]byte(`[{"id":918681,"name":"Основной склад","officeId":7}]`))
	})

	list, err := client.Warehouses(context.Background())
	if err != nil {
		t.Fatalf("warehouses: %v", err)
	}
	if len(list) != 1 || list[0].ID != 918681 || list[0].Name != "Основной склад" {
		t.Fatalf("unexpected warehouses: %+v", list)
	}
}

func TestSellerInfo(t *testing.T) {
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/seller-info" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"name":"ИП Тестовый","sid":"b8895ca5-9e25-4bcb-be3a-b284b3f80bc4","tin":"777772876525"}`))
	})

	info, err := client.SellerInfo(context.Background())
	if err != nil {
		t.Fatalf("seller info: %v", err)
	}
	if info.SupplierName != "ИП Тестовый" || info.SupplierID != "b8895ca5-9e25-4bcb-be3a-b284b3f80bc4" {
		t.Fatalf("unexpected info: %+v", info)
	}
}

func TestCommonAndMarketplaceShareRateLimit(t *testing.T) {
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[]`))
	})

	if client.common != client.market {
		t.Fatal("common and marketplace must share one limiter: the token limit is common")
	}
}

func TestStocksReadsByChrtID(t *testing.T) {
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v3/stocks/918681" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		var body struct {
			ChrtIDs []int64 `json:"chrtIds"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if len(body.ChrtIDs) != 2 {
			t.Errorf("chrtIds = %v", body.ChrtIDs)
		}
		_, _ = w.Write([]byte(`{"stocks":[{"chrtId":111,"amount":5},{"chrtId":222,"amount":0}]}`))
	})

	stocks, err := client.Stocks(context.Background(), 918681, []int64{111, 222})
	if err != nil {
		t.Fatalf("stocks: %v", err)
	}
	if stocks[111] != 5 || stocks[222] != 0 || len(stocks) != 2 {
		t.Fatalf("unexpected stocks: %v", stocks)
	}
}

func TestSetStocksAppliesAll(t *testing.T) {
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Errorf("unexpected method %s", r.Method)
		}
		var body struct {
			Stocks []StockItem `json:"stocks"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if len(body.Stocks) != 2 || body.Stocks[0].ChrtID != 111 || body.Stocks[1].Amount != 3 {
			t.Errorf("unexpected stocks: %+v", body.Stocks)
		}
		w.WriteHeader(http.StatusNoContent)
	})

	out, err := client.SetStocks(context.Background(), 918681, []StockItem{{ChrtID: 111, Amount: 1}, {ChrtID: 222, Amount: 3}})
	if err != nil {
		t.Fatalf("set stocks: %v", err)
	}
	if len(out.Applied) != 2 || len(out.Rejected) != 0 {
		t.Fatalf("unexpected outcome: %+v", out)
	}
}

func TestSetStocksSplitsRejectedOnConflict(t *testing.T) {
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`[{"chrtId":222,"amount":3}]`))
	})

	out, err := client.SetStocks(context.Background(), 918681, []StockItem{{ChrtID: 111, Amount: 1}, {ChrtID: 222, Amount: 3}})
	if err != nil {
		t.Fatalf("conflict must not be a batch error: %v", err)
	}
	if _, bad := out.Rejected[222]; !bad {
		t.Fatalf("222 must be rejected: %+v", out)
	}
	if len(out.Applied) != 1 || out.Applied[0] != 111 {
		t.Fatalf("111 must stay applied: %+v", out)
	}
}

func TestSetStocksParsesRejectedIDList(t *testing.T) {
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`[222,333]`))
	})

	out, err := client.SetStocks(context.Background(), 918681, []StockItem{{ChrtID: 111, Amount: 1}, {ChrtID: 222, Amount: 2}})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(out.Rejected) != 2 || out.Rejected[222] == "" || out.Rejected[333] == "" {
		t.Fatalf("unexpected rejected: %+v", out.Rejected)
	}
	if len(out.Applied) != 1 || out.Applied[0] != 111 {
		t.Fatalf("unexpected applied: %+v", out.Applied)
	}
}

func TestSetStocksRejectsOversizedBatch(t *testing.T) {
	called := false
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
	})

	items := make([]StockItem, MaxBatchSize+1)
	if _, err := client.SetStocks(context.Background(), 918681, items); err == nil {
		t.Fatal("oversized batch must fail")
	}
	if called {
		t.Fatal("oversized batch must not reach the network")
	}
}

func TestChunks(t *testing.T) {
	cases := []struct {
		name  string
		total int
		want  []int
	}{
		{"empty", 0, nil},
		{"exact", 2000, []int{1000, 1000}},
		{"remainder", 2882, []int{1000, 1000, 882}},
		{"small", 3, []int{3}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			items := make([]int, tc.total)
			chunks := Chunks(items, MaxBatchSize)
			if len(chunks) != len(tc.want) {
				t.Fatalf("chunks = %d, want %d", len(chunks), len(tc.want))
			}
			for i, size := range tc.want {
				if len(chunks[i]) != size {
					t.Fatalf("chunk %d size = %d, want %d", i, len(chunks[i]), size)
				}
			}
		})
	}
}

func TestRateLimitBansAfterThree(t *testing.T) {
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Ratelimit-Retry", "2")
		w.WriteHeader(http.StatusTooManyRequests)
	})

	for i := 0; i < banAfterConsecutive; i++ {
		_, err := client.Stocks(context.Background(), 918681, []int64{111})
		apiErr, ok := AsAPIError(err)
		if !ok || apiErr.Status != http.StatusTooManyRequests {
			t.Fatalf("attempt %d: unexpected error %v", i, err)
		}
		if !apiErr.IsRetryable() {
			t.Fatalf("429 must be retryable")
		}
	}

	state := client.RateState()
	if state.Consecutive429 != banAfterConsecutive {
		t.Fatalf("consecutive = %d, want %d", state.Consecutive429, banAfterConsecutive)
	}
	if state.BlockedFor < banDuration-time.Second {
		t.Fatalf("blocked for %s, want at least %s", state.BlockedFor, banDuration)
	}
	if time.Until(state.BannedUntil) < banDuration-time.Second {
		t.Fatalf("banned until %s, want at least %s ahead", state.BannedUntil, banDuration)
	}
}

func TestRateLimitResetsAfterSuccess(t *testing.T) {
	responses := []int{http.StatusTooManyRequests, http.StatusOK}
	call := 0
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		status := responses[call]
		call++
		w.WriteHeader(status)
		if status == http.StatusOK {
			_, _ = w.Write([]byte(`{"stocks":[]}`))
		}
	})

	if _, err := client.Stocks(context.Background(), 918681, []int64{111}); err == nil {
		t.Fatal("first call must fail with 429")
	}
	if _, err := client.Stocks(context.Background(), 918681, []int64{111}); err != nil {
		t.Fatalf("second call: %v", err)
	}
	if got := client.RateState().Consecutive429; got != 0 {
		t.Fatalf("consecutive after success = %d, want 0", got)
	}
}

func TestRetryDelay(t *testing.T) {
	base := 30 * time.Second
	cases := []struct {
		name       string
		base       time.Duration
		retryAfter time.Duration
		atLeast    time.Duration
		atMost     time.Duration
	}{
		{"base wins", base, 0, base - base/10, base},
		{"server pause wins", base, 60 * time.Second, 54 * time.Second, 60 * time.Second},
		{"capped", base, time.Hour, 270 * time.Second, 300 * time.Second},
		{"zero", 0, 0, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for i := 0; i < 50; i++ {
				got := RetryDelay(tc.base, tc.retryAfter)
				if got < tc.atLeast || got > tc.atMost {
					t.Fatalf("RetryDelay(%s, %s) = %s, want %s..%s", tc.base, tc.retryAfter, got, tc.atLeast, tc.atMost)
				}
			}
		})
	}
}

func TestErrorClassification(t *testing.T) {
	cases := []struct {
		status     int
		retryable  bool
		auth       bool
		needsSplit bool
	}{
		{http.StatusBadRequest, false, false, true},
		{http.StatusUnprocessableEntity, false, false, true},
		{http.StatusUnauthorized, false, true, false},
		{http.StatusForbidden, false, true, false},
		{http.StatusConflict, false, false, false},
		{http.StatusTooManyRequests, true, false, false},
		{http.StatusInternalServerError, true, false, false},
		{http.StatusBadGateway, true, false, false},
	}
	for _, tc := range cases {
		err := &APIError{Status: tc.status}
		if got := err.IsRetryable(); got != tc.retryable {
			t.Errorf("status %d: IsRetryable = %v", tc.status, got)
		}
		if got := err.IsAuth(); got != tc.auth {
			t.Errorf("status %d: IsAuth = %v", tc.status, got)
		}
		if got := err.NeedsSplit(); got != tc.needsSplit {
			t.Errorf("status %d: NeedsSplit = %v", tc.status, got)
		}
	}
}
