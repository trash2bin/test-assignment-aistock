package delivery

import (
	"context"
	"encoding/json"
	"io"

	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"stocksync/internal/ingest"
	"stocksync/internal/mapping"
	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

// сквозной прогон на фейковом WB: каталог, отправка с отказом по одной позиции,
// чтение обратно и запись результата прохода.
func TestIntegrationFileToReport(t *testing.T) {
	const (
		goodOne  = int64(101)
		goodTwo  = int64(102)
		rejected = int64(103)
	)

	var mu sync.Mutex
	stocks := map[int64]int{}
	puts := 0
	reads := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/content/v2/get/cards/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"cards": []map[string]any{
					{"nmID": 1, "vendorCode": "A", "sizes": []map[string]any{{"chrtID": 101, "skus": []string{barcodeOf(1)}}}},
					{"nmID": 2, "vendorCode": "B", "sizes": []map[string]any{{"chrtID": 102, "skus": []string{barcodeOf(2)}}}},
					{"nmID": 3, "vendorCode": "C", "sizes": []map[string]any{{"chrtID": 103, "skus": []string{barcodeOf(3)}}}},
				},
				"cursor": map[string]any{},
			})

		case r.Method == http.MethodPut:
			var body struct {
				Stocks []wbapi.StockItem `json:"stocks"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			puts++
			var accepted []wbapi.StockItem
			for _, item := range body.Stocks {
				if item.ChrtID == rejected {
					continue
				}
				stocks[item.ChrtID] = item.Amount
				accepted = append(accepted, item)
			}
			mu.Unlock()
			if len(accepted) != len(body.Stocks) {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`[{"chrtId":103,"amount":5}]`))
				return
			}
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodPost:
			var body struct {
				ChrtIDs []int64 `json:"chrtIds"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			reads++
			out := make([]wbapi.StockItem, 0, len(body.ChrtIDs))
			for _, chrtID := range body.ChrtIDs {
				out = append(out, wbapi.StockItem{ChrtID: chrtID, Amount: stocks[chrtID]})
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"stocks": out})

		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	dir := t.TempDir()
	csvPath := filepath.Join(dir, "stocks.csv")
	csv := csvOf(
		barcodeOf(1)+";4",
		barcodeOf(2)+";6",
		barcodeOf(3)+";5",
		"2099999999999;1",
	)
	if err := os.WriteFile(csvPath, []byte(csv), 0o644); err != nil {
		t.Fatalf("write csv: %v", err)
	}
	store, err := state.Open(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatalf("open state: %v", err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	client := wbapi.New(wbapi.Config{
		Token:          "test-token",
		ContentURL:     srv.URL,
		MarketplaceURL: srv.URL,
		CommonURL:      srv.URL,
		HTTPTimeout:    5 * time.Second,
		ConnectTimeout: time.Second,
		MarketplaceRPS: 1000,
		ContentRPS:     1000,
	}, log)

	refresher := mapping.NewRefresher(mapping.RefresherConfig{
		Source: client,
		TTL:    time.Hour,
		Log:    log,
		Save:   store.SetCatalog,
	}, nil, time.Time{})

	runner := NewRunner(Options{
		StocksPath:      csvPath,
		WarehouseID:     918681,
		BatchSize:       1000,
		SmallDelta:      20,
		SendMode:        "batch",
		RetryInterval:   time.Minute,
		PriorityAging:   time.Minute,
		RPS:             1000,
		VerifyAfterSend: true,
		DuplicatePolicy: ingest.DupMin,
		Ingest: ingest.Options{
			DuplicatePolicy:      ingest.DupMin,
			InvalidAmountPolicy:  ingest.AmountZero,
			InvalidBarcodePolicy: ingest.BarcodeSkip,
			MaxAmount:            100000,
			MaxBadRatio:          0.05,
			ReadAttempts:         1,
		},
	}, log, store, refresher, NewWBSender(client, log, 20), client)

	pass := runner.Pass(context.Background(), "integration")

	if pass.Changed != 3 || pass.Unmapped != 1 {
		t.Fatalf("pass = %+v", pass)
	}
	if pass.Sent != 2 || pass.Failed != 1 || pass.Verified != 2 {
		t.Fatalf("counters must match the fake wb: %+v", pass)
	}
	if puts != 1 || reads != 1 {
		t.Fatalf("requests: puts = %d, reads = %d, want 1 and 1", puts, reads)
	}

	confirmed, _ := store.Item(goodOne)
	if confirmed.Sent != 4 || confirmed.Terminal {
		t.Fatalf("applied position must be confirmed: %+v", confirmed)
	}
	bad, _ := store.Item(rejected)
	if !bad.Terminal || bad.LastError == "" {
		t.Fatalf("rejected position must be terminal: %+v", bad)
	}

	stored := store.Snapshot().LastPass
	if stored == nil || stored.Verified != 2 || stored.Sent != 2 {
		t.Fatalf("pass result must be saved: %+v", stored)
	}
}
