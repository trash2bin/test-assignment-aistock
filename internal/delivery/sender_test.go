package delivery

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"stocksync/internal/wbapi"
)

const badChrtID = 999

type fakeWB struct {
	mu       sync.Mutex
	requests int
	applied  []int64
	status   int
}

func (f *fakeWB) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		t.Helper()
		f.mu.Lock()
		f.requests++
		status := f.status
		f.mu.Unlock()

		if status != 0 {
			w.WriteHeader(status)
			return
		}

		var body struct {
			Stocks []wbapi.StockItem `json:"stocks"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for _, item := range body.Stocks {
			if item.ChrtID == badChrtID {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"code":"IncorrectRequestBody","message":"bad item"}`))
				return
			}
		}
		f.mu.Lock()
		for _, item := range body.Stocks {
			f.applied = append(f.applied, item.ChrtID)
		}
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}
}

func testSender(t *testing.T, fake *fakeWB, budget int) *WBSender {
	t.Helper()
	srv := httptest.NewServer(fake.handler(t))
	t.Cleanup(srv.Close)

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	client := wbapi.New(wbapi.Config{
		Token:          "test-token",
		MarketplaceURL: srv.URL,
		CommonURL:      srv.URL,
		ContentURL:     srv.URL,
		HTTPTimeout:    5 * time.Second,
		ConnectTimeout: time.Second,
		MarketplaceRPS: 1000,
		ContentRPS:     1000,
	}, log)
	return NewWBSender(client, log, budget)
}

func stockItems(count int) []wbapi.StockItem {
	items := make([]wbapi.StockItem, 0, count)
	for i := 0; i < count; i++ {
		items = append(items, wbapi.StockItem{ChrtID: int64(i), Amount: 3})
	}
	return items
}

func TestSenderAppliesWholeBatch(t *testing.T) {
	fake := &fakeWB{}
	sender := testSender(t, fake, 20)

	out, err := sender.Send(context.Background(), 918681, stockItems(100))
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if len(out.Applied) != 100 || len(out.Failed) != 0 || out.Requests != 1 {
		t.Fatalf("unexpected outcome: applied %d, failed %d, requests %d", len(out.Applied), len(out.Failed), out.Requests)
	}
}

func TestSenderIsolatesBadItem(t *testing.T) {
	fake := &fakeWB{}
	sender := testSender(t, fake, 20)

	items := stockItems(1000)
	items[badChrtID] = wbapi.StockItem{ChrtID: badChrtID, Amount: 3}

	out, err := sender.Send(context.Background(), 918681, items)
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if len(out.Failed) != 1 || out.Failed[0] != badChrtID {
		t.Fatalf("bad item must be isolated: %+v", out.Failed)
	}
	if len(out.Applied) != 999 {
		t.Fatalf("applied = %d, want 999", len(out.Applied))
	}
	// 2 запроса на уровень деления: иначе здоровая половина не будет применена
	if out.Requests > 21 {
		t.Fatalf("isolation took %d requests, want at most 21 (2*log2(1000)+1)", out.Requests)
	}
}

func TestSenderDoesNotSplitOnServerError(t *testing.T) {
	fake := &fakeWB{status: http.StatusBadGateway}
	sender := testSender(t, fake, 20)

	out, err := sender.Send(context.Background(), 918681, stockItems(100))
	if err != nil {
		t.Fatalf("5xx must not be fatal: %v", err)
	}
	if len(out.Failed) != 100 || len(out.Applied) != 0 {
		t.Fatalf("5xx must requeue the whole batch: %+v", out)
	}
	if fake.requests != 1 {
		t.Fatalf("requests = %d, want 1: 5xx must not trigger bisection", fake.requests)
	}
}

func TestSenderDoesNotSplitOnConflict(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`[{"chrtId":5,"amount":3}]`))
	}))
	t.Cleanup(srv.Close)

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	client := wbapi.New(wbapi.Config{
		Token: "t", MarketplaceURL: srv.URL, CommonURL: srv.URL,
		HTTPTimeout: 5 * time.Second, ConnectTimeout: time.Second, MarketplaceRPS: 1000, ContentRPS: 1000,
	}, log)
	sender := NewWBSender(client, log, 20)

	out, err := sender.Send(context.Background(), 918681, stockItems(10))
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if _, ok := out.Rejected[5]; !ok || len(out.Applied) != 9 {
		t.Fatalf("409 must be attributed without splitting: %+v", out)
	}
	if out.Requests != 1 {
		t.Fatalf("requests = %d, want 1", out.Requests)
	}
}

func TestSenderStopsWhenBudgetExhausted(t *testing.T) {
	fake := &fakeWB{}
	sender := testSender(t, fake, 2)

	items := stockItems(1000)
	items[badChrtID] = wbapi.StockItem{ChrtID: badChrtID, Amount: 3}

	out, err := sender.Send(context.Background(), 918681, items)
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if len(out.Failed) == 0 {
		t.Fatal("the rest of the batch must go to retry when the budget is over")
	}
	if out.Requests > 1+2*2 {
		t.Fatalf("requests = %d, want at most 5 with budget 2", out.Requests)
	}
}

func TestSenderStopsOnAuthError(t *testing.T) {
	fake := &fakeWB{status: http.StatusUnauthorized}
	sender := testSender(t, fake, 20)

	_, err := sender.Send(context.Background(), 918681, stockItems(10))
	apiErr, ok := wbapi.AsAPIError(err)
	if !ok || !apiErr.IsAuth() {
		t.Fatalf("401 must stop sending, got %v", err)
	}
}

func TestSenderMergesRejectedFromHalves(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Stocks []wbapi.StockItem `json:"stocks"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		for _, item := range body.Stocks {
			if item.Amount < 0 {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`[{"chrtId":` + strconv.FormatInt(item.ChrtID, 10) + `}]`))
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	client := wbapi.New(wbapi.Config{
		Token: "t", MarketplaceURL: srv.URL, CommonURL: srv.URL,
		HTTPTimeout: 5 * time.Second, ConnectTimeout: time.Second, MarketplaceRPS: 1000, ContentRPS: 1000,
	}, log)
	sender := NewWBSender(client, log, 20)

	items := stockItems(4)
	items[2].Amount = -1
	out, err := sender.Send(context.Background(), 918681, items)
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if len(out.Rejected) != 1 || len(out.Applied) != 3 {
		t.Fatalf("unexpected outcome: rejected %v, applied %v", out.Rejected, out.Applied)
	}
}
