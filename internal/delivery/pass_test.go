package delivery

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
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

type fakeSender struct {
	mu      sync.Mutex
	batches [][]wbapi.StockItem
	err     error
	reject  map[int64]string
}

func (f *fakeSender) Send(ctx context.Context, warehouse int64, items []wbapi.StockItem) (wbapi.Outcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches = append(f.batches, append([]wbapi.StockItem(nil), items...))
	if f.err != nil {
		return wbapi.Outcome{}, f.err
	}
	out := wbapi.Outcome{Rejected: f.reject}
	for _, item := range items {
		if _, rejected := f.reject[item.ChrtID]; !rejected {
			out.Applied = append(out.Applied, item.ChrtID)
		}
	}
	return out, nil
}

func (f *fakeSender) sent() []wbapi.StockItem {
	f.mu.Lock()
	defer f.mu.Unlock()
	var all []wbapi.StockItem
	for _, batch := range f.batches {
		all = append(all, batch...)
	}
	return all
}

func (f *fakeSender) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.batches)
}

func (f *fakeSender) setErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

type fakeCards struct {
	mu    sync.Mutex
	cards []wbapi.Card
	err   error
	calls int
}

func (f *fakeCards) Cards(ctx context.Context, page func([]wbapi.Card) error) error {
	f.mu.Lock()
	f.calls++
	err, cards := f.err, f.cards
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return page(cards)
}

func (f *fakeCards) setCards(cards []wbapi.Card) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cards = cards
}

func (f *fakeCards) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func catalogCards(count int) []wbapi.Card {
	cards := make([]wbapi.Card, 0, count)
	for i := 0; i < count; i++ {
		cards = append(cards, wbapi.Card{
			NmID: int64(1000 + i),
			Sizes: []wbapi.CardSize{{
				ChrtID: int64(100 + i),
				SKUs:   []string{barcodeOf(i)},
			}},
		})
	}
	return cards
}

func barcodeOf(i int) string {
	return fmt.Sprintf("20000000%05d", i)
}

func testRunner(t *testing.T, csv string, opts Options) (*Runner, *fakeSender, *state.Store, *fakeCards) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "stocks.csv")
	if err := os.WriteFile(path, []byte(csv), 0o644); err != nil {
		t.Fatalf("write csv: %v", err)
	}
	store, err := state.Open(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatalf("open state: %v", err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	source := &fakeCards{cards: catalogCards(40)}
	refresher := mapping.NewRefresher(mapping.RefresherConfig{
		Source: source,
		TTL:    time.Hour,
		Log:    log,
		Save:   func(items []state.CatalogItem, at time.Time) error { return store.SetCatalog(items, at) },
	}, nil, time.Time{})

	sender := &fakeSender{}
	opts.StocksPath = path
	if opts.DuplicatePolicy == "" {
		opts.DuplicatePolicy = ingest.DupMin
	}
	if opts.BatchSize == 0 {
		opts.BatchSize = 1000
	}
	if opts.SmallDelta == 0 {
		opts.SmallDelta = 20
	}
	if opts.RetryInterval == 0 {
		opts.RetryInterval = time.Minute
	}
	if opts.RPS == 0 {
		opts.RPS = 1000
	}
	if opts.Ingest.MaxAmount == 0 {
		opts.Ingest = ingest.Options{
			DuplicatePolicy:      ingest.DupMin,
			InvalidAmountPolicy:  ingest.AmountZero,
			InvalidBarcodePolicy: ingest.BarcodeSkip,
			MaxAmount:            100000,
			MaxBadRatio:          0.05,
			ReadAttempts:         1,
		}
	}
	return NewRunner(opts, log, store, refresher, sender, nil), sender, store, source
}

func csvOf(rows ...string) string {
	out := "баркод;остаток\n"
	for _, row := range rows {
		out += row + "\n"
	}
	return out
}

func TestPassSendsChangedPositions(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(1)+";5", barcodeOf(2)+";7"), Options{})

	pass := runner.Pass(context.Background(), "test")
	if pass.Changed != 2 || pass.Sent != 2 {
		t.Fatalf("pass = %+v", pass)
	}
	got := sender.sent()
	if len(got) != 2 || got[0].ChrtID != 101 || got[1].Amount != 7 {
		t.Fatalf("unexpected batch: %+v", got)
	}
}

func TestPassSendsNothingOnSecondRun(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(1)+";5"), Options{})

	runner.Pass(context.Background(), "first")
	second := runner.Pass(context.Background(), "second")

	if second.Changed != 0 || second.Sent != 0 {
		t.Fatalf("unchanged file must produce no work: %+v", second)
	}
	if sender.calls() != 1 {
		t.Fatalf("sender calls = %d, want 1", sender.calls())
	}
}

func TestPassSendsOnlyDiff(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(1)+";5", barcodeOf(2)+";7"), Options{SendMode: "batch"})
	runner.Pass(context.Background(), "first")

	if err := os.WriteFile(runner.opts.StocksPath, []byte(csvOf(barcodeOf(1)+";5", barcodeOf(2)+";9")), 0o644); err != nil {
		t.Fatalf("rewrite csv: %v", err)
	}
	pass := runner.Pass(context.Background(), "second")
	if pass.Changed != 1 || pass.Sent != 1 {
		t.Fatalf("only the changed position must be sent: %+v", pass)
	}
	got := sender.sent()
	if len(got) != 3 || got[2].ChrtID != 102 || got[2].Amount != 9 {
		t.Fatalf("unexpected batches: %+v", got)
	}
}

func TestPassDryRunDoesNotMarkSent(t *testing.T) {
	runner, sender, store, _ := testRunner(t, csvOf(barcodeOf(1)+";5"), Options{DryRun: true})

	runner.Pass(context.Background(), "dry")
	if item, ok := store.Item(101); ok && !item.SentAt.IsZero() {
		t.Fatalf("dry run must not confirm anything: %+v", item)
	}
	if sender.calls() != 1 {
		t.Fatalf("dry run still counts the batch: calls = %d", sender.calls())
	}

	again := runner.Pass(context.Background(), "dry again")
	if again.Changed != 1 {
		t.Fatalf("dry run must keep the change in the plan: %+v", again)
	}
}

func TestPassSkipsUnmappedBarcodes(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf("2099999999999;5", barcodeOf(1)+";7"), Options{})

	pass := runner.Pass(context.Background(), "test")
	if pass.Unmapped != 1 {
		t.Fatalf("unmapped = %d, want 1", pass.Unmapped)
	}
	if got := sender.sent(); len(got) != 1 || got[0].ChrtID != 101 {
		t.Fatalf("unmapped barcode must not reach WB: %+v", got)
	}
}

func TestPassBatchesLargeDelta(t *testing.T) {
	rows := make([]string, 0, 25)
	for i := 0; i < 25; i++ {
		rows = append(rows, barcodeOf(i)+";3")
	}
	runner, sender, _, _ := testRunner(t, csvOf(rows...), Options{SendMode: "batch", BatchSize: 10})

	pass := runner.Pass(context.Background(), "test")
	if pass.Sent != 25 {
		t.Fatalf("sent = %d, want 25", pass.Sent)
	}
	if sender.calls() != 3 {
		t.Fatalf("calls = %d, want 3 batches", sender.calls())
	}
}

func TestPassPerItemModeSendsOneByOne(t *testing.T) {
	rows := make([]string, 0, 5)
	for i := 0; i < 5; i++ {
		rows = append(rows, barcodeOf(i)+";3")
	}
	runner, sender, _, _ := testRunner(t, csvOf(rows...), Options{SendMode: "per_item"})

	runner.Pass(context.Background(), "test")
	if sender.calls() != 5 {
		t.Fatalf("calls = %d, want 5", sender.calls())
	}
}

func TestPassAbortsWithoutCatalog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "stocks.csv")
	if err := os.WriteFile(path, []byte(csvOf(barcodeOf(1)+";5")), 0o644); err != nil {
		t.Fatalf("write csv: %v", err)
	}
	store, err := state.Open(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatalf("open state: %v", err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	refresher := mapping.NewRefresher(mapping.RefresherConfig{
		Source: &fakeCards{err: errors.New("content api is down")},
		TTL:    time.Hour,
		Log:    log,
	}, nil, time.Time{})
	sender := &fakeSender{}
	runner := NewRunner(Options{
		StocksPath:    path,
		RPS:           1000,
		BatchSize:     1000,
		SmallDelta:    20,
		RetryInterval: time.Minute,
		Ingest: ingest.Options{
			DuplicatePolicy:      ingest.DupMin,
			InvalidAmountPolicy:  ingest.AmountZero,
			InvalidBarcodePolicy: ingest.BarcodeSkip,
			MaxAmount:            100000,
			MaxBadRatio:          0.05,
			ReadAttempts:         1,
		},
	}, log, store, refresher, sender, nil)

	pass := runner.Pass(context.Background(), "test")
	if pass.Sent != 0 || sender.calls() != 0 {
		t.Fatalf("pass without catalog must not send: %+v", pass)
	}
	if items := store.Items(); len(items) != 0 {
		t.Fatalf("pass without catalog must not touch items: %+v", items)
	}
}

func TestPassRequeuesOnSenderError(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(1)+";5", barcodeOf(2)+";7"), Options{})
	sender.setErr(errors.New("502 bad gateway"))

	pass := runner.Pass(context.Background(), "failing")
	if pass.Failed != 2 || pass.Sent != 0 {
		t.Fatalf("failed pass = %+v", pass)
	}
	if runner.queue.Len() != 2 {
		t.Fatalf("queue length = %d, want 2 requeued items", runner.queue.Len())
	}
	for _, item := range runner.queue.items {
		if item.Class != ClassRetry || item.NotBefore.IsZero() {
			t.Fatalf("item must be delayed retry: %+v", item)
		}
	}
}

func TestPassMarksRejectedAsTerminal(t *testing.T) {
	runner, sender, store, _ := testRunner(t, csvOf(barcodeOf(1)+";5", barcodeOf(2)+";7"), Options{})
	sender.reject = map[int64]string{102: "not found"}

	pass := runner.Pass(context.Background(), "test")
	if pass.Sent != 1 || pass.Failed != 1 {
		t.Fatalf("pass = %+v", pass)
	}
	item, ok := store.Item(102)
	if !ok || !item.Terminal || item.LastError != "not found" {
		t.Fatalf("rejected item must be terminal: %+v", item)
	}
	good, _ := store.Item(101)
	if good.Terminal || good.Sent != 5 {
		t.Fatalf("applied item must be confirmed: %+v", good)
	}
}

func TestPassRefreshesCatalogOnNewBarcode(t *testing.T) {
	runner, sender, _, source := testRunner(t, csvOf(barcodeOf(1)+";5", "2099999999999;1"), Options{})

	runner.Pass(context.Background(), "first")
	if got := source.count(); got != 2 {
		t.Fatalf("catalog requests = %d, want 2: start plus one refresh for the unknown barcode", got)
	}

	runner.Pass(context.Background(), "second")
	if got := source.count(); got != 2 {
		t.Fatalf("catalog requests = %d, want 2: a permanently unknown barcode must not refresh again", got)
	}
	if got := sender.sent(); len(got) != 1 || got[0].ChrtID != 101 {
		t.Fatalf("unmapped barcode must stay out of sending: %+v", got)
	}
}

func TestPassRefreshesWhenNewBarcodeAppears(t *testing.T) {
	runner, _, _, source := testRunner(t, csvOf(barcodeOf(1)+";5", "2099999999999;1"), Options{})
	runner.Pass(context.Background(), "first")

	if err := os.WriteFile(runner.opts.StocksPath, []byte(csvOf(barcodeOf(1)+";5", "2099999999999;1", "2099999999998;2")), 0o644); err != nil {
		t.Fatalf("rewrite csv: %v", err)
	}
	runner.Pass(context.Background(), "second")
	if got := source.count(); got != 3 {
		t.Fatalf("catalog requests = %d, want 3: a new unknown barcode must trigger a refresh", got)
	}
}

func TestPassSendsThousandInOneQuotaToken(t *testing.T) {
	rows := make([]string, 0, 1000)
	for i := 0; i < 1000; i++ {
		rows = append(rows, barcodeOf(i)+";4")
	}
	runner, sender, _, source := testRunner(t, csvOf(rows...), Options{SendMode: "batch"})
	runner.opts.RPS = 1000
	source.setCards(catalogCards(1000))

	pass := runner.Pass(context.Background(), "test")
	if pass.Sent != 1000 || sender.calls() != 1 || pass.Requests != 1 {
		t.Fatalf("1000 positions must fit one batch and one request: pass = %+v, calls = %d", pass, sender.calls())
	}
}

func TestPassDemotesAfterFiveFailures(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(1)+";5"), Options{RetryInterval: time.Millisecond})
	sender.setErr(errors.New("502 bad gateway"))

	for i := 0; i < maxAttemptsBeforeDemotion; i++ {
		runner.Pass(context.Background(), "failing")
	}
	if runner.queue.Len() != 1 {
		t.Fatalf("queue length = %d, want 1", runner.queue.Len())
	}
	if got := runner.queue.items[0].Class; got != ClassResync {
		t.Fatalf("class after %d failures = %v, want %v", maxAttemptsBeforeDemotion, got, ClassResync)
	}
}

func TestPassStopsOnAuthError(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(1)+";5", barcodeOf(2)+";7"), Options{})
	sender.setErr(&wbapi.APIError{Status: 401, Method: "PUT", URL: "test"})

	runner.Pass(context.Background(), "auth")
	if !runner.authFailed.Load() {
		t.Fatal("401 must stop sending")
	}
	if calls := sender.calls(); calls != 1 {
		t.Fatalf("sender calls = %d, want 1: no retry after auth failure", calls)
	}
}

type fakeVerifier struct {
	mu     sync.Mutex
	stocks map[int64]int
	err    error
	calls  int
}

func (f *fakeVerifier) Stocks(ctx context.Context, warehouse int64, chrtIDs []int64) (map[int64]int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	out := make(map[int64]int, len(chrtIDs))
	for _, chrtID := range chrtIDs {
		if amount, ok := f.stocks[chrtID]; ok {
			out[chrtID] = amount
		}
	}
	return out, nil
}

func TestPassVerifiesSentAmounts(t *testing.T) {
	runner, _, _, _ := testRunner(t, csvOf(barcodeOf(1)+";5", barcodeOf(2)+";7"), Options{VerifyAfterSend: true, SendMode: "batch"})
	verifier := &fakeVerifier{stocks: map[int64]int{101: 5, 102: 1}}
	runner.verifier = verifier

	pass := runner.Pass(context.Background(), "test")
	if verifier.calls != 1 {
		t.Fatalf("verification reads = %d, want 1", verifier.calls)
	}
	if pass.Verified != 1 || pass.Failed != 1 {
		t.Fatalf("pass = %+v, want one verified and one failed", pass)
	}
	if runner.queue.Len() != 1 {
		t.Fatalf("mismatched position must go back to the queue, len = %d", runner.queue.Len())
	}
	if class := runner.queue.items[0].Class; class != ClassVerify {
		t.Fatalf("class = %v, want %v", class, ClassVerify)
	}
}

func TestPassVerificationFailureKeepsPositions(t *testing.T) {
	runner, _, store, _ := testRunner(t, csvOf(barcodeOf(1)+";5"), Options{VerifyAfterSend: true, RetryInterval: time.Millisecond})
	runner.verifier = &fakeVerifier{err: errors.New("read failed")}

	pass := runner.Pass(context.Background(), "test")
	if pass.Sent != 1 || pass.Verified != 0 {
		t.Fatalf("pass = %+v", pass)
	}
	item, _ := store.Item(101)
	if item.Sent != 5 {
		t.Fatalf("unconfirmed amount must not be treated as verified: %+v", item)
	}
}

func TestPassSkipsVerificationInDryRun(t *testing.T) {
	runner, _, _, _ := testRunner(t, csvOf(barcodeOf(1)+";5"), Options{VerifyAfterSend: true, DryRun: true})
	verifier := &fakeVerifier{stocks: map[int64]int{101: 5}}
	runner.verifier = verifier

	runner.Pass(context.Background(), "dry")
	if verifier.calls != 0 {
		t.Fatalf("dry run must not read stocks back, calls = %d", verifier.calls)
	}
}

func TestPassRetriesVerificationRead(t *testing.T) {
	runner, _, _, _ := testRunner(t, csvOf(barcodeOf(1)+";5"), Options{VerifyAfterSend: true, RetryInterval: time.Millisecond})
	verifier := &flakyVerifier{stocks: map[int64]int{101: 5}}
	runner.verifier = verifier

	pass := runner.Pass(context.Background(), "test")
	if verifier.calls != 2 {
		t.Fatalf("verification reads = %d, want 2: first one is retried", verifier.calls)
	}
	if pass.Verified != 1 || pass.Failed != 0 {
		t.Fatalf("pass = %+v", pass)
	}
}

type flakyVerifier struct {
	stocks map[int64]int
	calls  int
}

func (f *flakyVerifier) Stocks(ctx context.Context, warehouse int64, chrtIDs []int64) (map[int64]int, error) {
	f.calls++
	if f.calls == 1 {
		return nil, &wbapi.APIError{Status: 429, RetryAfter: time.Millisecond}
	}
	return f.stocks, nil
}
