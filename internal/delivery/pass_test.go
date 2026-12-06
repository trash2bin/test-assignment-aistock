package delivery

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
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
	panicOn bool
}

func (f *fakeSender) Send(ctx context.Context, warehouse int64, items []wbapi.StockItem) (wbapi.Outcome, error) {
	if f.panicOn {
		panic("отправитель сломался")
	}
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
	return testRunnerCards(t, csv, opts, catalogCards(40))
}

func testRunnerCards(t *testing.T, csv string, opts Options, cards []wbapi.Card) (*Runner, *fakeSender, *state.Store, *fakeCards) {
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
	source := &fakeCards{cards: cards}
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
	if sender.calls() != 0 {
		t.Fatalf("dry run must not reach the real sender: calls = %d", sender.calls())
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
	if got := source.count(); got != 1 {
		t.Fatalf("catalog requests = %d, want 1: каталог скачан в этом же проходе, повтор не нужен", got)
	}

	runner.Pass(context.Background(), "second")
	if got := source.count(); got != 1 {
		t.Fatalf("catalog requests = %d, want 1: известный неизвестный баркод не повод перечитывать каталог", got)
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
	if got := source.count(); got != 2 {
		t.Fatalf("catalog requests = %d, want 2: каталог перечитывается в следующем проходе", got)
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

func TestConfirmSwitchesSenderWithoutRestart(t *testing.T) {
	runner, sender, store, _ := testRunner(t, csvOf(barcodeOf(0)+";7"), Options{DryRun: true})

	runner.Pass(context.Background(), "test")
	if sender.calls() != 0 {
		t.Fatal("в dry-run настоящий отправитель вызываться не должен")
	}
	if item, ok := store.Item(100); ok && item.Sent != 0 {
		t.Fatalf("dry-run не должен помечать позицию отправленной: %+v", item)
	}

	runner.SetDryRun(false)
	runner.Pass(context.Background(), "test")
	if sender.calls() == 0 {
		t.Fatal("после подтверждения проход обязан писать настоящим отправителем")
	}
}

func TestFullResyncOnFreshState(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(0)+";7"), Options{FullResync: time.Hour})

	pass := runner.Pass(context.Background(), "test")
	if !pass.Resync {
		t.Fatal("первый проход по пустому состоянию — это полная сверка")
	}
	if len(sender.sent()) == 0 {
		t.Fatal("полная сверка обязана отправить позиции")
	}

	second := runner.Pass(context.Background(), "test")
	if second.Resync {
		t.Fatal("повторный проход до истечения интервала не должен быть сверкой")
	}
}

func TestStatsDoNotRaceWithPass(t *testing.T) {
	runner, _, _, _ := testRunner(t, csvOf(barcodeOf(0)+";7", barcodeOf(1)+";3"), Options{})

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			runner.Stats()
		}
	}()
	runner.Pass(context.Background(), "test")
	<-done
}

func TestAuthFailureRetriesAfterInterval(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(0)+";7"), Options{AuthRetry: 20 * time.Millisecond})
	sender.setErr(&wbapi.APIError{Status: http.StatusUnauthorized})

	ctx, cancel := context.WithCancel(context.Background())
	signals := make(chan Signal, 4)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		runner.Run(ctx, signals)
	}()
	defer func() {
		cancel()
		<-stopped
	}()
	signals <- SignalStart

	deadline := time.Now().Add(time.Second)
	for !runner.Stats().AuthFailed && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !runner.Stats().AuthFailed {
		t.Fatal("401 должен останавливать отправку")
	}

	sender.setErr(nil)
	deadline = time.Now().Add(2 * time.Second)
	for runner.Stats().AuthFailed && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if runner.Stats().AuthFailed {
		t.Fatal("после auth_retry_interval сервис обязан повторить проверку сам")
	}
}

func TestUnreadableFileKeepsStocks(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root читает файл с любыми правами")
	}
	runner, sender, store, _ := testRunner(t, csvOf(barcodeOf(0)+";7"), Options{ZeroConfirmations: 1})
	runner.Pass(context.Background(), "test")
	if err := os.Chmod(runner.opts.StocksPath, 0); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(runner.opts.StocksPath, 0o644) })

	pass := runner.Pass(context.Background(), "test")
	if pass.Zeroed != 0 {
		t.Fatalf("ошибка доступа к файлу не повод обнулять склад: обнулено %d", pass.Zeroed)
	}
	if len(sender.sent()) == 0 {
		t.Fatal("первый проход должен был отправить позиции")
	}
	if item, ok := store.Item(100); ok && item.Sent == 0 {
		t.Fatal("остаток в состоянии не должен меняться из-за ошибки доступа")
	}
}

func TestSkipPassBadRowDoesNotZero(t *testing.T) {
	runner, _, _, _ := testRunner(t, "баркод;остаток\nABC;1\n"+barcodeOf(0)+";7\n", Options{
		ZeroConfirmations: 1,
		Ingest: ingest.Options{
			DuplicatePolicy:      ingest.DupMin,
			InvalidAmountPolicy:  ingest.AmountZero,
			InvalidBarcodePolicy: ingest.BarcodeSkipPass,
			MaxAmount:            100000,
			MaxBadRatio:          0.05,
			ReadAttempts:         1,
		},
	})

	pass := runner.Pass(context.Background(), "test")
	if pass.Zeroed != 0 {
		t.Fatalf("битая строка при политике skip_pass отменяет проход, но не обнуляет склад: %d", pass.Zeroed)
	}
}

func TestPassCountsRetries(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(0)+";7"), Options{})
	sender.setErr(errors.New("network is down"))

	pass := runner.Pass(context.Background(), "test")
	if pass.Failed == 0 || pass.Retries == 0 {
		t.Fatalf("неудачный батч должен попадать в счётчик повторов: failed %d, retries %d",
			pass.Failed, pass.Retries)
	}
}

func TestVerifyKeepsItemFields(t *testing.T) {
	runner, sender, store, _ := testRunner(t, csvOf(barcodeOf(0)+";7"), Options{VerifyAfterSend: true})
	runner.verifier = &fakeVerifier{stocks: map[int64]int{100: 0}}
	store.PutItem(state.Item{
		ChrtID: 100, Barcode: barcodeOf(0), VendorCode: "ART-1", NmID: 42,
	})

	runner.Pass(context.Background(), "test")
	if len(sender.sent()) == 0 {
		t.Fatal("позиция должна была уйти")
	}
	item, ok := store.Item(100)
	if !ok {
		t.Fatal("позиция потерялась")
	}
	if item.VendorCode != "ART-1" || item.NmID != 42 {
		t.Fatalf("сверка затёрла поля позиции: %+v", item)
	}
}

func TestPopKeepsOnePriority(t *testing.T) {
	queue := NewQueue(0)
	queue.Push(Item{ChrtID: 1, Class: ClassChange, Amount: 5})
	queue.Push(Item{ChrtID: 2, Class: ClassChange, Amount: 5})
	queue.Push(Item{ChrtID: 3, Class: ClassRetry, Amount: 5})

	items := queue.Pop(time.Now(), 1000)
	if len(items) != 2 {
		t.Fatalf("батч не должен смешивать приоритеты: взято %d", len(items))
	}
}

func TestIsolationBudgetSpansBatches(t *testing.T) {
	fake := &fakeWB{}
	sender := testSender(t, fake, 2)

	for i := 0; i < 3; i++ {
		items := stockItems(1000)
		items[badChrtID] = wbapi.StockItem{ChrtID: badChrtID, Amount: 3}
		if _, err := sender.Send(context.Background(), 918681, items); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	if fake.requests > 1+3*2*2 {
		t.Fatalf("бюджет изоляции должен считаться на проход, запросов %d", fake.requests)
	}
}

func TestNewSignalInterruptsLongPass(t *testing.T) {
	rows := make([]string, 0, 60)
	for i := 0; i < 60; i++ {
		rows = append(rows, barcodeOf(i)+";4")
	}
	runner, sender, _, _ := testRunner(t, csvOf(rows...), Options{SendMode: "per_item", SmallDelta: 0})

	ctx, cancel := context.WithCancel(context.Background())
	signals := make(chan Signal, 4)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		runner.Run(ctx, signals)
	}()
	defer func() {
		cancel()
		<-stopped
	}()

	signals <- SignalStart
	time.Sleep(50 * time.Millisecond)
	signals <- SignalFileChanged
	time.Sleep(50 * time.Millisecond)

	if got := sender.calls(); got >= 60 {
		t.Fatalf("новый снапшот должен прерывать проход, отправлено батчей %d", got)
	}
}

func TestMissingBarcodeIsZeroed(t *testing.T) {
	runner, sender, store, _ := testRunner(t, csvOf(barcodeOf(0)+";7", barcodeOf(1)+";5"), Options{})
	runner.Pass(context.Background(), "first")

	if err := os.WriteFile(runner.opts.StocksPath, []byte(csvOf(barcodeOf(0)+";7")), 0o644); err != nil {
		t.Fatalf("rewrite csv: %v", err)
	}
	pass := runner.Pass(context.Background(), "second")

	zeroed := false
	for _, item := range sender.sent() {
		if item.ChrtID == 101 && item.Amount == 0 {
			zeroed = true
		}
	}
	if !zeroed {
		t.Fatalf("позиция, пропавшая из выгрузки, должна уйти в ноль: %+v", sender.sent())
	}
	if pass.Zeroed != 1 || len(pass.Warnings) == 0 {
		t.Fatalf("обнуление пропавшей позиции должно быть видно в отчёте: %+v", pass)
	}
	if item, ok := store.Item(101); ok && item.Sent != 0 {
		t.Fatalf("в состоянии остаток должен стать нулевым: %+v", item)
	}
}

// у размера два баркода: в выгрузке второй, в состоянии канонический первый.
// товар никуда не пропал, обнулять его нельзя.
func TestOtherBarcodeOfSameSizeIsNotMissing(t *testing.T) {
	cards := []wbapi.Card{{
		NmID:  1,
		Sizes: []wbapi.CardSize{{ChrtID: 101, SKUs: []string{"2000000000001", "2999999999999"}}},
	}}
	runner, sender, store, _ := testRunnerCards(t, csvOf("2999999999999;7"), Options{}, cards)
	runner.Pass(context.Background(), "first")

	pass := runner.Pass(context.Background(), "second")
	for _, item := range sender.sent() {
		if item.Amount == 0 {
			t.Fatalf("товар есть в выгрузке, обнулять нельзя: %+v", sender.sent())
		}
	}
	if pass.Zeroed != 0 {
		t.Fatalf("обнулено %d позиций, хотя размер остался в выгрузке: %+v", pass.Zeroed, pass.Warnings)
	}
	if item, ok := store.Item(101); !ok || item.Sent != 7 {
		t.Fatalf("в состоянии должен остаться остаток 7: %+v", item)
	}
}

// состав пропавших подтверждается дважды. когда пропажа прошла, отметку нужно снять,
// иначе следующая обрезка того же размера обнулится без второго подтверждения.
func TestMissingConfirmationIsClearedWhenNothingIsMissing(t *testing.T) {
	rows := make([]string, 0, 40)
	for i := 0; i < 40; i++ {
		rows = append(rows, barcodeOf(i)+";5")
	}
	runner, _, store, _ := testRunner(t, csvOf(rows...), Options{})
	runner.Pass(context.Background(), "first")

	if err := os.WriteFile(runner.opts.StocksPath, []byte(csvOf(rows[:5]...)), 0o644); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	runner.Pass(context.Background(), "truncated")
	if store.Snapshot().MissingHash == "" {
		t.Fatal("подготовка: состав пропавших должен запомниться")
	}

	if err := os.WriteFile(runner.opts.StocksPath, []byte(csvOf(rows...)), 0o644); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	runner.Pass(context.Background(), "restored")
	if store.Snapshot().MissingHash != "" {
		t.Fatal("пропажа прошла, а отметка осталась: следующая обрезка обнулится без подтверждения")
	}
}

func TestMassDisappearanceNeedsConfirmation(t *testing.T) {
	rows := make([]string, 0, 40)
	for i := 0; i < 40; i++ {
		rows = append(rows, barcodeOf(i)+";5")
	}
	runner, sender, _, _ := testRunner(t, csvOf(rows...), Options{})
	runner.Pass(context.Background(), "first")

	few := make([]string, 0, 5)
	for i := 0; i < 5; i++ {
		few = append(few, barcodeOf(i)+";5")
	}
	if err := os.WriteFile(runner.opts.StocksPath, []byte(csvOf(few...)), 0o644); err != nil {
		t.Fatalf("rewrite csv: %v", err)
	}

	first := runner.Pass(context.Background(), "second")
	if first.Zeroed != 0 {
		t.Fatalf("массовая пропажа обнуляется только после подтверждения: %+v", first)
	}
	if len(first.Warnings) == 0 {
		t.Fatal("подозрительная пропажа должна попадать в предупреждения")
	}
	if sent := sender.sent(); len(sent) != 40 {
		t.Fatalf("второй проход не должен ничего отправлять: %d позиций", len(sent))
	}

	second := runner.Pass(context.Background(), "third")
	if second.Zeroed != 35 {
		t.Fatalf("тот же состав пропажи подтверждает обнуление: обнулено %d", second.Zeroed)
	}
}

func TestStaleFileDoesNotZeroMissing(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(0)+";7", barcodeOf(1)+";5"), Options{StaleAfter: time.Nanosecond})
	runner.Pass(context.Background(), "first")

	if err := os.WriteFile(runner.opts.StocksPath, []byte(csvOf(barcodeOf(0)+";7")), 0o644); err != nil {
		t.Fatalf("rewrite csv: %v", err)
	}
	pass := runner.Pass(context.Background(), "second")
	if pass.Zeroed != 0 {
		t.Fatalf("устаревшая выгрузка не повод обнулять пропавшие позиции: %+v", pass)
	}
	if sent := sender.sent(); len(sent) != 2 {
		t.Fatalf("второй проход не должен отправлять: %d", len(sent))
	}
}

func TestNeverZeroPolicyKeepsMissing(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(0)+";7", barcodeOf(1)+";5"),
		Options{ZeroConfirmations: -1})
	runner.Pass(context.Background(), "first")

	if err := os.WriteFile(runner.opts.StocksPath, []byte(csvOf(barcodeOf(0)+";7")), 0o644); err != nil {
		t.Fatalf("rewrite csv: %v", err)
	}
	pass := runner.Pass(context.Background(), "second")
	if pass.Zeroed != 0 {
		t.Fatalf("при ZERO_CONFIRMATIONS=-1 обнуление не выполняется: %+v", pass)
	}
	if len(pass.Warnings) == 0 {
		t.Fatal("человек должен видеть, что позиции пропали")
	}
	if sent := sender.sent(); len(sent) != 2 {
		t.Fatalf("второй проход не должен отправлять: %d", len(sent))
	}
}

// паника внутри прохода не должна ронять сервис: состояние на диске валидно,
// следующий проход обязан пройти.
func TestPanicInPassDoesNotKillService(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(0)+";5"), Options{})
	sender.panicOn = true

	runner.safePass(context.Background(), "panic")

	sender.panicOn = false
	if pass := runner.Pass(context.Background(), "next"); pass.Sent != 1 {
		t.Fatalf("после паники проход не восстановился: %+v", pass)
	}
}

// после прыжка часов назад отметка полной сверки оказывается в будущем.
func TestFullResyncAfterClockJumpBack(t *testing.T) {
	runner, _, store, _ := testRunner(t, csvOf(barcodeOf(0)+";5"), Options{FullResync: time.Hour})
	if err := store.Update(func(st *state.State) {
		st.LastFullResync = time.Now().Add(3 * time.Hour)
	}); err != nil {
		t.Fatalf("update: %v", err)
	}

	if !runner.fullResyncDue() {
		t.Fatal("полная сверка заморожена, пока часы не догонят отметку из будущего")
	}
}

// сервис стоял сутками: пока он спал, в WB могли продать товар или поправить остаток руками,
// поэтому своей памяти о том, что мы отправляли, верить нельзя — нужна полная сверка.
func TestFullResyncAfterLongDowntime(t *testing.T) {
	runner, _, store, _ := testRunner(t, csvOf(barcodeOf(0)+";5"), Options{FullResync: 15 * time.Minute})
	if err := store.Update(func(st *state.State) {
		st.LastFullResync = time.Now().Add(-time.Minute)
		st.LastPass = &state.Pass{StartedAt: time.Now().Add(-72 * time.Hour)}
	}); err != nil {
		t.Fatalf("update: %v", err)
	}

	if !runner.fullResyncDue() {
		t.Fatal("после простоя остатки не сверяются заново: изменения в WB потеряются")
	}
}

// а если сервис работает без пауз, лишних полных сверок быть не должно.
func TestNoResyncWhileServiceKeepsRunning(t *testing.T) {
	runner, _, store, _ := testRunner(t, csvOf(barcodeOf(0)+";5"), Options{FullResync: 15 * time.Minute})
	if err := store.Update(func(st *state.State) {
		st.LastFullResync = time.Now().Add(-time.Minute)
		st.LastPass = &state.Pass{StartedAt: time.Now().Add(-30 * time.Second)}
	}); err != nil {
		t.Fatalf("update: %v", err)
	}

	if runner.fullResyncDue() {
		t.Fatal("полная сверка запускается на каждом проходе")
	}
}

// файл меняется во время прохода: проход перезапускается, но планировщик
// обязан продолжать брать следующие сигналы, иначе синхронизация умирает до рестарта.
func TestRunKeepsPassingAfterInterrupt(t *testing.T) {
	runner, _, store, _ := testRunner(t, csvOf(barcodeOf(0)+";5"), Options{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	signals := make(chan Signal, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		runner.Run(ctx, signals)
	}()

	signals <- Signal("first")
	time.Sleep(20 * time.Millisecond)
	signals <- Signal("file_changed")
	time.Sleep(300 * time.Millisecond)
	signals <- Signal("ticker")
	time.Sleep(300 * time.Millisecond)

	last := store.Snapshot().LastPass
	if last == nil || last.Reason != "ticker" {
		t.Fatalf("после прерывания прохода планировщик перестал брать сигналы: последний проход %+v", last)
	}
	cancel()
	<-finished
}

// позиция ждала повтора со старым остатком, а файл тем временем вернулся к прежнему
// значению: отправлять устаревший остаток нельзя, он может оказаться выше реального.
func TestStaleQueuedAmountIsNotSent(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(0)+";5"), Options{})
	runner.Pass(context.Background(), "first")

	runner.queue.Push(Item{ChrtID: 101, Barcode: barcodeOf(0), Amount: 7, Class: ClassChange})
	before := len(sender.sent())

	runner.Pass(context.Background(), "second")

	for _, item := range sender.sent()[before:] {
		if item.ChrtID == 101 && item.Amount != 5 {
			t.Fatalf("ушёл устаревший остаток %d, в выгрузке 5", item.Amount)
		}
	}
}

// WB не подтверждает остаток чтением: проход обязан закончиться, а не крутить
// одну и ту же позицию внутри себя, держа блокировку проходов.
func TestPassFinishesWhenVerificationNeverConfirms(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(0)+";5"), Options{VerifyAfterSend: true})
	runner.verifier = &fakeVerifier{stocks: map[int64]int{}}
	// повтор готов сразу: без ограничения проход уходит в бесконечный цикл
	runner.opts.RetryInterval = 0

	done := make(chan struct{})
	go func() {
		defer close(done)
		runner.Pass(context.Background(), "test")
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("проход не завершился: отправок %d", sender.calls())
	}
}

// постоянная ошибка WB по позиции должна быть видна на странице: попытки и причина.
// Повторять продолжаем (ТЗ п.6), но молча — нельзя.
func TestPermanentFailureIsVisible(t *testing.T) {
	runner, sender, store, _ := testRunner(t, csvOf(barcodeOf(0)+";5"), Options{})
	sender.setErr(&wbapi.APIError{Status: http.StatusBadRequest, Message: "chrtId not found"})

	runner.Pass(context.Background(), "first")
	runner.Pass(context.Background(), "second")

	item, ok := store.Item(100)
	if !ok {
		t.Fatal("позиция не сохранена")
	}
	if item.Attempts == 0 {
		t.Fatal("попытки не считаются: на странице не видно, что позиция не проходит")
	}
	if item.LastError == "" {
		t.Fatal("причина отказа не сохранена")
	}
}

// нулевой остаток WB может не возвращать в ответе чтения: это не расхождение,
// иначе обнулённые позиции переотправляются каждый проход.
func TestVerifyAcceptsAbsentZeroPosition(t *testing.T) {
	runner, _, _, _ := testRunner(t, csvOf(barcodeOf(0)+";5"), Options{VerifyAfterSend: true})
	runner.verifier = &fakeVerifier{stocks: map[int64]int{100: 5}}
	runner.Pass(context.Background(), "first")

	if err := os.WriteFile(runner.opts.StocksPath, []byte(csvOf(barcodeOf(0)+";0")), 0o644); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	runner.verifier = &fakeVerifier{stocks: map[int64]int{}}
	pass := runner.Pass(context.Background(), "zero")

	if pass.Failed != 0 {
		t.Fatalf("нулевой остаток не подтвердился, хотя WB мог его не вернуть: %+v", pass)
	}
	if pass.Verified != 1 {
		t.Fatalf("обнуление не подтверждено: %+v", pass)
	}
}

// полная сверка упала: её нельзя отмечать выполненной, иначе весь склад
// не переотправится ещё FULL_RESYNC_INTERVAL.
func TestFailedFullResyncIsRetried(t *testing.T) {
	runner, sender, store, _ := testRunner(t, csvOf(barcodeOf(0)+";5"), Options{FullResync: time.Hour})
	sender.setErr(&wbapi.APIError{Status: http.StatusInternalServerError, Message: "boom"})
	runner.Pass(context.Background(), "first")

	if !store.Snapshot().LastFullResync.IsZero() {
		t.Fatal("упавшая сверка отмечена выполненной")
	}

	sender.setErr(nil)
	pass := runner.Pass(context.Background(), "second")
	if !pass.Resync {
		t.Fatalf("после упавшей сверки проход должен остаться полной сверкой: %+v", pass)
	}
}

// состояние выгрузки сохраняется в проходе: страница выбирает фразу по нему.
func TestPassRecordsExportState(t *testing.T) {
	cases := []struct {
		name string
		csv  string
		want string
	}{
		{"обычный файл", "2000000000001;5\n", state.ExportOK},
		{"пустой файл", "", state.ExportEmpty},
		{"только заголовок", "баркод;остаток\n", state.ExportEmpty},
		{"мусор", "мусор;ерунда\nещё;строка\n", state.ExportUnreliable},
	}

	for _, tc := range cases {
		runner, _, store, _ := testRunner(t, tc.csv, Options{})
		runner.Pass(context.Background(), "interval")

		pass := store.Snapshot().LastPass
		if pass == nil {
			t.Fatalf("%s: проход не сохранён", tc.name)
		}
		if pass.ExportState != tc.want {
			t.Errorf("%s: состояние = %q, ожидалось %q", tc.name, pass.ExportState, tc.want)
		}
	}
}

func TestPassRecordsMissingExport(t *testing.T) {
	runner, _, store, _ := testRunner(t, "2000000000001;5\n", Options{})
	if err := os.Remove(runner.opts.StocksPath); err != nil {
		t.Fatalf("remove: %v", err)
	}
	runner.Pass(context.Background(), "interval")

	if got := store.Snapshot().LastPass.ExportState; got != state.ExportMissing {
		t.Fatalf("состояние = %q, ожидалось %q", got, state.ExportMissing)
	}
}

func TestPassRecordsUnreadableExport(t *testing.T) {
	runner, _, store, _ := testRunner(t, "2000000000001;5\n", Options{})
	path := runner.opts.StocksPath
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	runner.Pass(context.Background(), "interval")

	if got := store.Snapshot().LastPass.ExportState; got != state.ExportUnreadable {
		t.Fatalf("состояние = %q, ожидалось %q", got, state.ExportUnreadable)
	}
}
