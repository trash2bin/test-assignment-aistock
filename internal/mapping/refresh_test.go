package mapping

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

type fakeSource struct {
	mu    sync.Mutex
	calls int
	err   error
	delay time.Duration
	cards []wbapi.Card
}

func (f *fakeSource) Cards(ctx context.Context, page func([]wbapi.Card) error) error {
	f.mu.Lock()
	f.calls++
	err, delay, cards := f.err, f.delay, f.cards
	f.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err != nil {
		return err
	}
	return page(cards)
}

func (f *fakeSource) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func testCards() []wbapi.Card {
	return []wbapi.Card{
		{NmID: 1, VendorCode: "A", Sizes: []wbapi.CardSize{{ChrtID: 11, SKUs: []string{"2000000000011"}}}},
		{NmID: 2, VendorCode: "B", Sizes: []wbapi.CardSize{{ChrtID: 22, SKUs: []string{"2000000000022"}}}},
	}
}

func newTestRefresher(t *testing.T, source Source, cached []state.CatalogItem, ttl time.Duration) *Refresher {
	t.Helper()
	return NewRefresher(RefresherConfig{
		Source: source,
		TTL:    ttl,
		Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, cached, time.Now().Add(-time.Minute))
}

func TestRefresherKeepsFreshCache(t *testing.T) {
	source := &fakeSource{cards: testCards()}
	refresher := newTestRefresher(t, source, nil, time.Hour)

	cached := NewCatalog()
	cached.Add(testCards())
	refresher.mu.Lock()
	refresher.catalog = cached
	refresher.fetched = time.Now()
	refresher.mu.Unlock()

	if refresher.ShouldRefresh(nil) {
		t.Fatal("fresh cache with all barcodes known must not trigger a request")
	}
	if _, err := refresher.Get(context.Background()); err != nil {
		t.Fatalf("get: %v", err)
	}
	if source.count() != 0 {
		t.Fatalf("source calls = %d, want 0", source.count())
	}
}

func TestRefresherRefreshesOnUnknownBarcode(t *testing.T) {
	source := &fakeSource{cards: testCards()}
	refresher := newTestRefresher(t, source, nil, time.Hour)

	if !refresher.ShouldRefresh([]string{"2099999999999"}) {
		t.Fatal("unknown barcode must trigger a refresh")
	}
	catalog, err := refresher.Get(context.Background())
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if source.count() != 1 || len(catalog.ByChrtID) != 2 {
		t.Fatalf("calls = %d, sizes = %d", source.count(), len(catalog.ByChrtID))
	}
}

func TestRefreshForUnmappedSkipsCatalogFetchedInThisPass(t *testing.T) {
	source := &fakeSource{cards: testCards()}
	refresher := newTestRefresher(t, source, nil, time.Hour)

	started := time.Now()
	if _, err := refresher.Get(context.Background()); err != nil {
		t.Fatalf("get: %v", err)
	}
	if _, err := refresher.RefreshForUnmapped(context.Background(), started); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if source.count() != 1 {
		t.Fatalf("каталог скачан в этом же проходе, второй запрос лишний: %d", source.count())
	}
}

func TestRefresherSingleFlight(t *testing.T) {
	source := &fakeSource{cards: testCards(), delay: 50 * time.Millisecond}
	refresher := newTestRefresher(t, source, nil, time.Hour)

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := refresher.Get(context.Background()); err != nil {
				t.Errorf("get: %v", err)
			}
		}()
	}
	wg.Wait()

	if source.count() != 1 {
		t.Fatalf("concurrent gets made %d requests, want 1", source.count())
	}
}

func TestRefresherFallsBackToCache(t *testing.T) {
	cached := NewCatalog()
	cached.Add(testCards())
	source := &fakeSource{err: errors.New("500 internal")}
	refresher := newTestRefresher(t, source, cached.Items(), time.Nanosecond)
	refresher.mu.Lock()
	refresher.catalog = cached
	refresher.fetched = time.Now().Add(-time.Hour)
	refresher.mu.Unlock()

	catalog, err := refresher.Get(context.Background())
	if err != nil {
		t.Fatalf("cache must survive content API failure: %v", err)
	}
	if len(catalog.ByChrtID) != 2 {
		t.Fatalf("catalog sizes = %d, want 2", len(catalog.ByChrtID))
	}
}

func TestRefresherFailsWithoutCache(t *testing.T) {
	source := &fakeSource{err: errors.New("500 internal")}
	refresher := newTestRefresher(t, source, nil, time.Hour)

	if _, err := refresher.Get(context.Background()); err == nil {
		t.Fatal("without cache the failure must reach the caller")
	}
}

func TestRefresherSavesCatalog(t *testing.T) {
	source := &fakeSource{cards: testCards()}
	saved := 0
	refresher := NewRefresher(RefresherConfig{
		Source: source,
		TTL:    time.Hour,
		Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		Save: func(items []state.CatalogItem, at time.Time) error {
			saved = len(items)
			return nil
		},
	}, nil, time.Time{})

	if _, err := refresher.Get(context.Background()); err != nil {
		t.Fatalf("get: %v", err)
	}
	if saved != 2 {
		t.Fatalf("saved items = %d, want 2", saved)
	}
}

func TestRefreshForUnmappedFetchesWhenCatalogIsOlder(t *testing.T) {
	source := &fakeSource{cards: testCards()}
	refresher := newTestRefresher(t, source, nil, time.Hour)

	if _, err := refresher.Get(context.Background()); err != nil {
		t.Fatalf("get: %v", err)
	}
	// каталог из прошлого прохода: неизвестный баркод — повод перечитать
	if _, err := refresher.RefreshForUnmapped(context.Background(), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if source.count() != 2 {
		t.Fatalf("ожидался повторный запрос каталога, получено %d", source.count())
	}
}
