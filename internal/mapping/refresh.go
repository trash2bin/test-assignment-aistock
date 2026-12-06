// Обновление каталога: по сроку, по неизвестному баркоду и на старте. Один запрос на всех,
// кэш из состояния работает, когда content API недоступен.
package mapping

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

// отдаёт страницы каталога; в тестах подменяется фейком.
type Source interface {
	Cards(ctx context.Context, page func([]wbapi.Card) error) error
}

type RefresherConfig struct {
	Source Source
	TTL    time.Duration
	Log    *slog.Logger
	Save   func(items []state.CatalogItem, at time.Time) error
}

type Refresher struct {
	cfg RefresherConfig

	mu       sync.Mutex
	catalog  *Catalog
	fetched  time.Time
	inflight chan struct{}
	lastErr  error
}

func NewRefresher(cfg RefresherConfig, cached []state.CatalogItem, cachedAt time.Time) *Refresher {
	refresher := &Refresher{cfg: cfg}
	if len(cached) > 0 {
		refresher.catalog = FromItems(cached, cachedAt)
		refresher.fetched = cachedAt
	}
	return refresher
}

// отвечает, нужен ли запрос в content API: каталога нет, кэш просрочен
// или в выгрузке появился баркод, которого в кэше не было.
func (r *Refresher) ShouldRefresh(unmapped []string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.catalog == nil {
		return true
	}
	if len(unmapped) > 0 {
		return true
	}
	return r.cfg.TTL > 0 && time.Since(r.fetched) >= r.cfg.TTL
}

// заставляет запрос в content API: нужен, когда в выгрузке появился неизвестный баркод.
func (r *Refresher) Refresh(ctx context.Context) (*Catalog, error) {
	r.mu.Lock()
	r.fetched = time.Time{}
	r.mu.Unlock()
	return r.Get(ctx)
}

// RefreshForUnmapped обновляет каталог ради баркода, которого в кэше не было.
// Если каталог уже скачан после since, второй запрос ничего не даст: баркод не появится.
func (r *Refresher) RefreshForUnmapped(ctx context.Context, since time.Time) (*Catalog, error) {
	if r.FetchedSince(since) {
		return r.Get(ctx)
	}
	return r.Refresh(ctx)
}

// FetchedSince сообщает, скачивался ли каталог после указанного момента.
func (r *Refresher) FetchedSince(since time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.fetched.IsZero() && r.fetched.After(since)
}

// отдаёт каталог, при необходимости обновляя его. Параллельные вызовы ждут один запрос.
// При ошибке и живом кэше возвращается кэш: без chrtId сервис не отправит ничего.
func (r *Refresher) Get(ctx context.Context) (*Catalog, error) {
	r.mu.Lock()
	if r.catalog != nil && r.cfg.TTL > 0 && time.Since(r.fetched) < r.cfg.TTL {
		catalog := r.catalog
		r.mu.Unlock()
		return catalog, nil
	}
	if wait := r.inflight; wait != nil {
		r.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.catalog != nil {
			return r.catalog, nil
		}
		return nil, r.lastErr
	}
	done := make(chan struct{})
	r.inflight = done
	r.mu.Unlock()

	catalog, err := r.fetch(ctx)

	r.mu.Lock()
	r.inflight = nil
	r.lastErr = err
	if err == nil {
		r.catalog = catalog
		r.fetched = time.Now()
	}
	current := r.catalog
	cachedAt := r.fetched
	r.mu.Unlock()
	close(done)

	if err != nil {
		if current != nil {
			r.cfg.Log.Warn("catalog refresh failed, using cache",
				"error", err, "cached_at", cachedAt, "sizes", len(current.ByChrtID))
			return current, nil
		}
		r.cfg.Log.Error("catalog unavailable and no cache", "error", err)
		return nil, err
	}
	return catalog, nil
}

func (r *Refresher) fetch(ctx context.Context) (*Catalog, error) {
	catalog := NewCatalog()
	err := r.cfg.Source.Cards(ctx, func(cards []wbapi.Card) error {
		catalog.Add(cards)
		return nil
	})
	if err != nil {
		return nil, err
	}
	catalog.FetchedAt = time.Now().UTC()

	if r.cfg.Save != nil {
		if err := r.cfg.Save(catalog.Items(), catalog.FetchedAt); err != nil {
			r.cfg.Log.Warn("catalog cache not saved", "error", err)
		}
	}
	r.cfg.Log.Info("catalog refreshed",
		"cards", catalog.Cards, "sizes", len(catalog.ByChrtID), "barcodes", catalog.Skus)
	return catalog, nil
}
