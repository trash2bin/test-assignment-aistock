// Проход синхронизации: выгрузка, каталог, дифф, очередь, отправка порциями.
package delivery

import (
	"context"
	"log/slog"
	"time"

	"stocksync/internal/ingest"
	"stocksync/internal/mapping"
	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

const maxAttemptsBeforeDemotion = 5

type Options struct {
	StocksPath      string
	WarehouseID     int64
	BatchSize       int
	SmallDelta      int
	SendMode        string
	RetryInterval   time.Duration
	PriorityAging   time.Duration
	QuotaReserve    float64
	RPS             float64
	DryRun          bool
	DuplicatePolicy string
	Ingest          ingest.Options
}

// отправляет порцию остатков; в dry-run реализация только считает.
type Sender interface {
	Send(ctx context.Context, warehouse int64, items []wbapi.StockItem) (wbapi.Outcome, error)
}

// считает отправку без обращения к WB: план прохода виден, остатки не меняются.
type DrySender struct{}

func (DrySender) Send(ctx context.Context, warehouse int64, items []wbapi.StockItem) (wbapi.Outcome, error) {
	applied := make([]int64, 0, len(items))
	for _, item := range items {
		applied = append(applied, item.ChrtID)
	}
	return wbapi.Outcome{Applied: applied}, nil
}

type Runner struct {
	opts      Options
	log       *slog.Logger
	store     *state.Store
	refresher *mapping.Refresher
	sender    Sender

	queue         *Queue
	quota         *Quota
	knownUnmapped map[string]struct{}
	authFailed    bool
}

func NewRunner(opts Options, log *slog.Logger, store *state.Store, refresher *mapping.Refresher, sender Sender) *Runner {
	return &Runner{
		opts:          opts,
		log:           log,
		store:         store,
		refresher:     refresher,
		sender:        sender,
		queue:         NewQueue(opts.PriorityAging),
		quota:         NewQuota(opts.RPS, opts.QuotaReserve),
		knownUnmapped: make(map[string]struct{}),
	}
}

// выполняет проходы по сигналам наблюдателя, строго по одному.
func (r *Runner) Run(ctx context.Context, signals <-chan Signal) {
	for {
		select {
		case <-ctx.Done():
			return
		case signal := <-signals:
			if r.authFailed {
				continue
			}
			r.Pass(ctx, string(signal))
		}
	}
}

func (r *Runner) Pass(ctx context.Context, reason string) state.Pass {
	started := time.Now()
	pass := state.Pass{StartedAt: started.UTC(), Reason: reason, DryRun: r.opts.DryRun}
	defer func() {
		pass.FinishedAt = time.Now().UTC()
		pass.DurationMS = time.Since(started).Milliseconds()
		r.recordPass(pass)
		r.log.Info("pass finished",
			"reason", pass.Reason, "changed", pass.Changed, "sent", pass.Sent,
			"failed", pass.Failed, "unmapped", pass.Unmapped, "requests", pass.Requests,
			"duration_ms", pass.DurationMS, "dry_run", pass.DryRun)
	}()

	snapshot, err := ingest.Parse(r.opts.StocksPath, r.opts.Ingest)
	if err != nil {
		r.log.Error("export file is not usable", "path", r.opts.StocksPath, "error", err)
		return pass
	}
	pass.BadRows = snapshot.BadRows

	catalog, err := r.refresher.Get(ctx)
	if err != nil {
		r.log.Error("pass aborted: catalog is unavailable and there is no cache")
		return pass
	}

	result := mapping.Map(snapshot.Positions, catalog, r.opts.DuplicatePolicy)
	if r.hasNewUnmapped(result.Unmapped) {
		if fresh, err := r.refresher.Refresh(ctx); err == nil {
			catalog = fresh
			result = mapping.Map(snapshot.Positions, catalog, r.opts.DuplicatePolicy)
		}
	}
	r.rememberUnmapped(result.Unmapped)
	pass.Unmapped = len(result.Unmapped)
	if len(result.Conflicts) > 0 {
		r.log.Warn("barcodes of one size disagree", "conflicts", len(result.Conflicts), "policy", r.opts.DuplicatePolicy)
	}

	changes := Diff(result.Desired, r.sentAmounts(), barcodesOf(result.Desired, catalog))
	pass.Changed = len(changes)

	now := time.Now()
	for _, change := range changes {
		r.queue.Push(Item{ChrtID: change.ChrtID, Barcode: change.Barcode, Amount: change.Amount, Class: ClassChange, Enqueued: now})
	}

	r.drain(ctx, &pass)
	return pass
}

// запрос в каталог нужен только на баркод, которого не было в прошлом проходе:
// позиции, отсутствующие в WB постоянно, не должны тянуть запрос каждый раз.
func (r *Runner) hasNewUnmapped(unmapped []string) bool {
	for _, barcode := range unmapped {
		if _, known := r.knownUnmapped[barcode]; !known {
			return true
		}
	}
	return false
}

func (r *Runner) rememberUnmapped(unmapped []string) {
	for _, barcode := range unmapped {
		r.knownUnmapped[barcode] = struct{}{}
	}
}

// отдаёт то, что WB подтвердил: только эти позиции считаются синхронизированными.
func (r *Runner) sentAmounts() map[int64]int {
	sent := make(map[int64]int)
	for _, item := range r.store.Items() {
		if !item.SentAt.IsZero() {
			sent[item.ChrtID] = item.Sent
		}
	}
	return sent
}

func barcodesOf(desired map[int64]int, catalog *mapping.Catalog) map[int64]string {
	barcodes := make(map[int64]string, len(desired))
	for chrtID := range desired {
		if entry, ok := catalog.ByChrtID[chrtID]; ok {
			barcodes[chrtID] = entry.Barcode
		}
	}
	return barcodes
}

func (r *Runner) drain(ctx context.Context, pass *state.Pass) {
	for {
		if ctx.Err() != nil {
			return
		}
		items := r.queue.Pop(time.Now(), r.batchLimit())
		if len(items) == 0 {
			return
		}

		retry := items[0].Class != ClassChange
		if err := r.quota.Take(ctx, retry); err != nil {
			return
		}
		pass.Requests++
		r.sendBatch(ctx, items, pass)
		if r.authFailed {
			return
		}
	}
}

func (r *Runner) sendBatch(ctx context.Context, items []*Item, pass *state.Pass) {
	batch := make([]wbapi.StockItem, 0, len(items))
	for _, item := range items {
		batch = append(batch, wbapi.StockItem{ChrtID: item.ChrtID, Amount: item.Amount})
	}

	outcome, err := r.sender.Send(ctx, r.opts.WarehouseID, batch)
	if err != nil {
		if apiErr, ok := wbapi.AsAPIError(err); ok && apiErr.IsAuth() {
			r.log.Error("authorization failed, sending stopped until restart", "status", apiErr.Status)
			r.authFailed = true
		} else {
			r.log.Warn("batch failed, items requeued", "items", len(items), "error", err)
		}
		pass.Failed += len(items)
		r.requeue(items)
		return
	}

	if !r.opts.DryRun {
		r.applyOutcome(items, outcome)
	}
	applied := make(map[int64]struct{}, len(outcome.Applied))
	for _, chrtID := range outcome.Applied {
		applied[chrtID] = struct{}{}
	}
	for _, item := range items {
		if _, ok := applied[item.ChrtID]; ok {
			pass.Sent++
			continue
		}
		pass.Failed++
	}
}

// фиксирует подтверждённые остатки: только после ответа WB позиция считается отправленной.
func (r *Runner) applyOutcome(items []*Item, outcome wbapi.Outcome) {
	applied := make(map[int64]struct{}, len(outcome.Applied))
	for _, chrtID := range outcome.Applied {
		applied[chrtID] = struct{}{}
	}
	sentAt := time.Now().UTC()

	for _, item := range items {
		stored, ok := r.store.Item(item.ChrtID)
		if !ok {
			stored = state.Item{ChrtID: item.ChrtID}
		}
		stored.Barcode = item.Barcode
		stored.Desired = item.Amount
		if _, ok := applied[item.ChrtID]; ok {
			stored.Sent = item.Amount
			stored.SentAt = sentAt
			stored.Terminal = false
			stored.LastError = ""
		}
		if reason, rejected := outcome.Rejected[item.ChrtID]; rejected {
			stored.Terminal = true
			stored.LastError = reason
		}
		r.store.PutItem(stored)
	}
	if err := r.store.Save(); err != nil {
		r.log.Error("state save failed", "error", err)
	}
}

func (r *Runner) requeue(items []*Item) {
	next := time.Now().Add(r.opts.RetryInterval)
	for _, item := range items {
		item.Attempts++
		item.Class = ClassRetry
		if item.Attempts >= maxAttemptsBeforeDemotion {
			item.Class = ClassResync
		}
		item.NotBefore = next
		r.queue.Push(*item)
	}
}

func (r *Runner) batchLimit() int {
	switch r.opts.SendMode {
	case "per_item":
		return 1
	case "batch":
		return r.opts.BatchSize
	default:
		if r.queue.Len() <= r.opts.SmallDelta {
			return 1
		}
		return r.opts.BatchSize
	}
}

func (r *Runner) recordPass(pass state.Pass) {
	if err := r.store.Update(func(st *state.State) { st.LastPass = &pass }); err != nil {
		r.log.Error("pass result not saved", "error", err)
	}
}
