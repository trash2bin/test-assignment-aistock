// Проход синхронизации: выгрузка, каталог, дифф, очередь, отправка порциями.
package delivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"stocksync/internal/ingest"
	"stocksync/internal/mapping"
	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

const (
	maxStoredProblems         = 50
	maxShownBarcodes          = 5
	minMissingForDoubt        = 20
	maxStoredUnmapped         = 200
	maxAttemptsBeforeDemotion = 5
	verifyAttempts            = 3
	defaultAuthRetry          = 5 * time.Minute
)

type Options struct {
	StocksPath      string
	WarehouseID     int64
	BatchSize       int
	SmallDelta      int
	SendMode        string
	RetryInterval   time.Duration
	AuthRetry       time.Duration
	PriorityAging   time.Duration
	QuotaReserve    float64
	RPS             float64
	DryRun          bool
	FullResync      time.Duration
	VerifyAfterSend bool
	DuplicatePolicy string
	ZeroScope       string
	// сколько проходов подряд должны подтвердить недостоверность выгрузки; -1 отключает обнуление
	ZeroConfirmations int
	StaleAfter        time.Duration
	Ingest            ingest.Options
}

// отправляет порцию остатков; в dry-run реализация только считает.
type Sender interface {
	Send(ctx context.Context, warehouse int64, items []wbapi.StockItem) (wbapi.Outcome, error)
}

// читает остатки обратно: подтверждением считается только совпавшее значение.
type Verifier interface {
	Stocks(ctx context.Context, warehouse int64, chrtIDs []int64) (map[int64]int, error)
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
	verifier  Verifier

	queue         *Queue
	quota         *Quota
	knownUnmapped map[string]struct{}
	authFailed    atomic.Bool
	interrupted   atomic.Bool
	passStarted   atomic.Int64
	retried       atomic.Int64
	dryRun        atomic.Bool

	// проход один: плановый и ручной не должны идти одновременно
	passMu sync.Mutex
}

func NewRunner(opts Options, log *slog.Logger, store *state.Store, refresher *mapping.Refresher, sender Sender, verifier Verifier) *Runner {
	runner := &Runner{
		opts:          opts,
		log:           log,
		store:         store,
		refresher:     refresher,
		sender:        sender,
		verifier:      verifier,
		queue:         NewQueue(opts.PriorityAging),
		quota:         NewQuota(opts.RPS, opts.QuotaReserve),
		knownUnmapped: make(map[string]struct{}),
	}
	runner.dryRun.Store(opts.DryRun)
	return runner
}

// переключает режим на ходу: подтверждение первого запуска не требует перезапуска.
func (r *Runner) SetDryRun(dryRun bool) {
	r.dryRun.Store(dryRun)
}

func (r *Runner) DryRun() bool {
	return r.dryRun.Load()
}

// возвращает в очередь то, что WB отклонил: после этого позиции уйдут следующим проходом.
func (r *Runner) RetryFailed() (int, error) {
	r.passMu.Lock()
	defer r.passMu.Unlock()

	failed := 0
	now := time.Now()
	for _, item := range r.store.Items() {
		if !failedItem(item) {
			continue
		}
		failed++
		r.queue.Push(Item{ChrtID: item.ChrtID, Barcode: item.Barcode, Amount: item.Desired, Class: ClassRetry, Enqueued: now})
	}
	if failed == 0 {
		return 0, nil
	}

	err := r.store.Update(func(st *state.State) {
		for _, item := range st.Items {
			item.Terminal = false
			item.LastError = ""
		}
	})
	return failed, err
}

func failedItem(item state.Item) bool {
	return item.Terminal || item.LastError != "" || (!item.SentAt.IsZero() && item.Sent != item.Desired)
}

// терминальный отказ не повторяем каждый проход: WB уже сказал, что такой позиции нет.
func (r *Runner) terminalIDs() map[int64]struct{} {
	terminal := make(map[int64]struct{})
	for _, item := range r.store.Items() {
		if item.Terminal {
			terminal[item.ChrtID] = struct{}{}
		}
	}
	return terminal
}

// в состоянии держим только первые строки отчёта: полный список живёт в логе.
func storedProblems(snapshot *ingest.Snapshot) ([]state.PassProblem, int) {
	problems := make([]state.PassProblem, 0, min(len(snapshot.Problems), maxStoredProblems))
	for _, problem := range snapshot.Problems {
		if len(problems) == maxStoredProblems {
			break
		}
		problems = append(problems, state.PassProblem{
			Line:   problem.Line,
			Level:  problem.Level,
			Reason: problem.Reason,
			Raw:    problem.Raw,
		})
	}
	return problems, snapshot.Omitted + len(snapshot.Problems) - len(problems)
}

func capped(items []string, limit int) []string {
	if len(items) <= limit {
		return items
	}
	return items[:limit]
}

func withoutTerminal(changes []Change, terminal map[int64]struct{}) []Change {
	if len(terminal) == 0 {
		return changes
	}
	kept := changes[:0]
	for _, change := range changes {
		if _, ok := terminal[change.ChrtID]; !ok {
			kept = append(kept, change)
		}
	}
	return kept
}

// ждёт auth_retry_interval; false означает остановку сервиса.
func (r *Runner) waitAuth(ctx context.Context) bool {
	delay := r.opts.AuthRetry
	if delay <= 0 {
		delay = defaultAuthRetry
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(delay):
		return true
	}
}

// товар исчез из выгрузки: складская программа так показывает снятие с продажи,
// поэтому позиция уходит в 0 — по той же логике, что и пустой файл. Трогаем только то,
// что отправляли сами: чужие остатки на складе не наше дело.
func (r *Runner) zeroMissing(snapshot *ingest.Snapshot, desired map[int64]int, pass *state.Pass) {
	if staleWarning(r.opts.StocksPath, r.opts.StaleAfter) != "" {
		return
	}

	present := make(map[string]struct{}, len(snapshot.Positions))
	for _, position := range snapshot.Positions {
		present[position.Barcode] = struct{}{}
	}

	stored := r.store.Snapshot()
	sentCount := 0
	missing := make([]int64, 0)
	for _, item := range stored.Items {
		if item == nil || (item.SentAt.IsZero() && item.Sent == 0) {
			continue
		}
		sentCount++
		// размер мог прийти в выгрузке другим баркодом: сверяем по chrtId,
		// а баркод оставляем на случай, когда каталог не знает эту позицию.
		if _, ok := desired[item.ChrtID]; ok {
			continue
		}
		if _, ok := present[item.Barcode]; !ok {
			missing = append(missing, item.ChrtID)
		}
	}
	if len(missing) == 0 {
		// пропажа прошла: снимаем отметку, иначе следующая обрезка того же состава
		// обнулится без второго подтверждения
		if stored.MissingHash != "" || stored.MissingCount != 0 {
			if err := r.store.SetMissing("", 0); err != nil {
				r.log.Error("missing positions not saved", "error", err)
			}
		}
		return
	}
	sort.Slice(missing, func(i, j int) bool { return missing[i] < missing[j] })

	hash := missingHash(missing)
	// массовая пропажа чаще означает обрезанную выгрузку, чем снятие с продажи:
	// такую ждём дважды в одном составе, мелкую обнуляем сразу.
	suspicious := len(missing) > minMissingForDoubt && len(missing)*2 > sentCount
	confirmed := stored.MissingHash == hash && stored.MissingCount == len(missing)

	switch {
	case r.opts.ZeroConfirmations < 0:
		pass.Warnings = append(pass.Warnings, fmt.Sprintf(
			"товаров нет в выгрузке: %d, обнуление отключено (ZERO_CONFIRMATIONS=-1)", len(missing)))
		return
	case suspicious && !confirmed:
		if err := r.store.SetMissing(hash, len(missing)); err != nil {
			r.log.Error("missing positions not saved", "error", err)
		}
		pass.Warnings = append(pass.Warnings, fmt.Sprintf(
			"похоже на обрезанную выгрузку: пропало %d из %d позиций, обнуление ждёт подтверждения",
			len(missing), sentCount))
		r.log.Warn("too many positions disappeared at once, zeroing deferred",
			"missing", len(missing), "sent", sentCount)
		return
	}

	if err := r.store.SetMissing("", 0); err != nil {
		r.log.Error("missing positions not saved", "error", err)
	}
	for _, chrtID := range missing {
		desired[chrtID] = 0
	}
	pass.Zeroed += len(missing)
	pass.Warnings = append(pass.Warnings, fmt.Sprintf(
		"товаров нет в выгрузке: %d, остаток обнулён (%s)", len(missing), barcodeList(stored.Items, missing)))
	r.log.Warn("positions disappeared from export, zeroed", "missing", len(missing))
}

func missingHash(chrtIDs []int64) string {
	digest := sha256.New()
	for _, chrtID := range chrtIDs {
		fmt.Fprintf(digest, "%d;", chrtID)
	}
	return hex.EncodeToString(digest.Sum(nil))[:16]
}

func barcodeList(items map[string]*state.Item, chrtIDs []int64) string {
	byChrt := make(map[int64]string, len(items))
	for _, item := range items {
		if item != nil {
			byChrt[item.ChrtID] = item.Barcode
		}
	}
	shown := make([]string, 0, min(len(chrtIDs), maxShownBarcodes))
	for _, chrtID := range chrtIDs {
		if len(shown) == maxShownBarcodes {
			return strings.Join(shown, ", ") + " и ещё " + strconv.Itoa(len(chrtIDs)-maxShownBarcodes)
		}
		shown = append(shown, byChrt[chrtID])
	}
	return strings.Join(shown, ", ")
}

func (r *Runner) fullResyncDue() bool {
	if r.opts.FullResync <= 0 {
		return false
	}
	snap := r.store.Snapshot()
	// сервис стоял: пока его не было, остатки в WB могли измениться без нас,
	// поэтому память о собственных отправках больше не доказательство
	if last := snap.LastPass; last != nil && time.Since(last.StartedAt) > r.opts.FullResync {
		return true
	}
	last := snap.LastFullResync
	if last.IsZero() {
		return true
	}
	// часы могли уехать назад: отметка из будущего не должна замораживать сверку
	return time.Since(last) < 0 || time.Since(last) >= r.opts.FullResync
}

func (r *Runner) markResync() {
	if err := r.store.Update(func(st *state.State) {
		st.LastFullResync = time.Now().UTC()
		for _, item := range st.Items {
			item.Terminal = false
			item.LastError = ""
		}
	}); err != nil {
		r.log.Error("full resync mark failed", "error", err)
	}
}

// срез для страницы статуса: очередь и остановка отправки живут только в памяти.
func (r *Runner) Stats() Stats {
	stats := Stats{QueueDepth: r.queue.Len(), AuthFailed: r.authFailed.Load()}
	if nanos := r.passStarted.Load(); nanos != 0 {
		stats.PassStarted = time.Unix(0, nanos)
	}
	return stats
}

type Stats struct {
	QueueDepth  int
	AuthFailed  bool
	PassStarted time.Time
}

// выполняет проходы по сигналам наблюдателя, строго по одному. Сигнал, пришедший во время
// прохода, прерывает его между батчами: отправлять устаревший остаток опаснее, чем подождать.
func (r *Runner) Run(ctx context.Context, signals <-chan Signal) {
	for {
		select {
		case <-ctx.Done():
			return
		case signal := <-signals:
			r.interrupted.Store(false)
			done := make(chan struct{})
			go func() {
				defer close(done)
				r.safePass(ctx, string(signal))
			}()

			for running := true; running; {
				select {
				case <-ctx.Done():
					<-done
					return
				case <-done:
					running = false
				case next := <-signals:
					r.interrupted.Store(true)
					<-done
					r.interrupted.Store(false)
					r.safePass(ctx, string(next))
					// выходим из ожидания текущего прохода, но планировщик продолжает работу:
					// иначе первое же изменение файла во время прохода останавливает сервис
					running = false
				}
			}

			// токен могли поправить: пока авторизация сломана, пробуем сами раз в auth_retry_interval
			for r.authFailed.Load() {
				if !r.waitAuth(ctx) {
					return
				}
				r.authFailed.Store(false)
				r.safePass(ctx, string(signal))
			}
		}
	}
}

// паника в проходе не должна убивать процесс: состояние на диске валидно,
// а следующий проход повторит работу.
func (r *Runner) safePass(ctx context.Context, reason string) {
	defer func() {
		if rec := recover(); rec != nil {
			r.log.Error("pass panicked", "panic", rec, "stack", string(debug.Stack()))
		}
	}()
	r.Pass(ctx, reason)
}

func (r *Runner) Pass(ctx context.Context, reason string) (pass state.Pass) {
	r.passMu.Lock()
	defer r.passMu.Unlock()

	if resetter, ok := r.sender.(interface{ ResetBudget() }); ok {
		resetter.ResetBudget()
	}

	started := time.Now()
	pass = state.Pass{StartedAt: started.UTC(), Reason: reason, DryRun: r.dryRun.Load()}
	r.passStarted.Store(started.UnixNano())
	r.retried.Store(0)
	defer func() {
		r.passStarted.Store(0)
		pass.FinishedAt = time.Now().UTC()
		pass.DurationMS = time.Since(started).Milliseconds()
		pass.Retries = int(r.retried.Load())
		r.recordPass(pass)
		r.log.Info("pass finished",
			"reason", pass.Reason, "changed", pass.Changed, "sent", pass.Sent,
			"failed", pass.Failed, "unmapped", pass.Unmapped, "requests", pass.Requests,
			"duration_ms", pass.DurationMS, "dry_run", pass.DryRun, "warnings", pass.Warnings)
	}()

	snapshot, err := ingest.Parse(r.opts.StocksPath, r.opts.Ingest)
	if r.handleParseError(ctx, &pass, err) {
		return pass
	}
	pass.ExportState = exportState(snapshot)
	if snapshot.NoRowsForWarehouse {
		pass.Warnings = append(pass.Warnings, fmt.Sprintf("в выгрузке нет строк склада %d: остатки не изменяются", r.opts.WarehouseID))
		return pass
	}
	if snapshot.Empty {
		r.unreliable(ctx, &pass, snapshot.EmptyReason)
		return pass
	}

	if err := r.store.SetStreak(0); err != nil {
		r.log.Error("unreliable streak not saved", "error", err)
	}
	pass.BadRows = snapshot.BadRows
	pass.Problems, pass.ProblemsOmitted = storedProblems(snapshot)
	if warn := staleWarning(r.opts.StocksPath, r.opts.StaleAfter); warn != "" {
		pass.Warnings = append(pass.Warnings, warn)
		r.log.Warn("export file is stale", "path", r.opts.StocksPath, "stale_after", humanAge(r.opts.StaleAfter))
	}

	catalog, err := r.refresher.Get(ctx)
	if err != nil {
		r.log.Error("pass aborted: catalog is unavailable and there is no cache")
		return pass
	}

	result := mapping.Map(snapshot.Positions, catalog, r.opts.DuplicatePolicy)
	if r.hasNewUnmapped(result.Unmapped) {
		if fresh, err := r.refresher.RefreshForUnmapped(ctx, started); err == nil {
			catalog = fresh
			result = mapping.Map(snapshot.Positions, catalog, r.opts.DuplicatePolicy)
		}
	}
	r.zeroMissing(snapshot, result.Desired, &pass)

	r.rememberUnmapped(result.Unmapped)
	pass.Unmapped = len(result.Unmapped)
	pass.UnmappedBarcodes = capped(result.Unmapped, maxStoredUnmapped)
	pass.Conflicts = len(result.Conflicts)
	if len(result.Conflicts) > 0 {
		r.log.Warn("barcodes of one size disagree", "conflicts", len(result.Conflicts), "policy", r.opts.DuplicatePolicy)
	}

	sent := r.sentAmounts()
	if r.fullResyncDue() {
		r.log.Info("full resync: all positions are resent", "interval", humanDuration(r.opts.FullResync))
		sent = nil
		pass.Resync = true
	}

	changes := Diff(result.Desired, sent, barcodesOf(result.Desired, catalog))
	changes = withoutTerminal(changes, r.terminalIDs())
	pass.Changed = len(changes)

	now := time.Now()
	for _, change := range changes {
		r.queue.Push(Item{ChrtID: change.ChrtID, Barcode: change.Barcode, Amount: change.Amount, Class: ClassChange, Enqueued: now})
	}
	// в очереди могли остаться повторы с прошлого прохода: если выгрузка уже говорит другое,
	// их нужно выбросить, а не отправлять устаревший остаток
	r.queue.Retain(result.Desired)

	r.drain(ctx, &pass)
	// сверку отмечаем только после успешной отправки: упавшая должна повториться
	// на следующем проходе, а не через FULL_RESYNC_INTERVAL
	if pass.Resync && pass.Failed == 0 {
		r.markResync()
	}
	return pass
}

// гонка записи и нечитаемый файл — разные вещи: гонку откладываем, обнулять по ней нельзя.
func (r *Runner) handleParseError(ctx context.Context, pass *state.Pass, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, ingest.ErrFileChanged):
		pass.Warnings = append(pass.Warnings, "файл изменился во время чтения: проход отложен")
		return true
	case errors.Is(err, ingest.ErrBadBarcode):
		pass.Warnings = append(pass.Warnings, "битая строка при политике skip_pass: проход отменён, остатки не тронуты")
		r.log.Warn("pass skipped: bad barcode with skip_pass policy", "error", err)
		return true
	case errors.Is(err, ingest.ErrTooLarge):
		pass.ExportState = state.ExportUnreadable
		pass.Warnings = append(pass.Warnings, "выгрузка больше предела: остатки не изменяются, проверьте MAX_EXPORT_MB")
		r.log.Error("pass skipped: export file is too large", "error", err)
		return true
	case errors.Is(err, ingest.ErrUnreadable):
		pass.ExportState = state.ExportUnreadable
		pass.Warnings = append(pass.Warnings, "файл не читается: остатки в WB не изменяются")
		r.log.Warn("pass skipped: export file is unreadable", "error", err)
		return true
	default:
		pass.ExportState = state.ExportUnreadable
		// текст ошибки ОС остаётся в логе: в интерфейсе он английский и бесполезен менеджеру
		r.log.Error("pass aborted: export file is unreadable", "error", err)
		r.unreliable(ctx, pass, "файл не читается: остатки не изменяются")
		return true
	}
}

// состояние снапшота в терминах состояния сервиса: проход хранит его для страницы.
func exportState(snapshot *ingest.Snapshot) string {
	switch snapshot.Kind {
	case ingest.KindMissing:
		return state.ExportMissing
	case ingest.KindEmpty:
		return state.ExportEmpty
	case ingest.KindUnreliable:
		return state.ExportUnreliable
	}
	return state.ExportOK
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
	// проход обязан закончиться: повтор, который не подтверждается, остаётся в очереди
	// до следующего прохода. Иначе один проход крутится вечно и держит passMu.
	limit := 2*r.queue.Len() + 8
	for round := 0; ; round++ {
		if round >= limit {
			pass.Warnings = append(pass.Warnings, "повторы внутри прохода остановлены: остальное уйдёт следующим проходом")
			return
		}
		if ctx.Err() != nil {
			return
		}
		// файл изменился во время прохода: не досылаем устаревшие остатки, следующий проход возьмёт свежие
		if r.interrupted.Load() {
			pass.Warnings = append(pass.Warnings, "файл изменился во время прохода: остаток прохода отложен")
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
		r.sendBatch(ctx, items, pass)
		if r.authFailed.Load() {
			return
		}
	}
}

func (r *Runner) sendBatch(ctx context.Context, items []*Item, pass *state.Pass) {
	batch := make([]wbapi.StockItem, 0, len(items))
	for _, item := range items {
		batch = append(batch, wbapi.StockItem{ChrtID: item.ChrtID, Amount: item.Amount})
	}

	sender := r.sender
	if r.dryRun.Load() {
		sender = DrySender{}
	} else {
		// успешный запрос означает, что токен снова работает
		r.authFailed.Store(false)
	}
	outcome, err := sender.Send(ctx, r.opts.WarehouseID, batch)
	pass.Requests += max(outcome.Requests, 1)
	if err != nil {
		if apiErr, ok := wbapi.AsAPIError(err); ok && apiErr.IsAuth() {
			r.log.Error("authorization failed, sending stopped until restart", "status", apiErr.Status)
			r.authFailed.Store(true)
		} else {
			r.log.Warn("batch failed, items requeued", "items", len(items), "error", err)
		}
		pass.Failed += len(items)
		r.noteFailure(items, err)
		r.requeue(items, ClassRetry)
		return
	}

	if !r.dryRun.Load() {
		r.applyOutcome(items, outcome)
	}

	failed := make(map[int64]struct{}, len(outcome.Failed))
	for _, chrtID := range outcome.Failed {
		failed[chrtID] = struct{}{}
	}
	applied := make(map[int64]struct{}, len(outcome.Applied))
	for _, chrtID := range outcome.Applied {
		applied[chrtID] = struct{}{}
	}

	confirmed := make([]*Item, 0, len(items))
	for _, item := range items {
		if _, ok := failed[item.ChrtID]; ok {
			pass.Failed++
			r.requeue([]*Item{item}, ClassRetry)
			continue
		}
		if _, rejected := outcome.Rejected[item.ChrtID]; rejected {
			pass.Failed++
			continue
		}
		pass.Sent++
		if _, ok := applied[item.ChrtID]; ok {
			confirmed = append(confirmed, item)
		}
	}

	if r.opts.VerifyAfterSend && !r.dryRun.Load() && len(confirmed) > 0 {
		r.verify(ctx, confirmed, pass)
	}
}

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
		// пустой баркод значит, что каталог не знает позицию: затирать им прежний нельзя
		if item.Barcode != "" {
			stored.Barcode = item.Barcode
		}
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

// сохраняет попытку и причину отказа: без них позиция молча висит в повторах,
// и на странице не видно, что именно не проходит.
func (r *Runner) noteFailure(items []*Item, err error) {
	reason := err.Error()
	for _, item := range items {
		stored, ok := r.store.Item(item.ChrtID)
		if !ok {
			stored = state.Item{ChrtID: item.ChrtID, Barcode: item.Barcode}
		}
		stored.Attempts++
		stored.LastError = reason
		if item.Barcode != "" {
			stored.Barcode = item.Barcode
		}
		r.store.PutItem(stored)
	}
	if err := r.store.Save(); err != nil {
		r.log.Error("state save failed", "error", err)
	}
}

func (r *Runner) requeue(items []*Item, class Class) {
	r.retried.Add(int64(len(items)))
	next := time.Now().Add(r.opts.RetryInterval)
	for _, item := range items {
		item.Attempts++
		item.Class = class
		if item.Attempts >= maxAttemptsBeforeDemotion {
			item.Class = ClassResync
		}
		item.NotBefore = next
		r.queue.Push(*item)
	}
}

// verify читает отправленное обратно: без подтверждения остаток не считается применённым.
func (r *Runner) verify(ctx context.Context, items []*Item, pass *state.Pass) {
	if r.verifier == nil {
		return
	}
	chrtIDs := make([]int64, 0, len(items))
	for _, item := range items {
		chrtIDs = append(chrtIDs, item.ChrtID)
	}
	var stocks map[int64]int
	var err error
	for attempt := 1; attempt <= verifyAttempts; attempt++ {
		if err := r.quota.Take(ctx, true); err != nil {
			return
		}
		pass.Requests++
		stocks, err = r.verifier.Stocks(ctx, r.opts.WarehouseID, chrtIDs)
		if err == nil {
			break
		}
		if !retryableRead(err) || attempt == verifyAttempts {
			break
		}
		var retryAfter time.Duration
		if apiErr, ok := wbapi.AsAPIError(err); ok {
			retryAfter = apiErr.RetryAfter
		}
		delay := wbapi.RetryDelay(r.opts.RetryInterval, retryAfter)
		r.log.Warn("verification read failed, retrying", "attempt", attempt, "error", err, "delay", delay)
		if err := sleepUntil(ctx, time.Now().Add(delay)); err != nil {
			return
		}
	}
	if err != nil {
		r.log.Error("verification read failed, amounts stay unconfirmed", "items", len(chrtIDs), "error", err)
		return
	}

	for _, item := range items {
		actual, found := stocks[item.ChrtID]
		// нулевой остаток WB вправе не возвращать: отсутствие позиции при ожидаемом
		// нуле считаем подтверждением, иначе обнулённые позиции шлются каждый проход
		if (found && actual == item.Amount) || (!found && item.Amount == 0) {
			pass.Verified++
			continue
		}
		r.log.Error("stock did not apply",
			"chrt_id", item.ChrtID, "want", item.Amount, "got", actual, "found", found)
		stored, ok := r.store.Item(item.ChrtID)
		if !ok {
			stored = state.Item{ChrtID: item.ChrtID, Barcode: item.Barcode}
		}
		stored.Desired = item.Amount
		stored.Sent = actual
		stored.SentAt = time.Now().UTC()
		r.store.PutItem(stored)
		pass.Failed++
		r.requeue([]*Item{item}, ClassVerify)
	}
	if err := r.store.Save(); err != nil {
		r.log.Error("state save failed", "error", err)
	}
}

func humanDuration(d time.Duration) string {
	if d < time.Minute {
		return strconv.Itoa(int(d.Seconds())) + "s"
	}
	return strconv.Itoa(int(d.Minutes())) + "m"
}

func retryableRead(err error) bool {
	apiErr, ok := wbapi.AsAPIError(err)
	return !ok || apiErr.IsRetryable()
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
