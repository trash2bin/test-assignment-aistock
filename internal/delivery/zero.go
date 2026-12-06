// Обнуление остатков, когда выгрузке нельзя верить: что именно обнулять, решает ZERO_SCOPE.
package delivery

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	"stocksync/internal/config"
	"stocksync/internal/mapping"
	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

// недостоверная выгрузка не обнуляет склад с первого же прохода: ZERO_CONFIRMATIONS
// задаёт, сколько проходов подряд должны это подтвердить. -1 выключает автообнуление.
func (r *Runner) unreliable(ctx context.Context, pass *state.Pass, why string) {
	streak := r.store.Streak() + 1
	if err := r.store.SetStreak(streak); err != nil {
		r.log.Error("unreliable streak not saved", "error", err)
	}
	pass.Warnings = append(pass.Warnings, why)

	if r.opts.ZeroConfirmations < 0 {
		pass.Warnings = append(pass.Warnings, "обнуление отключено (ZERO_CONFIRMATIONS=-1): остатки не изменены")
		r.log.Error("export file is unreliable, zeroing disabled", "why", why, "streak", streak)
		return
	}

	need := max(r.opts.ZeroConfirmations, 1)
	if streak < need {
		pass.Warnings = append(pass.Warnings, fmt.Sprintf("обнуление ждёт подтверждения: %d из %d", streak, need))
		r.log.Warn("export file is unreliable, waiting for confirmation", "why", why, "streak", streak, "need", need)
		return
	}

	r.zeroEverything(ctx, pass, why)
}

func (r *Runner) zeroEverything(ctx context.Context, pass *state.Pass, why string) {
	items, scope, err := r.zeroPlan(ctx, pass)
	if err != nil {
		pass.Warnings = append(pass.Warnings, "обнуление невозможно: не удалось получить список позиций")
		r.log.Error("zeroing aborted", "scope", scope, "error", err)
		return
	}

	pass.Zeroed = len(items)
	pass.Changed = len(items)
	pass.Warnings = append(pass.Warnings, fmt.Sprintf("выгрузка недостоверна (%s): обнулено %d позиций, режим %s", why, len(items), scope))
	r.log.Error("export file is unreliable, zeroing stocks", "why", why, "scope", scope, "positions", len(items))

	if len(items) == 0 {
		return
	}
	now := time.Now()
	for _, item := range items {
		r.queue.Push(Item{ChrtID: item.ChrtID, Amount: 0, Class: ClassResync, Enqueued: now})
	}
	r.drain(ctx, pass)
}

func (r *Runner) zeroPlan(ctx context.Context, pass *state.Pass) ([]wbapi.StockItem, string, error) {
	switch r.opts.ZeroScope {
	case config.ZeroLastKnown:
		return r.zeroFromState(), config.ZeroLastKnown, nil
	case config.ZeroWarehouse:
		items, err := r.zeroFromWarehouse(ctx, pass)
		return items, config.ZeroWarehouse, err
	default:
		catalog, err := r.refresher.Get(ctx)
		if err != nil {
			return nil, config.ZeroCatalog, fmt.Errorf("каталог недоступен: %w", err)
		}
		return r.zeroFromCatalog(catalog), config.ZeroCatalog, nil
	}
}

// каталог — единственный источник chrtId, который знает про все размеры, включая те,
// что никогда не попадали в выгрузку.
func (r *Runner) zeroFromCatalog(catalog *mapping.Catalog) []wbapi.StockItem {
	confirmed := r.sentAmounts()
	items := make([]wbapi.StockItem, 0, len(catalog.ByChrtID))
	for chrtID := range catalog.ByChrtID {
		if amount, ok := confirmed[chrtID]; ok && amount == 0 {
			continue
		}
		items = append(items, wbapi.StockItem{ChrtID: chrtID, Amount: 0})
	}
	sortItems(items)
	return items
}

func (r *Runner) zeroFromState() []wbapi.StockItem {
	var items []wbapi.StockItem
	for _, item := range r.store.Items() {
		if item.Sent != 0 {
			items = append(items, wbapi.StockItem{ChrtID: item.ChrtID, Amount: 0})
		}
	}
	sortItems(items)
	return items
}

// обнуляем только то, что реально стоит на складе: лишние позиции в запросе — это трафик.
func (r *Runner) zeroFromWarehouse(ctx context.Context, pass *state.Pass) ([]wbapi.StockItem, error) {
	if r.verifier == nil {
		return nil, errors.New("stocks reader is not configured")
	}
	catalog, err := r.refresher.Get(ctx)
	if err != nil {
		return nil, fmt.Errorf("каталог недоступен: %w", err)
	}

	chrtIDs := make([]int64, 0, len(catalog.ByChrtID))
	for chrtID := range catalog.ByChrtID {
		chrtIDs = append(chrtIDs, chrtID)
	}
	sort.Slice(chrtIDs, func(i, j int) bool { return chrtIDs[i] < chrtIDs[j] })

	var items []wbapi.StockItem
	for _, chunk := range wbapi.Chunks(chrtIDs, wbapi.MaxBatchSize) {
		if err := r.quota.Take(ctx, true); err != nil {
			return items, err
		}
		pass.Requests++
		stocks, err := r.verifier.Stocks(ctx, r.opts.WarehouseID, chunk)
		if err != nil {
			return items, fmt.Errorf("чтение остатков склада: %w", err)
		}
		for chrtID, amount := range stocks {
			if amount > 0 {
				items = append(items, wbapi.StockItem{ChrtID: chrtID, Amount: 0})
			}
		}
	}
	sortItems(items)
	return items, nil
}

func sortItems(items []wbapi.StockItem) {
	sort.Slice(items, func(i, j int) bool { return items[i].ChrtID < items[j].ChrtID })
}

// устаревшая выгрузка — это не повод обнулять склад: в файле лежат верные, просто старые остатки.
// StaleReasonPrefix — с этих слов начинается причина «файл давно не менялся»: страница
// показывает её баннером и в карточке не повторяет.
const StaleReasonPrefix = "файл не менялся"

func staleWarning(path string, after time.Duration) string {
	if after <= 0 {
		return ""
	}
	info, err := os.Stat(path)
	if err != nil {
		return ""
	}
	age := time.Since(info.ModTime())
	// отрицательный возраст значит, что часы сервера и файла разошлись:
	// считать такую выгрузку свежей нельзя, иначе обнуление сработает раньше времени.
	if age < 0 {
		return fmt.Sprintf("время изменения выгрузки в будущем (%s): проверьте часы сервера", humanAge(-age))
	}
	if age <= after {
		return ""
	}
	return fmt.Sprintf(StaleReasonPrefix+" %s при пороге %s: остатки не обнуляются, но могут быть неактуальными",
		humanAge(age), humanAge(after))
}

func humanAge(d time.Duration) string {
	if d < time.Hour {
		return fmt.Sprintf("%d мин", int(d.Minutes()))
	}
	if d < 24*time.Hour {
		return fmt.Sprintf("%d ч %d мин", int(d.Hours()), int(d.Minutes())%60)
	}
	return fmt.Sprintf("%d сут", int(d.Hours()/24))
}
