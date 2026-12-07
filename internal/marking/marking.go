// Маркировка: коды Честного знака из файла, закрепление их за сборочными заданиями
// и сборка таких заданий в поставку. Работает рядом с синхронизацией остатков.
package marking

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

// Code — код маркировки и баркод товара, к которому он относится.
// Баркод достаётся из самого кода (GTIN после префикса 01), поэтому привязка не на глаз.
type Code struct {
	Raw     string
	Barcode string
}

type Options struct {
	CodesPath  string
	Articles   []string
	SupplyName string
	Interval   time.Duration
	// DryRun — снимок режима на старте; DryRunFunc читает текущий, потому что
	// подтверждение первого запуска включает запись без перезапуска сервиса.
	DryRun     bool
	DryRunFunc func() bool
}

func (r *Runner) dryRun() bool {
	if r.opts.DryRunFunc != nil {
		return r.opts.DryRunFunc()
	}
	return r.opts.DryRun
}

type Runner struct {
	opts   Options
	client *wbapi.Client
	store  *state.Store
	log    *slog.Logger
	// привязка задания к поставке может отсутствовать на стенде: тогда не повторяем попытку каждый цикл
	supplyUnsupported bool
	// отпечаток файла кодов: новый файл — повод повторить отказы, которые уже перестали повторяться
	codesHash string
}

func NewRunner(opts Options, client *wbapi.Client, store *state.Store, log *slog.Logger) *Runner {
	if opts.Interval <= 0 {
		opts.Interval = 30 * time.Second
	}
	if opts.SupplyName == "" {
		opts.SupplyName = "Маркированные задания"
	}
	return &Runner{opts: opts, client: client, store: store, log: log}
}

// Run опрашивает задания по расписанию: останавливать сервис нельзя, задания приходят событиями.
func (r *Runner) Run(ctx context.Context) {
	if strings.TrimSpace(r.opts.CodesPath) == "" {
		r.log.Info("marking is off: codes file is not configured")
		return
	}
	r.log.Info("marking started", "codes", r.opts.CodesPath, "interval", r.opts.Interval.String())
	// перезапуск — осознанное действие человека: прошлые отказы стоит проверить ещё раз
	if err := r.store.Update(func(st *state.State) { st.Marking.Failed = nil }); err != nil {
		r.log.Error("marking failure counters not reset", "error", err)
	}
	r.cycle(ctx)

	ticker := time.NewTicker(r.opts.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.cycle(ctx)
		}
	}
}

func (r *Runner) cycle(ctx context.Context) {
	codes, err := ReadCodes(r.opts.CodesPath)
	if err != nil {
		r.log.Error("marking codes are unreadable", "path", r.opts.CodesPath, "error", err)
		return
	}
	orders, err := r.client.NewOrders(ctx)
	if err != nil {
		r.log.Warn("orders are unavailable", "error", err)
		return
	}

	var marked []wbapi.Order
	r.resetOnNewCodes(codes)

	// поставка создаётся до закрепления кодов: задание «собери в поставку» не должно
	// зависеть от того, принял ли стенд код
	if len(orders) > 0 {
		r.ensureSupplyCreated(ctx)
	}

	snap := r.store.Snapshot()
	used := usedCodes(snap.Marking)
	for _, order := range orders {
		if !order.NeedsSGTIN() || !r.allowed(order.Article) {
			continue
		}
		key := strconv.FormatInt(order.ID, 10)
		if code, ok := snap.Marking.Orders[key]; ok {
			r.ensureSupply(ctx, order.ID, code)
			continue
		}

		if snap.Marking.Failed[key] >= maxAttachAttempts {
			continue
		}
		code, ok := pick(codes, used, order.SKU())
		if !ok {
			r.log.Warn("no free marking code for order",
				"order", order.ID, "article", order.Article, "sku", order.SKU())
			continue
		}
		if r.dryRun() {
			r.log.Info("[dry-run] would attach marking code", "order", order.ID, "code", maskCode(code.Raw))
			continue
		}
		if err := r.client.AttachSGTIN(ctx, order.ID, []string{code.Raw}); err != nil {
			r.noteAttachFailure(order.ID, err)
			continue
		}
		used[code.Raw] = true
		r.remember(order.ID, code.Raw)
		marked = append(marked, order)
		r.log.Info("marking code attached", "order", order.ID, "article", order.Article, "code", maskCode(code.Raw))
		r.ensureSupply(ctx, order.ID, code.Raw)
	}
	r.reportStatuses(ctx, marked)
}

// ensureSupplyCreated создаёт поставку один раз и возвращает её id.
func (r *Runner) ensureSupplyCreated(ctx context.Context) string {
	snap := r.store.Snapshot()
	if snap.Marking.SupplyID != "" {
		return snap.Marking.SupplyID
	}
	if r.dryRun() {
		return ""
	}
	created, err := r.client.CreateSupply(ctx, r.opts.SupplyName)
	if err != nil {
		r.log.Error("supply was not created", "error", err)
		return ""
	}
	if err := r.store.Update(func(st *state.State) { st.Marking.SupplyID = created }); err != nil {
		r.log.Error("supply id not saved", "error", err)
	}
	r.log.Info("supply created", "supply", created, "name", r.opts.SupplyName)
	return created
}

// reportStatuses показывает, что WB думает о заданиях: единственный доступный способ
// увидеть, попало ли задание в поставку, когда чтения состава поставки нет.
func (r *Runner) reportStatuses(ctx context.Context, orders []wbapi.Order) {
	ids := make([]int64, 0, len(orders))
	for _, order := range orders {
		ids = append(ids, order.ID)
	}
	if len(ids) == 0 {
		return
	}
	statuses, err := r.client.OrderStatuses(ctx, ids)
	if err != nil {
		r.log.Warn("order statuses are unavailable", "error", err)
		return
	}
	for _, order := range orders {
		status, ok := statuses[order.ID]
		if !ok {
			continue
		}
		// задание попало в поставку — значит требования к закреплению кода могли выполниться,
		// и прошлый отказ стоит повторить: счётчик попыток обнуляется
		if status.SupplierStatus != "new" {
			r.resetFailures(order.ID)
		}
		r.log.Info("marked order status",
			"order", order.ID, "article", order.Article,
			"supplier_status", status.SupplierStatus, "wb_status", status.WBStatus,
			"transferable", status.IsTransferable)
	}
}

// ensureSupply создаёт поставку один раз и складывает в неё задания с закреплёнными кодами.
func (r *Runner) ensureSupply(ctx context.Context, orderID int64, code string) {
	if r.dryRun() {
		return
	}
	supplyID := r.ensureSupplyCreated(ctx)
	if supplyID == "" {
		return
	}
	snap := r.store.Snapshot()

	for _, id := range snap.Marking.Attached {
		if id == orderID {
			return
		}
	}
	if r.supplyUnsupported {
		return
	}
	if err := r.client.AddOrderToSupply(ctx, supplyID, orderID); err != nil {
		if errors.Is(err, wbapi.ErrNoSupplyRoute) {
			r.supplyUnsupported = true
			r.log.Warn("stand has no route to put an order into a supply: codes are attached, orders stay in new",
				"supply", supplyID, "order", orderID, "error", err)
			return
		}
		r.log.Error("order was not added to supply", "order", orderID, "supply", supplyID, "error", err)
		return
	}
	if err := r.store.Update(func(st *state.State) {
		st.Marking.Attached = append(st.Marking.Attached, orderID)
	}); err != nil {
		r.log.Error("supply membership not saved", "error", err)
	}
	r.log.Info("order added to supply", "order", orderID, "supply", supplyID, "code", maskCode(code))
}

// resetOnNewCodes: если файл кодов обновили, прошлые отказы могли устареть.
func (r *Runner) resetOnNewCodes(codes []Code) {
	digest := sha256.New()
	for _, code := range codes {
		fmt.Fprintf(digest, "%s;", code.Raw)
	}
	hash := hex.EncodeToString(digest.Sum(nil))[:16]
	if hash == r.codesHash {
		return
	}
	first := r.codesHash == ""
	r.codesHash = hash
	if first {
		return
	}
	if err := r.store.Update(func(st *state.State) { st.Marking.Failed = nil }); err != nil {
		r.log.Error("marking failure counters not reset", "error", err)
		return
	}
	r.log.Info("marking codes changed, previous failures are retried", "codes", len(codes))
}

// resetFailures возвращает задание в работу, когда его состояние изменилось.
func (r *Runner) resetFailures(orderID int64) {
	key := strconv.FormatInt(orderID, 10)
	reset := false
	if err := r.store.Update(func(st *state.State) {
		if st.Marking.Failed[key] > 0 {
			delete(st.Marking.Failed, key)
			reset = true
		}
	}); err != nil {
		r.log.Error("marking failure counter not reset", "error", err)
		return
	}
	if reset {
		r.log.Info("order changed state, marking code will be retried", "order", orderID)
	}
}

// maxAttachAttempts ограничивает повторы: WB объяснил отказ, повторять его бессмысленно.
const maxAttachAttempts = 3

func (r *Runner) noteAttachFailure(orderID int64, err error) {
	key := strconv.FormatInt(orderID, 10)
	attempts := 0
	if uerr := r.store.Update(func(st *state.State) {
		if st.Marking.Failed == nil {
			st.Marking.Failed = map[string]int{}
		}
		st.Marking.Failed[key]++
		attempts = st.Marking.Failed[key]
	}); uerr != nil {
		r.log.Error("marking failure not saved", "error", uerr)
	}
	if attempts >= maxAttachAttempts {
		r.log.Error("marking code was not attached, giving up until restart",
			"order", orderID, "attempts", attempts, "error", err)
		return
	}
	r.log.Warn("marking code was not attached, will retry", "order", orderID, "attempts", attempts, "error", err)
}

func (r *Runner) remember(orderID int64, code string) {
	key := strconv.FormatInt(orderID, 10)
	if err := r.store.Update(func(st *state.State) {
		if st.Marking.Orders == nil {
			st.Marking.Orders = map[string]string{}
		}
		st.Marking.Orders[key] = code
	}); err != nil {
		r.log.Error("marking state not saved", "error", err)
	}
}

// маркируем только товары из списка: остальные задания не наше дело.
func (r *Runner) allowed(article string) bool {
	if len(r.opts.Articles) == 0 {
		return true
	}
	for _, want := range r.opts.Articles {
		if strings.EqualFold(strings.TrimSpace(want), article) {
			return true
		}
	}
	return false
}

func usedCodes(m state.Marking) map[string]bool {
	used := make(map[string]bool, len(m.Orders))
	for _, code := range m.Orders {
		used[code] = true
	}
	return used
}

// код подходит заданию, только если его GTIN совпадает с баркодом задания:
// код от другого размера WB не примет, а подбирать «на глаз» нельзя.
func pick(codes []Code, used map[string]bool, sku string) (Code, bool) {
	for _, code := range codes {
		if used[code.Raw] {
			continue
		}
		if sku != "" && code.Barcode == sku {
			return code, true
		}
	}
	return Code{}, false
}

// ReadCodes читает файл выгрузки Честного знака: по одному коду в строке.
func ReadCodes(path string) ([]Code, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
	codes := make([]Code, 0, len(lines))
	for _, line := range lines {
		raw := strings.TrimSpace(line)
		if raw == "" {
			continue
		}
		codes = append(codes, Code{Raw: raw, Barcode: BarcodeFromCode(raw)})
	}
	return codes, nil
}

// BarcodeFromCode достаёт GTIN из кода: 01 + 14 цифр, дальше серийный номер и криптохвост.
func BarcodeFromCode(raw string) string {
	if len(raw) < 16 || !strings.HasPrefix(raw, "01") {
		return ""
	}
	gtin := raw[2:16]
	for _, r := range gtin {
		if r < '0' || r > '9' {
			return ""
		}
	}
	return strings.TrimLeft(gtin, "0")
}

// код в логе виден частично: целиком он нужен только WB.
func maskCode(raw string) string {
	if len(raw) <= 12 {
		return raw
	}
	return raw[:8] + "…" + raw[len(raw)-4:]
}
