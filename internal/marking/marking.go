// Маркировка: коды Честного знака из файла, закрепление их за сборочными заданиями
// и сборка таких заданий в поставку. Работает рядом с синхронизацией остатков.
package marking

import (
	"context"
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
	DryRun     bool
}

type Runner struct {
	opts   Options
	client *wbapi.Client
	store  *state.Store
	log    *slog.Logger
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

		code, ok := pick(codes, used, order.SKU())
		if !ok {
			r.log.Warn("no free marking code for order",
				"order", order.ID, "article", order.Article, "sku", order.SKU())
			continue
		}
		if r.opts.DryRun {
			r.log.Info("[dry-run] would attach marking code", "order", order.ID, "code", maskCode(code.Raw))
			continue
		}
		if err := r.client.AttachSGTIN(ctx, order.ID, []string{code.Raw}); err != nil {
			r.log.Error("marking code was not attached", "order", order.ID, "error", err)
			continue
		}
		used[code.Raw] = true
		r.remember(order.ID, code.Raw)
		r.log.Info("marking code attached", "order", order.ID, "article", order.Article, "code", maskCode(code.Raw))
		r.ensureSupply(ctx, order.ID, code.Raw)
	}
}

// ensureSupply создаёт поставку один раз и складывает в неё задания с закреплёнными кодами.
func (r *Runner) ensureSupply(ctx context.Context, orderID int64, code string) {
	if r.opts.DryRun {
		return
	}
	snap := r.store.Snapshot()
	supplyID := snap.Marking.SupplyID
	if supplyID == "" {
		created, err := r.client.CreateSupply(ctx, r.opts.SupplyName)
		if err != nil {
			r.log.Error("supply was not created", "error", err)
			return
		}
		supplyID = created
		if err := r.store.Update(func(st *state.State) { st.Marking.SupplyID = created }); err != nil {
			r.log.Error("supply id not saved", "error", err)
		}
		r.log.Info("supply created", "supply", created)
	}

	for _, id := range snap.Marking.Attached {
		if id == orderID {
			return
		}
	}
	if err := r.client.AddOrderToSupply(ctx, supplyID, orderID); err != nil {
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
