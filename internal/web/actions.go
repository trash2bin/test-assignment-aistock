// Действия человека: проверка доступа, внеплановый проход, подтверждение записи,
// повтор неуспешных и обновление каталога.
package web

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"stocksync/internal/delivery"
	"stocksync/internal/mapping"
	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

const (
	ActionCheck   = "check"
	ActionPass    = "pass"
	ActionConfirm = "confirm"
	ActionRetry   = "retry"
	ActionCatalog = "catalog"

	// сколько размеров читать при проверке доступа: цель — доступ, а не инвентаризация
	checkSample = 5
)

var actionTitles = map[string]string{
	ActionCheck:   "Проверка доступа к WB",
	ActionPass:    "Проход по кнопке",
	ActionConfirm: "Подтверждение записи",
	ActionRetry:   "Повтор неуспешных",
	ActionCatalog: "Обновление каталога",
}

type Actions struct {
	Runner      *delivery.Runner
	Client      *wbapi.Client
	Store       *state.Store
	Refresher   *mapping.Refresher
	WarehouseID int64
	// Locked — запись запрещена настройкой DRY_RUN=true: кнопка не имеет права её перебивать
	Locked bool
	Log    *slog.Logger
}

// название действия нужно и тогда, когда сами действия отключены.
func actionTitle(kind string) (string, bool) {
	title, ok := actionTitles[kind]
	return title, ok
}

func (a *Actions) Run(ctx context.Context, kind string) (string, []OpDetail, error) {
	switch kind {
	case ActionCheck:
		return a.check(ctx)
	case ActionPass:
		return a.pass(ctx)
	case ActionConfirm:
		return a.confirm()
	case ActionRetry:
		return a.retry()
	case ActionCatalog:
		return a.catalog(ctx)
	default:
		return "", nil, fmt.Errorf("unknown action %q", kind)
	}
}

func (a *Actions) check(ctx context.Context) (string, []OpDetail, error) {
	report := a.Client.Check(ctx, a.WarehouseID, a.sample())

	// срок токена нужен странице, чтобы предупредить заранее, а не в день отказов
	if expiry, ok := wbapi.TokenExpiry(a.Client.Token()); ok {
		if err := a.Store.SetTokenExpiresAt(expiry); err != nil {
			a.Log.Warn("token expiry not saved", "error", err)
		}
	}

	details := make([]OpDetail, 0, len(report.Items))
	var failed []string
	for _, item := range report.Items {
		details = append(details, OpDetail{Title: item.Title, OK: item.OK, Text: item.Text})
		if !item.OK {
			failed = append(failed, item.Title)
		}
	}

	if len(failed) > 0 {
		return "проверка не пройдена: " + strings.Join(failed, ", "), details, errors.New("access check failed")
	}
	return "доступ в порядке, остатки не изменялись", details, nil
}

func (a *Actions) pass(ctx context.Context) (string, []OpDetail, error) {
	pass := a.Runner.Pass(ctx, "manual")

	message := fmt.Sprintf("изменено %d, отправлено %d, подтверждено %d, ошибок %d",
		pass.Changed, pass.Sent, pass.Verified, pass.Failed)
	if pass.DryRun {
		message += " (dry-run: в WB ничего не ушло)"
	}
	return message, nil, nil
}

func (a *Actions) confirm() (string, []OpDetail, error) {
	if a.Locked {
		return "запись выключена настройкой DRY_RUN=true: уберите её и перезапустите сервис",
			nil, errors.New("writing is locked by DRY_RUN")
	}
	if err := a.Store.Confirm(); err != nil {
		return "подтверждение не сохранено", nil, fmt.Errorf("confirm not saved: %w", err)
	}
	a.Runner.SetDryRun(false)
	a.Log.Warn("first run confirmed by operator, writing to WB is enabled")
	return "запись в WB включена", nil, nil
}

func (a *Actions) retry() (string, []OpDetail, error) {
	count, err := a.Runner.RetryFailed()
	if err != nil {
		return "очередь не обновлена", nil, fmt.Errorf("retry failed: %w", err)
	}
	if count == 0 {
		return "неуспешных позиций нет", nil, nil
	}
	return fmt.Sprintf("в очередь вернулось позиций: %d, уйдут следующим проходом", count), nil, nil
}

func (a *Actions) catalog(ctx context.Context) (string, []OpDetail, error) {
	catalog, err := a.Refresher.Refresh(ctx)
	if err != nil {
		return "каталог не обновлён", nil, fmt.Errorf("catalog refresh failed: %w", err)
	}
	return fmt.Sprintf("каталог обновлён: размеров %d, баркодов %d", len(catalog.ByChrtID), len(catalog.ByBarcode)), nil, nil
}

func (a *Actions) sample() []int64 {
	items, _ := a.Store.Catalog()
	ids := make([]int64, 0, checkSample)
	for _, item := range items {
		if len(ids) == checkSample {
			break
		}
		ids = append(ids, item.ChrtID)
	}
	return ids
}

var errNoActions = errors.New("actions are not available")
