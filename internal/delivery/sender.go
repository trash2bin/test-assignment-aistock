// Отправка в WB: сначала порция целиком, при неатрибутируемом отказе — поиск плохой позиции
// делением пополам. 409 сервер атрибутирует сам, поэтому дробления не требует.
package delivery

import (
	"context"
	"log/slog"

	"stocksync/internal/wbapi"
)

type WBSender struct {
	client *wbapi.Client
	log    *slog.Logger
	limit  int
	left   int
}

func NewWBSender(client *wbapi.Client, log *slog.Logger, isolationBudget int) *WBSender {
	return &WBSender{client: client, log: log, limit: isolationBudget, left: isolationBudget}
}

// ResetBudget открывает бюджет изоляции заново: он считается на проход, а не на батч.
func (s *WBSender) ResetBudget() {
	s.left = s.limit
}

// состояние одного поиска: бюджет запросов и половины, отложенные до конца.
type isolation struct {
	budget   int
	deferred []wbapi.StockItem
	onSpend  func(int)
}

func (s *WBSender) Send(ctx context.Context, warehouse int64, items []wbapi.StockItem) (wbapi.Outcome, error) {
	iso := &isolation{budget: s.left, onSpend: func(spent int) { s.left -= spent }}
	out, err := s.send(ctx, warehouse, items, iso)
	if err != nil || len(iso.deferred) == 0 {
		return out, err
	}

	rest, restErr := s.client.SetStocks(ctx, warehouse, iso.deferred)
	if restErr != nil {
		if apiErr, ok := wbapi.AsAPIError(restErr); ok && apiErr.IsAuth() {
			return out, restErr
		}
		s.log.Warn("deferred halves rejected, they go to retry", "items", len(iso.deferred), "error", restErr)
		out.Failed = append(out.Failed, chrtIDs(iso.deferred)...)
		out.Requests++
		return out, nil
	}
	return mergeOutcomes(out, rest), nil
}

// не возвращает ошибку на временный отказ: такие позиции попадают в Failed и уходят
// в повтор. Ошибка означает, что отправлять дальше нельзя.
func (s *WBSender) send(ctx context.Context, warehouse int64, items []wbapi.StockItem, iso *isolation) (wbapi.Outcome, error) {
	out, err := s.client.SetStocks(ctx, warehouse, items)
	if err == nil {
		return out, nil
	}

	apiErr, ok := wbapi.AsAPIError(err)
	if !ok {
		s.log.Warn("batch failed without wb status, will retry", "items", len(items), "error", err)
		return wbapi.Outcome{Failed: chrtIDs(items), Requests: 1}, nil
	}
	if apiErr.IsAuth() {
		return out, err
	}
	if apiErr.NeedsSplit() && len(items) > 1 && iso.budget > 0 {
		merged, splitErr := s.isolate(ctx, warehouse, items, iso)
		merged.Requests++
		return merged, splitErr
	}

	s.log.Warn("batch rejected, will retry", "items", len(items), "status", apiErr.Status, "error", err)
	return wbapi.Outcome{Failed: chrtIDs(items), Requests: 1}, nil
}

// проверяет первую половину. Если она чистая, проблема во второй, и туда идёт
// следующий запрос. Если нет — вторая половина откладывается и уходит одной порцией в конце,
// поэтому один плохой товар стоит около log2(размера) запросов, а не двух на уровень.
func (s *WBSender) isolate(ctx context.Context, warehouse int64, items []wbapi.StockItem, iso *isolation) (wbapi.Outcome, error) {
	iso.budget--
	iso.onSpend(1)
	middle := len(items) / 2

	first, err := s.send(ctx, warehouse, items[:middle], iso)
	if err != nil {
		return first, err
	}
	if len(first.Failed) > 0 {
		iso.deferred = append(iso.deferred, items[middle:]...)
		return first, nil
	}

	second, err := s.send(ctx, warehouse, items[middle:], iso)
	if err != nil {
		return mergeOutcomes(first, second), err
	}
	if iso.budget == 0 {
		s.log.Warn("isolation budget exhausted, the rest goes to retry", "items", len(second.Failed))
	}
	return mergeOutcomes(first, second), nil
}

func mergeOutcomes(left, right wbapi.Outcome) wbapi.Outcome {
	merged := wbapi.Outcome{
		Applied:  append(append([]int64(nil), left.Applied...), right.Applied...),
		Failed:   append(append([]int64(nil), left.Failed...), right.Failed...),
		Requests: left.Requests + right.Requests,
	}
	if left.Rejected != nil || right.Rejected != nil {
		merged.Rejected = make(map[int64]string, len(left.Rejected)+len(right.Rejected))
		for chrtID, reason := range left.Rejected {
			merged.Rejected[chrtID] = reason
		}
		for chrtID, reason := range right.Rejected {
			merged.Rejected[chrtID] = reason
		}
	}
	return merged
}

func chrtIDs(items []wbapi.StockItem) []int64 {
	ids := make([]int64, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.ChrtID)
	}
	return ids
}
