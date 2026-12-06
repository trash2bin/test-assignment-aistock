// Методы marketplace и common API: склады, чтение и запись остатков, проверка доступа.
package wbapi

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"time"
)

const (
	warehousesPath = "/api/v3/warehouses"
	stocksPath     = "/api/v3/stocks/%d"
	pingPath       = "/ping"
	sellerInfoPath = "/api/v1/seller-info"

	MaxBatchSize = 1000

	banAfterConsecutive = 3
	banDuration         = 60 * time.Second
	defaultPause        = time.Second
	maxRetryDelay       = 300 * time.Second
)

type Warehouse struct {
	ID       int64  `json:"id"`
	Name     string `json:"name"`
	OfficeID int64  `json:"officeId"`
}

type SellerInfo struct {
	SupplierID   string `json:"sid"`
	SupplierName string `json:"name"`
	TIN          string `json:"tin"`
	Trademark    string `json:"tradeMark"`
}

type StockItem struct {
	ChrtID int64 `json:"chrtId"`
	Amount int   `json:"amount"`
}

// разделяет применённые и отклонённые позиции: WB применяет валидные,
// даже когда часть батча отбракована.
type Outcome struct {
	Applied  []int64
	Rejected map[int64]string
	Failed   []int64
	Requests int
}

func (c *Client) Warehouses(ctx context.Context) ([]Warehouse, error) {
	var out []Warehouse
	url := c.cfg.MarketplaceURL + warehousesPath
	if err := c.doJSON(ctx, c.market, http.MethodGet, url, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) Ping(ctx context.Context) error {
	return c.doJSON(ctx, c.common, http.MethodGet, c.cfg.CommonURL+pingPath, nil, nil)
}

func (c *Client) SellerInfo(ctx context.Context) (SellerInfo, error) {
	var out SellerInfo
	url := c.cfg.CommonURL + sellerInfoPath
	if err := c.doJSON(ctx, c.common, http.MethodGet, url, nil, &out); err != nil {
		return SellerInfo{}, err
	}
	return out, nil
}

func (c *Client) Stocks(ctx context.Context, warehouse int64, chrtIDs []int64) (map[int64]int, error) {
	if len(chrtIDs) == 0 {
		return map[int64]int{}, nil
	}
	if len(chrtIDs) > MaxBatchSize {
		return nil, fmt.Errorf("read of %d chrtIds exceeds limit %d", len(chrtIDs), MaxBatchSize)
	}

	req := struct {
		ChrtIDs []int64 `json:"chrtIds"`
	}{ChrtIDs: chrtIDs}
	var out struct {
		Stocks []StockItem `json:"stocks"`
	}
	if err := c.doJSON(ctx, c.market, http.MethodPost, c.stocksURL(warehouse), req, &out); err != nil {
		return nil, err
	}

	stocks := make(map[int64]int, len(out.Stocks))
	for _, item := range out.Stocks {
		stocks[item.ChrtID] = item.Amount
	}
	return stocks, nil
}

func (c *Client) SetStocks(ctx context.Context, warehouse int64, items []StockItem) (Outcome, error) {
	if len(items) == 0 {
		return Outcome{}, nil
	}
	if len(items) > MaxBatchSize {
		return Outcome{}, fmt.Errorf("batch of %d items exceeds limit %d", len(items), MaxBatchSize)
	}

	req := struct {
		Stocks []StockItem `json:"stocks"`
	}{Stocks: items}
	err := c.doJSON(ctx, c.market, http.MethodPut, c.stocksURL(warehouse), req, nil)
	if err == nil {
		applied := make([]int64, 0, len(items))
		for _, item := range items {
			applied = append(applied, item.ChrtID)
		}
		return Outcome{Applied: applied, Requests: 1}, nil
	}

	apiErr, ok := AsAPIError(err)
	if !ok || apiErr.Status != http.StatusConflict {
		return Outcome{}, err
	}

	rejected := parseRejected(apiErr.Raw)
	if len(rejected) == 0 {
		return Outcome{}, err
	}
	out := Outcome{Rejected: rejected, Applied: make([]int64, 0, len(items)-len(rejected)), Requests: 1}
	for _, item := range items {
		if _, bad := rejected[item.ChrtID]; !bad {
			out.Applied = append(out.Applied, item.ChrtID)
		}
	}
	return out, nil
}

func (c *Client) stocksURL(warehouse int64) string {
	return fmt.Sprintf(c.cfg.MarketplaceURL+stocksPath, warehouse)
}

// Отклонённые позиции приходят в разном виде: массив объектов с причиной или массив чисел.
func parseRejected(raw []byte) map[int64]string {
	rejected := make(map[int64]string)
	var objects []struct {
		ChrtID  int64  `json:"chrtId"`
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(raw, &objects); err == nil && len(objects) > 0 {
		for _, obj := range objects {
			if obj.ChrtID == 0 {
				continue
			}
			reason := obj.Error
			if reason == "" {
				reason = obj.Message
			}
			if reason == "" {
				reason = "not found"
			}
			rejected[obj.ChrtID] = reason
		}
		return rejected
	}

	var ids []int64
	if err := json.Unmarshal(raw, &ids); err == nil {
		for _, id := range ids {
			rejected[id] = "not found"
		}
	}
	return rejected
}

func Chunks[T any](items []T, size int) [][]T {
	if size <= 0 {
		size = MaxBatchSize
	}
	if len(items) == 0 {
		return nil
	}
	chunks := make([][]T, 0, (len(items)+size-1)/size)
	for start := 0; start < len(items); start += size {
		end := min(start+size, len(items))
		chunks = append(chunks, items[start:end])
	}
	return chunks
}

// Пауза перед повтором: требование сервера важнее настройки, потолок 300 с, разброс вниз от 10%.
func RetryDelay(base, retryAfter time.Duration) time.Duration {
	delay := max(base, retryAfter)
	delay = min(delay, maxRetryDelay)
	if delay <= 0 {
		return 0
	}
	return delay - time.Duration(rand.Int64N(int64(delay)/10+1))
}

// показывает, что происходит с лимитом: интерфейс выводит это отдельным индикатором.
type RateState struct {
	Consecutive429 int
	BannedUntil    time.Time
	BlockedFor     time.Duration
}

func (c *Client) RateState() RateState {
	c.mu.Lock()
	state := RateState{Consecutive429: c.consec429, BannedUntil: c.bannedUntil}
	c.mu.Unlock()
	state.BlockedFor = max(c.market.BlockedFor(), c.content.BlockedFor())
	return state
}

func (c *Client) noteSuccess() {
	c.mu.Lock()
	c.consec429 = 0
	c.mu.Unlock()
}

func (c *Client) noteRateLimit(lim *Limiter, retryAfter time.Duration) {
	c.mu.Lock()
	c.consec429++
	consecutive := c.consec429
	c.mu.Unlock()

	pause := retryAfter
	if pause <= 0 {
		pause = defaultPause
	}
	if consecutive >= banAfterConsecutive {
		pause = max(pause, banDuration)
	}
	lim.Block(pause)

	c.mu.Lock()
	c.bannedUntil = time.Now().Add(pause)
	c.mu.Unlock()

	c.log.Warn("rate limited by wb",
		"consecutive", consecutive, "pause_s", pause.Seconds(), "ban", consecutive >= banAfterConsecutive)
}
