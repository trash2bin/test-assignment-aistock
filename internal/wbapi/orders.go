// Сборочные задания и поставки: чтение новых заданий, закрепление кодов маркировки и сборка поставки.
package wbapi

import (
	"context"
	"fmt"
	"net/http"
	"strings"
)

const (
	ordersNewPath  = "/api/v3/orders/new"
	suppliesPath   = "/api/v3/supplies"
	orderSgtinPath = "/api/v3/orders/%d/meta/sgtin"
)

// сборочное задание в объёме, нужном для маркировки.
type Order struct {
	ID           int64    `json:"id"`
	Article      string   `json:"article"`
	SKUs         []string `json:"skus"`
	ChrtID       int64    `json:"chrtId"`
	NmID         int64    `json:"nmId"`
	WarehouseID  int64    `json:"warehouseId"`
	RequiredMeta []string `json:"requiredMeta"`
	CreatedAt    string   `json:"createdAt"`
}

// WB сам говорит, какой код нужен заданию: без этого признака гадать нельзя.
func (o Order) NeedsSGTIN() bool {
	for _, meta := range o.RequiredMeta {
		if strings.EqualFold(meta, "sgtin") {
			return true
		}
	}
	return false
}

func (o Order) SKU() string {
	if len(o.SKUs) == 0 {
		return ""
	}
	return o.SKUs[0]
}

func (c *Client) NewOrders(ctx context.Context) ([]Order, error) {
	var out struct {
		Orders []Order `json:"orders"`
	}
	url := c.cfg.MarketplaceURL + ordersNewPath
	if err := c.doJSON(ctx, c.market, http.MethodGet, url, nil, &out); err != nil {
		return nil, err
	}
	return out.Orders, nil
}

// закрепляет коды Честного знака за заданием. WB принимает массив: у комплекта кодов несколько.
func (c *Client) AttachSGTIN(ctx context.Context, orderID int64, codes []string) error {
	body := struct {
		SGTINs []string `json:"sgtins"`
	}{SGTINs: codes}
	url := fmt.Sprintf(c.cfg.MarketplaceURL+orderSgtinPath, orderID)
	return c.doJSON(ctx, c.market, http.MethodPut, url, body, nil)
}

func (c *Client) CreateSupply(ctx context.Context, name string) (string, error) {
	body := struct {
		Name string `json:"name"`
	}{Name: name}
	var out struct {
		ID string `json:"id"`
	}
	url := c.cfg.MarketplaceURL + suppliesPath
	if err := c.doJSON(ctx, c.market, http.MethodPost, url, body, &out); err != nil {
		return "", err
	}
	if out.ID == "" {
		return "", fmt.Errorf("поставка создана без идентификатора")
	}
	return out.ID, nil
}

// AddOrderToSupply добавляет задание в поставку. Точный маршрут у стенда неизвестен,
// поэтому варианты перебираются по одному и рабочий запоминается до перезапуска.
func (c *Client) AddOrderToSupply(ctx context.Context, supplyID string, orderID int64) error {
	c.mu.Lock()
	variant := c.supplyAttach
	c.mu.Unlock()

	if variant > 0 {
		if err := c.attachOrder(ctx, variant, supplyID, orderID); err != nil {
			return err
		}
		return nil
	}

	var lastErr error
	for i := 1; i <= supplyAttachVariants; i++ {
		err := c.attachOrder(ctx, i, supplyID, orderID)
		if err == nil {
			c.mu.Lock()
			c.supplyAttach = i
			c.mu.Unlock()
			c.log.Info("supply attach route found", "variant", i)
			return nil
		}
		if apiErr, ok := AsAPIError(err); ok && apiErr.Status == http.StatusNotFound {
			lastErr = err
			continue
		}
		return err
	}
	return fmt.Errorf("маршрут добавления задания в поставку не найден: %w", lastErr)
}

const supplyAttachVariants = 2

func (c *Client) attachOrder(ctx context.Context, variant int, supplyID string, orderID int64) error {
	base := c.cfg.MarketplaceURL
	switch variant {
	case 1:
		url := fmt.Sprintf("%s/api/v3/supplies/%s/orders/%d", base, supplyID, orderID)
		return c.doJSON(ctx, c.market, http.MethodPatch, url, nil, nil)
	default:
		url := fmt.Sprintf("%s/api/v3/supplies/%s/orders", base, supplyID)
		body := struct {
			Orders []int64 `json:"orders"`
		}{Orders: []int64{orderID}}
		return c.doJSON(ctx, c.market, http.MethodPatch, url, body, nil)
	}
}

// поставка в ответе поставок: нужна, чтобы не создавать вторую на каждом проходе.
type Supply struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func (c *Client) Supplies(ctx context.Context) ([]Supply, error) {
	var out struct {
		Supplies []Supply `json:"supplies"`
	}
	url := c.cfg.MarketplaceURL + suppliesPath
	if err := c.doJSON(ctx, c.market, http.MethodGet, url, nil, &out); err != nil {
		return nil, err
	}
	return out.Supplies, nil
}
