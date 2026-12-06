// Каталог карточек: курсорная пагинация content API и построение соответствия баркод → размер.
package wbapi

import (
	"context"
	"fmt"
	"net/http"
)

const (
	cardsPageSize = 100
	maxCardsPages = 500
	cardsListPath = "/content/v2/get/cards/list?locale=ru"
)

// карточка товара в объёме, который нужен для сопоставления.
type Card struct {
	NmID       int64      `json:"nmID"`
	VendorCode string     `json:"vendorCode"`
	Sizes      []CardSize `json:"sizes"`
}

type CardSize struct {
	ChrtID   int64    `json:"chrtID"`
	TechSize string   `json:"techSize"`
	SKUs     []string `json:"skus"`
}

type cardsRequest struct {
	Settings cardsSettings `json:"settings"`
}

type cardsSettings struct {
	Cursor cardsCursor `json:"cursor"`
	Filter cardsFilter `json:"filter"`
}

type cardsCursor struct {
	Limit     int    `json:"limit"`
	UpdatedAt string `json:"updatedAt,omitempty"`
	NmID      int64  `json:"nmID,omitempty"`
}

type cardsFilter struct {
	WithPhoto int `json:"withPhoto"`
}

type cardsResponse struct {
	Cards  []Card `json:"cards"`
	Cursor struct {
		UpdatedAt string `json:"updatedAt"`
		NmID      int64  `json:"nmID"`
		Total     int    `json:"total"`
	} `json:"cursor"`
}

// листает каталог курсором и отдаёт страницы вызывающему: так сервис не держит весь ответ в памяти
// и может строить соответствие по мере поступления. Курсор двигается парой (updatedAt, nmID).
func (c *Client) Cards(ctx context.Context, onPage func([]Card) error) error {
	cursor := cardsCursor{Limit: cardsPageSize}

	for page := 1; page <= maxCardsPages; page++ {
		var resp cardsResponse
		body := cardsRequest{Settings: cardsSettings{
			Cursor: cursor,
			Filter: cardsFilter{WithPhoto: -1},
		}}

		url := c.cfg.ContentURL + cardsListPath
		if err := c.doJSON(ctx, c.content, http.MethodPost, url, body, &resp); err != nil {
			return fmt.Errorf("cards page %d: %w", page, err)
		}
		if len(resp.Cards) == 0 {
			return nil
		}
		if err := onPage(resp.Cards); err != nil {
			return err
		}
		if resp.Cursor.Total < cardsPageSize {
			return nil
		}
		if resp.Cursor.UpdatedAt == "" && resp.Cursor.NmID == 0 {
			return fmt.Errorf("cards page %d: пустой курсор при полной странице", page)
		}
		cursor.UpdatedAt = resp.Cursor.UpdatedAt
		cursor.NmID = resp.Cursor.NmID
	}
	return fmt.Errorf("cards: превышено %d страниц", maxCardsPages)
}
