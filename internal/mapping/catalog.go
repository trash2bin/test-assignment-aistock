// Пакет mapping сопоставляет баркоды выгрузки с размерами карточек WB и сводит конфликты остатков.
package mapping

import (
	"sort"
	"time"

	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

// один баркод каталога вместе с размером, к которому он привязан.
type Entry struct {
	ChrtID     int64
	NmID       int64
	VendorCode string
	Barcode    string
	TechSize   string
}

// два индекса над одним и тем же набором: поиск по баркоду для сопоставления
// и поиск по chrtId для отчётов и обнуления.
type Catalog struct {
	FetchedAt time.Time
	ByBarcode map[string]Entry
	ByChrtID  map[int64]Entry
	Cards     int
	Skus      int
	Conflicts []string
}

func NewCatalog() *Catalog {
	return &Catalog{
		ByBarcode: map[string]Entry{},
		ByChrtID:  map[int64]Entry{},
	}
}

// накапливает страницы каталога. Один и тот же баркод на двух размерах — ошибка данных WB:
// первый выигрывает, второй попадает в конфликты и показывается в интерфейсе.
func (c *Catalog) Add(cards []wbapi.Card) {
	for _, card := range cards {
		c.Cards++
		for _, size := range card.Sizes {
			entry := Entry{
				ChrtID:     size.ChrtID,
				NmID:       card.NmID,
				VendorCode: card.VendorCode,
				TechSize:   size.TechSize,
			}
			primary := ""
			for _, sku := range size.SKUs {
				if sku == "" {
					continue
				}
				c.Skus++
				if existing, ok := c.ByBarcode[sku]; ok {
					if existing.ChrtID != size.ChrtID {
						c.Conflicts = append(c.Conflicts, sku)
					}
					continue
				}
				byBarcode := entry
				byBarcode.Barcode = sku
				c.ByBarcode[sku] = byBarcode
				if primary == "" || sku < primary {
					primary = sku
				}
			}
			entry.Barcode = primary
			if _, ok := c.ByChrtID[size.ChrtID]; !ok {
				c.ByChrtID[size.ChrtID] = entry
			}
		}
	}
}

func (c *Catalog) SortedConflicts() []string {
	out := append([]string(nil), c.Conflicts...)
	sort.Strings(out)
	return out
}

// переводит каталог в вид, пригодный для хранения в состоянии.
func (c *Catalog) Items() []state.CatalogItem {
	items := make([]state.CatalogItem, 0, len(c.ByBarcode))
	for _, entry := range c.ByBarcode {
		items = append(items, state.CatalogItem{
			ChrtID:     entry.ChrtID,
			NmID:       entry.NmID,
			VendorCode: entry.VendorCode,
			Barcode:    entry.Barcode,
			TechSize:   entry.TechSize,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].ChrtID != items[j].ChrtID {
			return items[i].ChrtID < items[j].ChrtID
		}
		return items[i].Barcode < items[j].Barcode
	})
	return items
}

// поднимает каталог из состояния: нужен, когда WB недоступен, а отправлять по кэшу можно.
func FromItems(items []state.CatalogItem, fetchedAt time.Time) *Catalog {
	c := NewCatalog()
	c.FetchedAt = fetchedAt
	for _, item := range items {
		entry := Entry{
			ChrtID:     item.ChrtID,
			NmID:       item.NmID,
			VendorCode: item.VendorCode,
			Barcode:    item.Barcode,
			TechSize:   item.TechSize,
		}
		if _, ok := c.ByChrtID[item.ChrtID]; !ok {
			c.ByChrtID[item.ChrtID] = entry
		}
		if item.Barcode != "" {
			if _, ok := c.ByBarcode[item.Barcode]; !ok {
				c.ByBarcode[item.Barcode] = entry
			}
		}
	}
	c.Skus = len(items)
	c.Cards = len(c.ByChrtID)
	return c
}

func (c *Catalog) Empty() bool {
	return c == nil || len(c.ByBarcode) == 0
}
