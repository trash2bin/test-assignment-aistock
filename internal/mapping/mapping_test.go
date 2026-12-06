package mapping

import (
	"testing"
	"time"

	"stocksync/internal/ingest"
	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

func sampleCards() []wbapi.Card {
	return []wbapi.Card{
		{
			NmID: 1, VendorCode: "A-1",
			Sizes: []wbapi.CardSize{
				{ChrtID: 100, TechSize: "S", SKUs: []string{"2000000000001", "2000000000018"}},
				{ChrtID: 101, TechSize: "M", SKUs: []string{"2000000000002"}},
			},
		},
		{
			NmID: 2, VendorCode: "A-2",
			Sizes: []wbapi.CardSize{
				{ChrtID: 102, TechSize: "0", SKUs: []string{"2000000000003", ""}},
			},
		},
	}
}

func TestCatalogIndexes(t *testing.T) {
	c := NewCatalog()
	c.Add(sampleCards())

	if c.Cards != 2 {
		t.Errorf("карточек = %d", c.Cards)
	}
	if c.Skus != 4 {
		t.Errorf("баркодов = %d, ожидалось 4", c.Skus)
	}
	entry, ok := c.ByBarcode["2000000000018"]
	if !ok || entry.ChrtID != 100 || entry.VendorCode != "A-1" {
		t.Errorf("баркод второго размера: %+v", entry)
	}
	if _, ok := c.ByChrtID[102]; !ok {
		t.Error("chrtId 102 не попал в индекс")
	}
	if len(c.Conflicts) != 0 {
		t.Errorf("конфликтов быть не должно: %v", c.Conflicts)
	}
}

func TestCatalogDuplicateBarcodeKeepsFirst(t *testing.T) {
	cards := []wbapi.Card{
		{NmID: 1, Sizes: []wbapi.CardSize{{ChrtID: 100, SKUs: []string{"2000000000001"}}}},
		{NmID: 2, Sizes: []wbapi.CardSize{{ChrtID: 200, SKUs: []string{"2000000000001"}}}},
	}
	c := NewCatalog()
	c.Add(cards)

	if got := c.ByBarcode["2000000000001"].ChrtID; got != 100 {
		t.Errorf("оставлен chrtId %d, ожидался первый 100", got)
	}
	if len(c.Conflicts) != 1 || c.Conflicts[0] != "2000000000001" {
		t.Errorf("конфликт не зафиксирован: %v", c.Conflicts)
	}
}

func TestCatalogRoundTripThroughState(t *testing.T) {
	c := NewCatalog()
	c.Add(sampleCards())

	restored := FromItems(c.Items(), time.Now())
	if restored.Empty() {
		t.Fatal("каталог не восстановился")
	}
	if got := restored.ByBarcode["2000000000003"].ChrtID; got != 102 {
		t.Errorf("chrtId = %d", got)
	}
	if len(restored.ByBarcode) != len(c.ByBarcode) {
		t.Errorf("баркодов = %d, ожидалось %d", len(restored.ByBarcode), len(c.ByBarcode))
	}
}

func TestMapUnmappedAndDesired(t *testing.T) {
	c := NewCatalog()
	c.Add(sampleCards())

	positions := []ingest.Position{
		{Barcode: "2000000000001", Amount: 5},
		{Barcode: "2000000000002", Amount: 7},
		{Barcode: "2999999999999", Amount: 1},
		{Barcode: "2888888888888", Amount: 2},
	}
	res := Map(positions, c, ingest.DupMin)

	if len(res.Desired) != 2 {
		t.Errorf("сопоставлено %d позиций, ожидалось 2", len(res.Desired))
	}
	if res.Desired[100] != 5 || res.Desired[101] != 7 {
		t.Errorf("остатки: %+v", res.Desired)
	}
	if len(res.Unmapped) != 2 {
		t.Fatalf("несопоставлено %d, ожидалось 2", len(res.Unmapped))
	}
	if res.Unmapped[0] != "2888888888888" || res.Unmapped[1] != "2999999999999" {
		t.Errorf("несопоставленные не отсортированы: %v", res.Unmapped)
	}
}

func TestMapConflictsFollowPolicy(t *testing.T) {
	c := NewCatalog()
	c.Add([]wbapi.Card{{
		NmID: 1,
		Sizes: []wbapi.CardSize{
			{ChrtID: 500, SKUs: []string{"2000000000001", "2000000000002"}},
		},
	}})

	positions := []ingest.Position{
		{Barcode: "2000000000001", Amount: 9},
		{Barcode: "2000000000002", Amount: 4},
	}

	cases := map[string]int{
		ingest.DupMin:  4,
		ingest.DupMax:  9,
		ingest.DupLast: 4,
		ingest.DupSum:  13,
	}
	for policy, want := range cases {
		t.Run(policy, func(t *testing.T) {
			res := Map(positions, c, policy)
			if got := res.Desired[500]; got != want {
				t.Errorf("остаток = %d, ожидалось %d", got, want)
			}
			if len(res.Conflicts) != 1 {
				t.Fatalf("конфликтов = %d", len(res.Conflicts))
			}
			conflict := res.Conflicts[0]
			if conflict.ChrtID != 500 || conflict.Chosen != want || conflict.Policy != policy {
				t.Errorf("конфликт: %+v", conflict)
			}
			if len(conflict.Barcodes) != 2 || len(conflict.Amounts) != 2 {
				t.Errorf("в конфликте не все баркоды: %+v", conflict)
			}
		})
	}
}

func TestMapEmptyCatalog(t *testing.T) {
	res := Map([]ingest.Position{{Barcode: "2000000000001", Amount: 1}}, nil, ingest.DupMin)
	if len(res.Desired) != 0 {
		t.Errorf("без каталога отправлять нечего: %+v", res.Desired)
	}
}

func TestItemsAreSorted(t *testing.T) {
	c := NewCatalog()
	c.Add(sampleCards())
	items := c.Items()

	for i := 1; i < len(items); i++ {
		prev, cur := items[i-1], items[i]
		if prev.ChrtID > cur.ChrtID {
			t.Fatalf("порядок нарушен: %+v", items)
		}
		if prev.ChrtID == cur.ChrtID && prev.Barcode > cur.Barcode {
			t.Fatalf("баркоды не отсортированы: %+v", items)
		}
	}
}

func TestFromItemsKeepsEmptyBarcodeOut(t *testing.T) {
	items := []state.CatalogItem{
		{ChrtID: 1, Barcode: "2000000000001"},
		{ChrtID: 2, Barcode: ""},
	}
	c := FromItems(items, time.Now())
	if _, ok := c.ByBarcode[""]; ok {
		t.Error("пустой баркод попал в индекс")
	}
}

func TestCatalogKeepsBarcodeOnSize(t *testing.T) {
	catalog := NewCatalog()
	catalog.Add([]wbapi.Card{{
		NmID:       1,
		VendorCode: "TS-1",
		Sizes: []wbapi.CardSize{{
			ChrtID: 11,
			SKUs:   []string{"2000000000011", "2000000000012"},
		}},
	}})

	entry, ok := catalog.ByChrtID[11]
	if !ok || entry.Barcode != "2000000000011" {
		t.Fatalf("size must keep its first barcode: %+v", entry)
	}
	if len(catalog.ByBarcode) != 2 {
		t.Fatalf("both barcodes must be indexed, got %d", len(catalog.ByBarcode))
	}
}

func TestMapNoConflictWhenAmountsAgree(t *testing.T) {
	catalog := FromItems(nil, time.Time{})
	catalog.Add(sampleCards())

	result := Map([]ingest.Position{
		{Barcode: "2000000000001", Amount: 7},
		{Barcode: "2000000000018", Amount: 7},
	}, catalog, ingest.DupMin)

	if len(result.Conflicts) != 0 {
		t.Fatalf("одинаковые остатки у баркодов одного размера — не конфликт: %+v", result.Conflicts)
	}
	if result.Desired[100] != 7 {
		t.Fatalf("остаток размера 100 = %d", result.Desired[100])
	}
}

func TestCatalogBarcodeIsStableAcrossRoundTrip(t *testing.T) {
	fetched := NewCatalog()
	// порядок SKU в ответе API не гарантирован: баркод не должен зависеть от него
	fetched.Add([]wbapi.Card{{
		NmID: 9,
		Sizes: []wbapi.CardSize{{
			ChrtID: 100,
			SKUs:   []string{"2000000000018", "2000000000001"},
		}},
	}})

	restored := FromItems(fetched.Items(), time.Now())
	got := restored.ByChrtID[100].Barcode
	want := fetched.ByChrtID[100].Barcode
	if got != want {
		t.Fatalf("баркод размера 100 меняется после перезапуска: %q вместо %q", got, want)
	}
}
