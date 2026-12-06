// Сведение снапшота с каталогом: что отправлять, что не сопоставлено и где остатки конфликтуют.
package mapping

import (
	"sort"

	"stocksync/internal/ingest"
)

// несколько баркодов одного размера дают разные остатки. Такое бывает в жизни:
// 30 размеров на стенде имеют по два баркода с расхождением. Политика решает, какой остаток пойдёт в WB.
type Conflict struct {
	ChrtID   int64
	Barcodes []string
	Amounts  []int
	Chosen   int
	Policy   string
}

// итог сопоставления одного снапшота.
type Result struct {
	Desired   map[int64]int
	Unmapped  []string
	Conflicts []Conflict
}

type candidate struct {
	barcode string
	amount  int
}

func Map(positions []ingest.Position, catalog *Catalog, policy string) Result {
	res := Result{Desired: make(map[int64]int, len(positions))}
	if catalog.Empty() {
		return res
	}

	byChrt := make(map[int64][]candidate, len(positions))
	order := make([]int64, 0, len(positions))

	for _, position := range positions {
		entry, ok := catalog.ByBarcode[position.Barcode]
		if !ok {
			res.Unmapped = append(res.Unmapped, position.Barcode)
			continue
		}
		if _, seen := byChrt[entry.ChrtID]; !seen {
			order = append(order, entry.ChrtID)
		}
		byChrt[entry.ChrtID] = append(byChrt[entry.ChrtID], candidate{
			barcode: position.Barcode,
			amount:  position.Amount,
		})
	}

	for _, chrtID := range order {
		list := byChrt[chrtID]
		chosen := chooseAmount(list, policy)
		res.Desired[chrtID] = chosen

		// расхождение фиксируем только когда остатки разные: согласованные баркоды — норма
		if len(list) > 1 && disagree(list) {
			conflict := Conflict{ChrtID: chrtID, Chosen: chosen, Policy: policy}
			for _, item := range list {
				conflict.Barcodes = append(conflict.Barcodes, item.barcode)
				conflict.Amounts = append(conflict.Amounts, item.amount)
			}
			res.Conflicts = append(res.Conflicts, conflict)
		}
	}

	sort.Strings(res.Unmapped)
	sort.Slice(res.Conflicts, func(i, j int) bool { return res.Conflicts[i].ChrtID < res.Conflicts[j].ChrtID })
	return res
}

func disagree(list []candidate) bool {
	for _, item := range list[1:] {
		if item.amount != list[0].amount {
			return true
		}
	}
	return false
}

func chooseAmount(list []candidate, policy string) int {
	if len(list) == 0 {
		return 0
	}
	switch policy {
	case ingest.DupLast:
		return list[len(list)-1].amount
	case ingest.DupMax:
		best := list[0].amount
		for _, item := range list[1:] {
			best = max(best, item.amount)
		}
		return best
	case ingest.DupSum:
		sum := 0
		for _, item := range list {
			sum += item.amount
		}
		return sum
	default:
		best := list[0].amount
		for _, item := range list[1:] {
			best = min(best, item.amount)
		}
		return best
	}
}
