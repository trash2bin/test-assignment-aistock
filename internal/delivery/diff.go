// Пакет delivery ведёт проходы синхронизации: сравнивает выгрузку с отправленным,
// ставит расхождения в очередь по приоритетам и отдаёт их отправителю порциями.
package delivery

import "sort"

// расхождение между желаемым остатком и тем, что WB подтвердил в прошлый раз.
type Change struct {
	ChrtID  int64
	Barcode string
	Amount  int
}

// отдаёт позиции, которые нужно отправить: совпадающие не попадают в план,
// поэтому неизменный файл не порождает ни одного запроса.
func Diff(desired map[int64]int, sent map[int64]int, barcodes map[int64]string) []Change {
	changes := make([]Change, 0, len(desired))
	for chrtID, amount := range desired {
		if confirmed, ok := sent[chrtID]; ok && confirmed == amount {
			continue
		}
		changes = append(changes, Change{ChrtID: chrtID, Barcode: barcodes[chrtID], Amount: amount})
	}
	sort.Slice(changes, func(i, j int) bool { return changes[i].ChrtID < changes[j].ChrtID })
	return changes
}
