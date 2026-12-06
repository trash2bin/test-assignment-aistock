package ingest

import (
	"os"
	"strings"
	"testing"
)

// realExport — настоящая выгрузка из задания. Тест фиксирует ожидаемые цифры,
// чтобы изменения парсера не проходили незаметно.
const realExport = "../../stocks.csv"

func TestRealExport(t *testing.T) {
	if _, err := os.Stat(realExport); err != nil {
		t.Skip("реальная выгрузка недоступна:", err)
	}

	snap := mustParse(t, realExport, Options{})

	if snap.Encoding != encodingUTF8 {
		t.Errorf("кодировка = %s", snap.Encoding)
	}
	if snap.Delimiter != ";" {
		t.Errorf("разделитель = %s", snap.Delimiter)
	}
	if snap.Size == 0 || snap.Hash == "" {
		t.Error("не записаны размер и хеш файла")
	}
	if snap.Rows != 3038 {
		t.Errorf("строк данных = %d, ожидалось 3038", snap.Rows)
	}
	if len(snap.Positions) != 3035 {
		t.Errorf("уникальных баркодов = %d, ожидалось 3035", len(snap.Positions))
	}
	if snap.BadRows != 5 {
		t.Errorf("битых строк = %d, ожидалось 5", snap.BadRows)
	}
	if snap.Empty || !snap.Reliable {
		t.Errorf("реальная выгрузка должна быть достоверной: empty=%t reliable=%t", snap.Empty, snap.Reliable)
	}
	if snap.BadRatio > 0.01 {
		t.Errorf("доля ошибок = %.4f, ожидалась меньше 1%%", snap.BadRatio)
	}

	got := amounts(snap)
	expected := map[string]int{
		"2036138785333": 0,   // остаток -3
		"2094663660013": 0,   // остаток -1
		"2068396139214": 0,   // остаток н/д
		"2053376106935": 0,   // пустой остаток
		"2052387139642": 12,  // остаток 12,5 усечён
		"2000170291473": 216, // дубликат 256 и 216, политика min
	}
	for barcode, want := range expected {
		amount, ok := got[barcode]
		if !ok {
			t.Errorf("баркод %s отсутствует в снапшоте", barcode)
			continue
		}
		if amount != want {
			t.Errorf("%s: остаток %d, ожидалось %d", barcode, amount, want)
		}
	}

	duplicates := 0
	for _, p := range snap.Problems {
		if strings.Contains(p.Reason, "встречается") {
			duplicates++
		}
	}
	if duplicates != 3 {
		t.Errorf("предупреждений о дубликатах = %d, ожидалось 3", duplicates)
	}
	if snap.Omitted != 0 {
		t.Errorf("отчёт обрезан без причины: %d", snap.Omitted)
	}
}
