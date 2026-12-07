package ingest

import "testing"

const twoWarehouses = "баркод;склад;остаток\r\n" +
	"1111111111111;Основной;5\r\n" +
	"2222222222222;Реутов;7\r\n" +
	"1111111111111;Реутов;3\r\n"

func TestParseKeepsWarehousesApart(t *testing.T) {
	snap := mustParse(t, writeTemp(t, "w.csv", twoWarehouses), Options{})

	if len(snap.Positions) != 3 {
		t.Fatalf("позиций %d, ожидалось 3: один баркод на двух складах не должен схлопнуться", len(snap.Positions))
	}
	byWarehouse := map[string]int{}
	for _, position := range snap.Positions {
		byWarehouse[position.Warehouse] += position.Amount
	}
	if byWarehouse["Основной"] != 5 || byWarehouse["Реутов"] != 10 {
		t.Fatalf("остатки по складам %v, ожидалось Основной=5 Реутов=10", byWarehouse)
	}
}

func TestParseFiltersForeignWarehouse(t *testing.T) {
	snap := mustParse(t, writeTemp(t, "w.csv", twoWarehouses), Options{
		WarehouseAlias:  "Реутов",
		KnownWarehouses: []string{"Основной", "Реутов"},
	})

	if len(snap.Positions) != 2 {
		t.Fatalf("позиций %d, ожидалось 2 только по Реутову", len(snap.Positions))
	}
	for _, position := range snap.Positions {
		if position.Warehouse != "Реутов" {
			t.Fatalf("чужая позиция в снапшоте: %+v", position)
		}
	}
	if snap.Rows != 2 {
		t.Fatalf("строк %d, ожидалось 2: чужие строки не считаются", snap.Rows)
	}
}

func TestParseReportsUnknownWarehouse(t *testing.T) {
	content := "баркод;склад;остаток\r\n1111111111111;Чужой склад;5\r\n2222222222222;Реутов;7\r\n"
	snap := mustParse(t, writeTemp(t, "w.csv", content), Options{
		KnownWarehouses: []string{"Основной", "Реутов"},
	})

	if len(snap.Positions) != 1 {
		t.Fatalf("позиций %d, ожидалась 1: неизвестный склад не отправляется никуда", len(snap.Positions))
	}
	if snap.Warnings() == 0 {
		t.Fatal("неизвестный склад должен попасть в отчёт")
	}
	if snap.BadRows != 0 {
		t.Fatalf("битых строк %d: неизвестный склад не делает выгрузку недостоверной", snap.BadRows)
	}
}

func TestParseOldExportGoesToDefaultWarehouse(t *testing.T) {
	content := "баркод;остаток\r\n1111111111111;5\r\n"
	snap := mustParse(t, writeTemp(t, "w.csv", content), Options{
		WarehouseAlias:   "Основной",
		KnownWarehouses:  []string{"Основной", "Реутов"},
		DefaultWarehouse: true,
	})

	if len(snap.Positions) != 1 || snap.Positions[0].Warehouse != "" {
		t.Fatalf("выгрузка без колонки склада должна идти на основной склад: %+v", snap.Positions)
	}
}

func TestParseNoRowsForWarehouseIsNotEmptyExport(t *testing.T) {
	content := "баркод;склад;остаток\r\n1111111111111;Основной;5\r\n"
	snap := mustParse(t, writeTemp(t, "w.csv", content), Options{
		WarehouseAlias:  "Реутов",
		KnownWarehouses: []string{"Основной", "Реутов"},
	})

	if !snap.NoRowsForWarehouse {
		t.Fatal("отсутствие строк склада должно быть отдельным случаем")
	}
	if snap.Empty {
		t.Fatal("это не пустая выгрузка: обнулять склад из-за неё нельзя")
	}
}
