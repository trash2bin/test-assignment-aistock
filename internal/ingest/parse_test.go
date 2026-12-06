package ingest

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf16"

	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/transform"
)

func writeTemp(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func mustParse(t *testing.T, path string, opts Options) *Snapshot {
	t.Helper()
	snap, err := Parse(path, opts)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return snap
}

func amounts(snap *Snapshot) map[string]int {
	out := make(map[string]int, len(snap.Positions))
	for _, p := range snap.Positions {
		out[p.Barcode] = p.Amount
	}
	return out
}

func TestBOMCRLFAndHeader(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "\ufeffбаркод;остаток\r\n2096645976150;5\r\n2000170291473;7\r\n")
	snap := mustParse(t, path, Options{})

	if snap.Encoding != encodingUTF8 {
		t.Errorf("кодировка = %s", snap.Encoding)
	}
	if snap.Delimiter != ";" {
		t.Errorf("разделитель = %s", snap.Delimiter)
	}
	if snap.Rows != 2 || len(snap.Positions) != 2 {
		t.Fatalf("строк %d, позиций %d", snap.Rows, len(snap.Positions))
	}
	if got := amounts(snap)["2096645976150"]; got != 5 {
		t.Errorf("остаток = %d, ожидалось 5", got)
	}
	if snap.Empty || !snap.Reliable {
		t.Errorf("снапшот помечен пустым или недостоверным: %+v", snap)
	}
}

func TestWindows1251(t *testing.T) {
	utf8Text := "баркод;остаток\n2096645976150;5\n"
	encoded, _, err := transform.Bytes(charmap.Windows1251.NewEncoder(), []byte(utf8Text))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "cp1251.csv")
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}

	snap := mustParse(t, path, Options{})
	if snap.Encoding != encodingCP1251 {
		t.Fatalf("кодировка = %s, ожидалась windows-1251", snap.Encoding)
	}
	if len(snap.Positions) != 1 || snap.Positions[0].Barcode != "2096645976150" {
		t.Fatalf("позиции: %+v", snap.Positions)
	}
	if snap.Warnings() == 0 {
		t.Error("ожидался WARN о смене кодировки")
	}
}

func TestCommaDelimiter(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "barcode,amount\n2096645976150,5\n")
	snap := mustParse(t, path, Options{})
	if snap.Delimiter != "," {
		t.Errorf("разделитель = %s", snap.Delimiter)
	}
	if got := amounts(snap)["2096645976150"]; got != 5 {
		t.Errorf("остаток = %d", got)
	}
}

func TestSpacesAndQuotes(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "баркод;остаток\n \"2096645976150\" ; 5 \n")
	snap := mustParse(t, path, Options{})
	if got := amounts(snap)["2096645976150"]; got != 5 {
		t.Errorf("баркод с пробелами и кавычками разобран как %v", amounts(snap))
	}
}

func TestNoHeader(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "2096645976150;5\n2000170291473;7\n")
	snap := mustParse(t, path, Options{})
	if snap.Rows != 2 {
		t.Errorf("строк = %d, ожидалось 2", snap.Rows)
	}
}

func TestInvalidBarcodeRejected(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "баркод;остаток\nABC-123;5\n2096645976150;3\n")
	snap := mustParse(t, path, Options{})

	if _, ok := amounts(snap)["ABC-123"]; ok {
		t.Error("битый баркод попал в снапшот")
	}
	if len(snap.Positions) != 1 {
		t.Errorf("позиций = %d, ожидалась 1", len(snap.Positions))
	}
	if snap.BadRows != 1 {
		t.Errorf("битых строк = %d, ожидалась 1", snap.BadRows)
	}
	if len(snap.Problems) == 0 || snap.Problems[0].Line != 2 {
		t.Errorf("ожидалась проблема в строке 2: %+v", snap.Problems)
	}
}

func TestShortBarcodeRejected(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "баркод;остаток\n12345;5\n")
	snap := mustParse(t, path, Options{})
	if len(snap.Positions) != 0 {
		t.Errorf("короткий баркод принят: %+v", snap.Positions)
	}
}

func TestAmountNormalization(t *testing.T) {
	cases := []struct {
		raw       string
		want      int
		wantBad   bool
		wantWarn  bool
		wantInMap bool
	}{
		{"12,5", 12, true, true, true},
		{"12.9", 12, true, true, true},
		{"н/д", 0, true, true, true},
		{"", 0, true, true, true},
		{"—", 0, true, true, true},
		{"-3", 0, true, true, true},
		{"+7", 7, false, false, true},
		{" 42 ", 42, false, false, true},
		{"1 000", 1000, false, false, true},
		// выше границы — испорченная колонка, а не остаток: такую строку пропускаем
		{"999999", 0, true, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.raw, func(t *testing.T) {
			path := writeTemp(t, "stocks.csv", "баркод;остаток\n2096645976150;"+tc.raw+"\n")
			snap := mustParse(t, path, Options{MaxAmount: 100000})

			got, ok := amounts(snap)["2096645976150"]
			if ok != tc.wantInMap {
				t.Fatalf("позиция в снапшоте: %t", ok)
			}
			if ok && got != tc.want {
				t.Errorf("остаток = %d, ожидалось %d", got, tc.want)
			}
			bad := snap.BadRows == 1
			if bad != tc.wantBad {
				t.Errorf("badRows = %d, ожидалось bad=%t", snap.BadRows, tc.wantBad)
			}
			if warned := snap.Warnings() > 0; warned != tc.wantWarn {
				t.Errorf("warn = %t, ожидалось %t: %+v", warned, tc.wantWarn, snap.Problems)
			}
		})
	}
}

func TestDuplicatePolicies(t *testing.T) {
	content := "баркод;остаток\n2096645976150;5\n2096645976150;7\n"
	want := map[string]int{DupMin: 5, DupLast: 7, DupMax: 7, DupSum: 12}

	for policy, expected := range want {
		t.Run(policy, func(t *testing.T) {
			path := writeTemp(t, "stocks.csv", content)
			snap := mustParse(t, path, Options{DuplicatePolicy: policy})

			if len(snap.Positions) != 1 {
				t.Fatalf("позиций = %d, ожидалась 1", len(snap.Positions))
			}
			if got := snap.Positions[0].Amount; got != expected {
				t.Errorf("остаток = %d, ожидалось %d", got, expected)
			}
			if len(snap.Problems) != 1 || !strings.Contains(snap.Problems[0].Reason, "встречается") {
				t.Errorf("ожидался WARN о дубликате: %+v", snap.Problems)
			}
			if !strings.Contains(snap.Problems[0].Reason, "2, 3") {
				t.Errorf("в предупреждении нет номеров строк: %s", snap.Problems[0].Reason)
			}
		})
	}
}

func TestExtraColumns(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "баркод;остаток\n2096645976150;5;комментарий\n")
	snap := mustParse(t, path, Options{})

	if got := amounts(snap)["2096645976150"]; got != 5 {
		t.Errorf("остаток = %d", got)
	}
	if snap.BadRows != 0 {
		t.Errorf("лишняя колонка не должна считаться битой строкой: %d", snap.BadRows)
	}
	if !hasReason(snap, "лишние колонки") {
		t.Errorf("нет WARN о лишних колонках: %+v", snap.Problems)
	}
}

func TestMissingColumns(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "баркод;остаток\n2096645976150\n")
	snap := mustParse(t, path, Options{})
	if len(snap.Positions) != 0 {
		t.Errorf("строка без остатка попала в снапшот: %+v", snap.Positions)
	}
	if !hasReason(snap, "нет колонки с остатком") {
		t.Errorf("нет WARN о недостающей колонке: %+v", snap.Problems)
	}
}

func TestEmptyInputs(t *testing.T) {
	t.Run("только заголовок", func(t *testing.T) {
		snap := mustParse(t, writeTemp(t, "stocks.csv", "баркод;остаток\n"), Options{})
		if !snap.Empty {
			t.Error("ожидался пустой снапшот")
		}
	})
	t.Run("нулевой размер", func(t *testing.T) {
		snap := mustParse(t, writeTemp(t, "stocks.csv", ""), Options{})
		if !snap.Empty || snap.EmptyReason == "" {
			t.Errorf("ожидался пустой снапшот с причиной: %+v", snap)
		}
	})
	t.Run("файла нет", func(t *testing.T) {
		snap := mustParse(t, filepath.Join(t.TempDir(), "absent.csv"), Options{})
		if !snap.Empty || !snap.Reliable {
			t.Errorf("отсутствие файла должно давать пустой достоверный снапшот: %+v", snap)
		}
	})
}

func TestUnreadableFileIsError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("под root права не ограничиваются")
	}
	path := writeTemp(t, "stocks.csv", "баркод;остаток\n2096645976150;5\n")
	if err := os.Chmod(path, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o600) })

	_, err := Parse(path, Options{})
	if !errors.Is(err, ErrUnreadable) {
		t.Fatalf("ожидалась ErrUnreadable, получено: %v", err)
	}
}

func TestUnreliableFileBecomesEmpty(t *testing.T) {
	content := "баркод;остаток\n2096645976150;5\nABC;1\nDEF;2\nGHI;3\n"
	snap := mustParse(t, writeTemp(t, "stocks.csv", content), Options{MaxBadRatio: 0.05})

	if snap.Reliable {
		t.Error("файл должен быть недостоверным")
	}
	if !snap.Empty {
		t.Error("недостоверный файл должен давать пустой снапшот")
	}
	if !snap.Critical() {
		t.Error("ожидалась запись уровня ERROR")
	}
}

func TestBadRatioBelowThreshold(t *testing.T) {
	content := "баркод;остаток\n2096645976150;5\n2000170291473;7\nABC;1\n"
	snap := mustParse(t, writeTemp(t, "stocks.csv", content), Options{MaxBadRatio: 0.5})

	if !snap.Reliable || snap.Empty {
		t.Errorf("при доле ниже порога файл достоверен: %+v", snap)
	}
	if snap.BadRatio <= 0 {
		t.Error("доля ошибок не посчитана")
	}
}

func TestSkipRowPolicyForAmount(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "баркод;остаток\n2096645976150;н/д\n2000170291473;7\n")
	snap := mustParse(t, path, Options{InvalidAmountPolicy: AmountSkip})

	if _, ok := amounts(snap)["2096645976150"]; ok {
		t.Error("при skip_row позиция не должна попадать в снапшот")
	}
	if got := amounts(snap)["2000170291473"]; got != 7 {
		t.Errorf("валидная позиция потерялась: %d", got)
	}
}

func TestSkipPassPolicyForBarcode(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "баркод;остаток\nABC;1\n2096645976150;5\n")
	_, err := Parse(path, Options{InvalidBarcodePolicy: BarcodeSkipPass})
	if !errors.Is(err, ErrBadBarcode) {
		t.Fatalf("ожидалась ErrBadBarcode, получено: %v", err)
	}
}

func hasReason(snap *Snapshot, substr string) bool {
	for _, p := range snap.Problems {
		if strings.Contains(p.Reason, substr) {
			return true
		}
	}
	return false
}

func TestCROnlyFileIsParsed(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "баркод;остаток\r2096645976150;5\r2000170291473;7\r")
	snap := mustParse(t, path, Options{})

	if snap.Rows != 2 || len(snap.Positions) != 2 {
		t.Fatalf("файл с переводами строк CR должен разбираться: rows = %d, позиций %d",
			snap.Rows, len(snap.Positions))
	}
	if snap.Empty {
		t.Fatal("непустой файл не должен считаться пустой выгрузкой")
	}
}

// в выгрузке смешаны CRLF и одиночный CR: строки не должны склеиваться,
// иначе остаток одной позиции уезжает в баркод следующей.
func TestMixedLineEndingsDoNotMergeRows(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "баркод;остаток\r\n2096645976150;5\r2000170291473;7\r\n2000170291474;9\r\n")
	snap := mustParse(t, path, Options{})

	got := amounts(snap)
	if len(snap.Positions) != 3 {
		t.Fatalf("позиций %d, ожидалось 3: %v", len(snap.Positions), got)
	}
	if got["2096645976150"] != 5 || got["2000170291473"] != 7 || got["2000170291474"] != 9 {
		t.Fatalf("остатки разъехались: %v", got)
	}
}

func TestUTF16ExportIsReadable(t *testing.T) {
	text := "баркод;остаток\r\n2096645976150;5\r\n"
	var buf bytes.Buffer
	buf.Write([]byte{0xFF, 0xFE})
	for _, unit := range utf16.Encode([]rune(text)) {
		buf.Write([]byte{byte(unit), byte(unit >> 8)})
	}
	path := filepath.Join(t.TempDir(), "stocks.csv")
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	snap := mustParse(t, path, Options{})
	if snap.Empty || len(snap.Positions) != 1 || amounts(snap)["2096645976150"] != 5 {
		t.Fatalf("выгрузка в UTF-16 должна читаться: %+v", snap)
	}
}

func TestDelimiterComesFromDataNotTitle(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "Выгрузка остатков, склад основной\n2096645976150;5\n2000170291473;7\n")
	snap := mustParse(t, path, Options{})

	if snap.Delimiter != ";" {
		t.Fatalf("разделитель должен определяться по данным, получено %q", snap.Delimiter)
	}
	if len(snap.Positions) != 2 || snap.BadRows != 0 {
		t.Fatalf("позиций %d, битых строк %d", len(snap.Positions), snap.BadRows)
	}
}

func TestCriticalSurvivesProblemTruncation(t *testing.T) {
	var builder strings.Builder
	builder.WriteString("баркод;остаток\n")
	for i := 0; i < 400; i++ {
		builder.WriteString("мусор;1\n")
	}
	path := writeTemp(t, "stocks.csv", builder.String())
	snap := mustParse(t, path, Options{MaxBadRatio: 0.05})

	if !snap.Critical() {
		t.Fatalf("при %d битых строках отчёт обязан быть критичным, omitted = %d", snap.BadRows, snap.Omitted)
	}
}

func TestSumPolicyRespectsMaxAmount(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "баркод;остаток\n2096645976150;60000\n2096645976150;60000\n")
	snap := mustParse(t, path, Options{DuplicatePolicy: DupSum, MaxAmount: 100000})

	if len(snap.Positions) != 1 {
		t.Fatalf("позиций %d", len(snap.Positions))
	}
	if snap.Positions[0].Amount != 100000 {
		t.Fatalf("сумма дублей должна упираться в максимум: %d", snap.Positions[0].Amount)
	}
}

func TestAmountWithUnderscoreIsRejected(t *testing.T) {
	path := writeTemp(t, "stocks.csv", "баркод;остаток\n2096645976150;1_0\n")
	snap := mustParse(t, path, Options{})

	if len(snap.Positions) == 1 && snap.Positions[0].Amount == 10 {
		t.Fatal("запись 1_0 не является числом остатка")
	}
}
