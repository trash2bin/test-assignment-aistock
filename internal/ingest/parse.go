// Разбор строк выгрузки: баркод, остаток, дубликаты, отчёт о проблемах и оценка достоверности файла.
package ingest

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const extraColumnWarnings = 5

// читает выгрузку и возвращает снапшот. Отсутствующий, пустой или недостоверный файл даёт
// снапшот с Empty=true (доставка обнуляет остатки), а ошибка ввода-вывода — ErrUnreadable (проход пропускается).
func Parse(path string, opts Options) (*Snapshot, error) {
	opts = opts.withDefaults()

	rf, err := readStable(path, opts.ReadAttempts, opts.MaxBytes)
	switch {
	case errors.Is(err, os.ErrNotExist):
		snap := newEmpty(path, "файл выгрузки отсутствует")
		snap.Kind = KindMissing
		return snap, nil
	case err != nil:
		return nil, fmt.Errorf("%w: %w", ErrUnreadable, err)
	}

	snap := &Snapshot{
		Kind:      KindOK,
		Source:    path,
		ReadAt:    time.Now().UTC(),
		ModTime:   rf.modTime,
		Size:      rf.size,
		Hash:      rf.hash,
		Reliable:  true,
		Positions: []Position{},
		Problems:  []Problem{},
	}

	if rf.size == 0 {
		snap.Empty = true
		snap.Kind = KindEmpty
		snap.EmptyReason = "файл выгрузки пуст"
		snap.addProblem(0, LevelWarn, snap.EmptyReason)
		return snap, nil
	}

	text, enc := decode(rf.data)
	snap.Encoding = enc
	if enc == encodingCP1251 {
		snap.addProblem(0, LevelWarn, "файл не является UTF-8, прочитан как Windows-1251")
	}

	text = normalizeNewlines(text)
	delim, delimName := detectDelimiter(text)
	snap.Delimiter = delimName

	if err := snap.parseRows(text, delim, opts); err != nil {
		return nil, err
	}

	// выгрузка бывает только по одному складу: это не повод обнулять второй
	if snap.Rows == 0 && snap.WarehouseColumn && opts.WarehouseAlias != "" {
		snap.NoRowsForWarehouse = true
		snap.addProblem(0, LevelWarn, fmt.Sprintf("в выгрузке нет строк склада %q: остатки склада не меняются", opts.WarehouseAlias))
		return snap, nil
	}

	if snap.Rows == 0 {
		snap.Empty = true
		snap.Kind = KindEmpty
		snap.EmptyReason = "в выгрузке нет ни одной строки данных"
		snap.addProblem(0, LevelWarn, snap.EmptyReason)
		return snap, nil
	}

	snap.BadRatio = ratio(snap.BadRows, snap.Rows)
	if snap.BadRatio > opts.MaxBadRatio {
		snap.Reliable = false
		snap.Empty = true
		snap.Kind = KindUnreliable
		snap.EmptyReason = fmt.Sprintf("некорректных строк %s при пороге %s", percent(snap.BadRatio), percent(opts.MaxBadRatio))
		snap.addProblem(0, LevelError, snap.EmptyReason+": остатки будут обнулены")
	}
	return snap, nil
}

func (s *Snapshot) parseRows(text string, delim rune, opts Options) error {
	acc := newAccumulator(opts.MaxAmount)
	cols := columns{barcode: 0, amount: 1, warehouse: -1}
	headerChecked := false
	extraWarned := 0
	unknownWarehouse := 0

	for i, rawLine := range strings.Split(text, "\n") {
		line := i + 1
		rawLine = strings.TrimRight(rawLine, "\r")
		if strings.TrimSpace(rawLine) == "" {
			continue
		}

		rec := splitRecord(rawLine, delim)

		if !headerChecked {
			headerChecked = true
			cols = resolveColumns(rec)
			s.WarehouseColumn = cols.warehouse >= 0
			if !looksLikeBarcode(fieldAt(rec, 0)) {
				continue
			}
		}

		if allBlank(rec) {
			continue
		}

		// склад разбирается до счёта строк: чужие строки не должны портить
		// оценку достоверности своего склада
		warehouse := ""
		if cols.warehouse >= 0 {
			warehouse = opts.canonicalWarehouse(fieldAt(rec, cols.warehouse))
			if warehouse == "" {
				unknownWarehouse++
				if unknownWarehouse <= extraColumnWarnings {
					s.addRowProblem(line, LevelWarn, fmt.Sprintf("неизвестный склад %q, строка пропущена", fieldAt(rec, cols.warehouse)), rawLine)
				}
				continue
			}
			if !opts.keepsWarehouse(warehouse) {
				continue
			}
		}
		if warehouse == "" && !opts.keepsMissingWarehouse() {
			continue
		}

		s.Rows++

		var barcode string
		ok := false
		if cols.barcode < len(rec) {
			barcode, ok = normalizeBarcode(rec[cols.barcode])
		}
		if !ok {
			if opts.InvalidBarcodePolicy == BarcodeSkipPass {
				return fmt.Errorf("%w: line %d", ErrBadBarcode, line)
			}
			s.BadRows++
			s.addRowProblem(line, LevelWarn, "некорректный баркод", rawLine)
			continue
		}

		if cols.amount >= len(rec) {
			s.BadRows++
			s.addRowProblem(line, LevelWarn, "нет колонки с остатком", rawLine)
			continue
		}

		if extraFields(rec, cols) && extraWarned < extraColumnWarnings {
			extraWarned++
			s.addRowProblem(line, LevelWarn, "лишние колонки проигнорированы", rawLine)
		}

		res := parseAmount(rec[cols.amount], opts.MaxAmount)
		switch {
		case res.bad && opts.InvalidAmountPolicy == AmountSkip:
			s.BadRows++
			s.addRowProblem(line, LevelWarn, res.problem+", строка пропущена", rawLine)
			continue
		case res.bad:
			s.BadRows++
			msg := res.problem
			if res.zeroed {
				msg += ", остаток считается 0"
			}
			s.addRowProblem(line, LevelWarn, msg, rawLine)
		case res.problem != "":
			s.addRowProblem(line, LevelWarn, res.problem, rawLine)
		}

		acc.add(warehouse, barcode, res.value, line)
	}

	s.resolveDuplicates(acc, opts)
	return nil
}

// режет строку по разделителю, учитывая двойные кавычки: в выгрузках из Excel
// поля бывают в кавычках и с пробелами вокруг. Кавычки снимаются, удвоенная кавычка даёт одну.
func splitRecord(line string, delim rune) []string {
	var (
		fields []string
		cur    strings.Builder
		inQ    bool
	)
	runes := []rune(line)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		switch {
		case r == '"':
			if inQ && i+1 < len(runes) && runes[i+1] == '"' {
				cur.WriteRune('"')
				i++
				continue
			}
			inQ = !inQ
		case r == delim && !inQ:
			fields = append(fields, strings.TrimSpace(cur.String()))
			cur.Reset()
		default:
			cur.WriteRune(r)
		}
	}
	fields = append(fields, strings.TrimSpace(cur.String()))
	return fields
}

func fieldAt(rec []string, idx int) string {
	if idx < 0 || idx >= len(rec) {
		return ""
	}
	return rec[idx]
}

// находит колонки по заголовку; без узнаваемых названий берёт первые две.
func resolveColumns(header []string) columns {
	cols := columns{barcode: -1, amount: -1, warehouse: -1}
	for i, field := range header {
		name := strings.ToLower(strings.TrimSpace(field))
		switch {
		case cols.warehouse < 0 && containsAny(name, "склад", "warehouse"):
			cols.warehouse = i
		case cols.barcode < 0 && containsAny(name, "баркод", "barcode", "штрих", "sku"):
			cols.barcode = i
		case cols.amount < 0 && containsAny(name, "остат", "количест", "кол-во", "колво", "amount", "qty", "stock", "шт"):
			cols.amount = i
		}
	}
	if cols.barcode < 0 {
		cols.barcode = 0
	}
	if cols.amount < 0 || cols.amount == cols.barcode {
		cols.amount = cols.barcode + 1
		if cols.amount == cols.warehouse {
			cols.amount++
		}
	}
	return cols
}

// номера колонок выгрузки. Индексы -1 означают «колонки нет».
type columns struct {
	barcode   int
	amount    int
	warehouse int
}

// лишние данные в строке — это не ошибка, но о них стоит сказать в отчёте.
func extraFields(rec []string, cols columns) bool {
	known := 0
	for _, idx := range []int{cols.barcode, cols.amount, cols.warehouse} {
		if idx >= 0 && idx < len(rec) {
			known++
		}
	}
	return len(rec) > known
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

// оставляет только цифры нужной длины, сохраняя ведущие нули.
func normalizeBarcode(raw string) (string, bool) {
	s := stripSpaces(strings.Trim(strings.TrimSpace(raw), "\"'"))
	if len(s) < 8 || len(s) > 14 {
		return "", false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return "", false
		}
	}
	return s, true
}

func looksLikeBarcode(raw string) bool {
	_, ok := normalizeBarcode(raw)
	return ok
}

func stripSpaces(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) || r == '\u00a0' {
			return -1
		}
		return r
	}, s)
}

func allBlank(rec []string) bool {
	for _, f := range rec {
		if strings.TrimSpace(f) != "" {
			return false
		}
	}
	return true
}

type amountResult struct {
	value   int
	problem string
	bad     bool
	zeroed  bool
}

var unknownAmounts = map[string]bool{
	"н/д": true, "n/a": true, "na": true, "-": true, "—": true, "–": true, "нет": true, "null": true,
}

// приводит остаток к неотрицательному целому. bad=true означает, что строка считается
// некорректной для оценки достоверности файла, даже если значение всё равно принято как 0.
// strconv.ParseFloat принимает 1_0 и 0x1p3: для остатка это мусор, а не число.
func plainNumber(s string) bool {
	if s == "" {
		return false
	}
	digits, dots := 0, 0
	for i, r := range s {
		switch {
		case r >= '0' && r <= '9':
			digits++
		case r == '-' && i == 0:
		case r == '.':
			dots++
		default:
			return false
		}
	}
	return digits > 0 && dots <= 1
}

func parseAmount(raw string, maxAmount int) amountResult {
	s := strings.Trim(stripSpaces(raw), "\"'")
	if s == "" {
		return amountResult{value: 0, problem: "пустой остаток", bad: true, zeroed: true}
	}
	if unknownAmounts[strings.ToLower(s)] {
		return amountResult{value: 0, problem: fmt.Sprintf("неизвестный остаток %q", raw), bad: true, zeroed: true}
	}

	num := strings.TrimPrefix(s, "+")
	if strings.Contains(num, ",") && !strings.Contains(num, ".") {
		num = strings.ReplaceAll(num, ",", ".")
	}
	if !plainNumber(num) {
		return amountResult{value: 0, problem: fmt.Sprintf("некорректный остаток %q", raw), bad: true, zeroed: true}
	}

	f, err := strconv.ParseFloat(num, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return amountResult{value: 0, problem: fmt.Sprintf("некорректный остаток %q", raw), bad: true, zeroed: true}
	}
	if f < 0 {
		return amountResult{value: 0, problem: fmt.Sprintf("отрицательный остаток %q", raw), bad: true, zeroed: true}
	}
	// остаток выше границы значит, что испорчена колонка: отправлять такую цифру
	// на WB нельзя (перепроданность), строку считаем битой и пропускаем
	if f > float64(maxAmount) {
		return amountResult{value: 0, problem: fmt.Sprintf("остаток %q больше допустимых %d", raw, maxAmount), bad: true, zeroed: true}
	}

	v := int(math.Trunc(f))
	if f != float64(v) {
		return amountResult{value: v, problem: fmt.Sprintf("дробный остаток %q усечён до %d", raw, v), bad: true}
	}
	return amountResult{value: v}
}

type duplicateEntry struct {
	first, last, min, max, sum int
	lines                      []int
	warehouse                  string
}

type accumulator struct {
	order     []string
	byBarcode map[string]*duplicateEntry
	maxAmount int
}

func newAccumulator(maxAmount int) *accumulator {
	return &accumulator{byBarcode: map[string]*duplicateEntry{}, maxAmount: maxAmount}
}

// один баркод может стоять на двух складах: ключ включает склад, иначе остатки складов схлопнутся.
func (a *accumulator) add(warehouse, barcode string, amount, line int) {
	key := warehouse + "\x00" + barcode
	entry, ok := a.byBarcode[key]
	if !ok {
		a.byBarcode[key] = &duplicateEntry{
			first: amount, last: amount, min: amount, max: amount, sum: amount,
			lines: []int{line}, warehouse: warehouse,
		}
		a.order = append(a.order, key)
		return
	}
	entry.last = amount
	entry.sum = min(entry.sum+amount, a.maxAmount)
	entry.min = min(entry.min, amount)
	entry.max = max(entry.max, amount)
	entry.lines = append(entry.lines, line)
}

// сводит повторяющиеся баркоды одной политикой и фиксирует каждый случай в отчёте.
func (s *Snapshot) resolveDuplicates(a *accumulator, opts Options) {
	for _, key := range a.order {
		entry := a.byBarcode[key]
		amount := entry.min
		barcode := strings.TrimPrefix(key, entry.warehouse+"\x00")
		if len(entry.lines) > 1 {
			switch opts.DuplicatePolicy {
			case DupLast:
				amount = entry.last
			case DupMax:
				amount = entry.max
			case DupSum:
				amount = entry.sum
			}
			s.addProblem(entry.lines[0], LevelWarn, fmt.Sprintf(
				"баркод %s встречается %d раза (строки %s), взят остаток %d — %s",
				barcode, len(entry.lines), lineList(entry.lines), amount, policyText(opts.DuplicatePolicy)))
		}
		s.Positions = append(s.Positions, Position{Barcode: barcode, Amount: amount, Line: entry.lines[0], Warehouse: entry.warehouse})
	}
}

// политика свёртки дубликатов человеческими словами: в отчёте не должно быть настроек.
func policyText(policy string) string {
	switch policy {
	case DupLast:
		return "последнее значение в файле"
	case DupMax:
		return "наибольший из них"
	case DupSum:
		return "их сумма"
	}
	return "меньший из них"
}

// номера строк дубликата: список может быть каким угодно длинным, а отчёт читает человек.
func lineList(lines []int) string {
	const maxLines = 20
	parts := make([]string, 0, min(len(lines), maxLines))
	for i, l := range lines {
		if i == maxLines {
			parts = append(parts, fmt.Sprintf("и ещё %d", len(lines)-maxLines))
			break
		}
		parts = append(parts, strconv.Itoa(l))
	}
	return strings.Join(parts, ", ")
}
