// Пакет ingest превращает выгрузку складской программы в снапшот желаемых остатков.
// Любой мусор в файле даёт WARN и запись в отчёте, но не ошибку и не ложное обнуление склада.
package ingest

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Политики разбора некорректных данных.
const (
	DupMin  = "min"
	DupLast = "last"
	DupMax  = "max"
	DupSum  = "sum"

	AmountZero = "zero"
	AmountSkip = "skip_row"

	BarcodeSkip     = "skip_row"
	BarcodeSkipPass = "skip_pass"
)

// Состояние файла выгрузки. Страница называет причину словами, а доставка решает,
// обнулять ли остатки: «файла нет» и «файл пуст» — разные сообщения человеку.
const (
	KindOK         = "ok"
	KindMissing    = "missing"
	KindEmpty      = "empty"
	KindUnreliable = "unreliable"
)

// Уровни проблем в отчёте.
const (
	LevelWarn  = "warn"
	LevelError = "error"
)

const (
	encodingUTF8   = "utf-8"
	encodingCP1251 = "windows-1251"
	encodingUTF16  = "utf-16"

	maxProblems    = 200
	maxRawLen      = 120
	defaultMaxAmt  = 100000
	defaultBadRate = 0.05
	defaultRetries = 2
	// выгрузка на 3038 строк весит 55 КБ: 64 МБ — это в тысячу раз больше,
	// а гигабайтный файл складской программы в память целиком не влезает
	defaultMaxBytes = 64 << 20
)

var (
	// файл есть, но прочитать нельзя: проход пропускается, обнуления нет.
	ErrUnreadable = errors.New("export file is unreadable")
	// файл больше предела: читать его целиком нельзя, склад не трогаем.
	ErrTooLarge = errors.New("export file is too large")
	// при политике skip_pass одна битая строка отменяет весь проход.
	ErrBadBarcode = errors.New("invalid barcode with skip_pass policy")
)

// настройки разбора, приходящие из конфига.
type Options struct {
	DuplicatePolicy      string
	InvalidAmountPolicy  string
	InvalidBarcodePolicy string
	MaxAmount            int
	MaxBadRatio          float64
	ReadAttempts         int
	MaxBytes             int
	// WarehouseAlias — склад, который обслуживает этот разбор: строки других складов отбрасываются.
	// KnownWarehouses — склады из конфига: имя вне списка считается ошибкой выгрузки, а не поводом угадывать.
	WarehouseAlias  string
	KnownWarehouses []string
	// DefaultWarehouse получает строки без колонки склада (выгрузка старого формата).
	DefaultWarehouse bool
}

func (o Options) withDefaults() Options {
	if o.DuplicatePolicy == "" {
		o.DuplicatePolicy = DupMin
	}
	if o.InvalidAmountPolicy == "" {
		o.InvalidAmountPolicy = AmountZero
	}
	if o.InvalidBarcodePolicy == "" {
		o.InvalidBarcodePolicy = BarcodeSkip
	}
	if o.MaxAmount <= 0 {
		o.MaxAmount = defaultMaxAmt
	}
	if o.MaxBadRatio <= 0 {
		o.MaxBadRatio = defaultBadRate
	}
	if o.ReadAttempts <= 0 {
		o.ReadAttempts = defaultRetries
	}
	if o.MaxBytes <= 0 {
		o.MaxBytes = defaultMaxBytes
	}
	return o
}

// одна некорректная строка или замечание по файлу целиком (Line = 0).
type Problem struct {
	Line   int    `json:"line"`
	Level  string `json:"level"`
	Reason string `json:"reason"`
	Raw    string `json:"raw,omitempty"`
}

// итоговая позиция снапшота: уникальный баркод и остаток после всех политик.
// Склад пустой, если в выгрузке нет колонки склада: такая позиция идёт на основной склад.
type Position struct {
	Barcode   string `json:"barcode"`
	Amount    int    `json:"amount"`
	Line      int    `json:"line"`
	Warehouse string `json:"warehouse,omitempty"`
}

// результат одного чтения выгрузки. Empty означает «данных нет или им нельзя верить»:
// доставка в этом случае обнуляет остатки, а не оставляет старые. Ошибка чтения сюда не попадает.
type Snapshot struct {
	Kind        string    `json:"kind"`
	Source      string    `json:"source"`
	ReadAt      time.Time `json:"readAt"`
	ModTime     time.Time `json:"modTime"`
	Size        int64     `json:"size"`
	Hash        string    `json:"hash"`
	Encoding    string    `json:"encoding"`
	Delimiter   string    `json:"delimiter"`
	Rows        int       `json:"rows"`
	BadRows     int       `json:"badRows"`
	BadRatio    float64   `json:"badRatio"`
	Reliable    bool      `json:"reliable"`
	Empty       bool      `json:"empty"`
	EmptyReason string    `json:"emptyReason,omitempty"`
	// WarehouseColumn — в файле была колонка склада: значит отсутствие строк для склада
	// означает «этого склада нет в выгрузке», а не «выгрузка пуста».
	WarehouseColumn bool `json:"warehouseColumn,omitempty"`
	// NoRowsForWarehouse — файл прочитан, но строк нужного склада в нём нет.
	NoRowsForWarehouse bool       `json:"noRowsForWarehouse,omitempty"`
	Positions          []Position `json:"positions"`
	Problems           []Problem  `json:"problems"`
	Omitted            int        `json:"omittedProblems,omitempty"`
	// ошибки за пределами списка: иначе усечённый отчёт выглядит безобидно, хотя склад обнуляется
	CriticalOmitted int `json:"criticalOmitted,omitempty"`
}

func (s *Snapshot) addProblem(line int, level, reason string) {
	if len(s.Problems) >= maxProblems {
		s.Omitted++
		if level == LevelError {
			s.CriticalOmitted++
		}
		return
	}
	s.Problems = append(s.Problems, Problem{Line: line, Level: level, Reason: reason, Raw: ""})
}

func (s *Snapshot) addRowProblem(line int, level, reason, raw string) {
	if len(s.Problems) >= maxProblems {
		s.Omitted++
		return
	}
	if len(raw) > maxRawLen {
		// режем по границе руны: иначе в отчёте оказывается половина символа
		raw = strings.ToValidUTF8(raw[:maxRawLen], "") + "..."
	}
	s.Problems = append(s.Problems, Problem{Line: line, Level: level, Reason: reason, Raw: raw})
}

// считает предупреждения в отчёте: интерфейс показывает это число как «проблемы файла».
func (s *Snapshot) Warnings() int {
	n := 0
	for _, p := range s.Problems {
		if p.Level == LevelWarn {
			n++
		}
	}
	return n
}

// есть ли в отчёте запись уровня ERROR.
func (s *Snapshot) Critical() bool {
	if s.CriticalOmitted > 0 {
		return true
	}
	for _, p := range s.Problems {
		if p.Level == LevelError {
			return true
		}
	}
	return false
}

func newEmpty(source, reason string) *Snapshot {
	s := &Snapshot{
		Kind:        KindEmpty,
		Source:      source,
		ReadAt:      time.Now().UTC(),
		Empty:       true,
		EmptyReason: reason,
		Reliable:    true,
		Positions:   []Position{},
		Problems:    []Problem{},
	}
	s.addProblem(0, LevelWarn, reason)
	return s
}

func ratio(bad, total int) float64 {
	if total == 0 {
		return 0
	}
	return float64(bad) / float64(total)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func percent(v float64) string { return fmt.Sprintf("%.1f%%", v*100) }

// имя склада из выгрузки приводится к написанию из конфига: иначе «реутов» и «Реутов»
// станут двумя разными складами. Пустой ответ означает «такого склада в конфиге нет».
func (o Options) canonicalWarehouse(raw string) string {
	name := strings.TrimSpace(raw)
	if name == "" {
		return ""
	}
	if len(o.KnownWarehouses) == 0 {
		return name
	}
	for _, known := range o.KnownWarehouses {
		if strings.EqualFold(known, name) {
			return known
		}
	}
	return ""
}

// строка без колонки склада идёт на основной склад: иначе выгрузка старого формата
// перестала бы читаться после появления второго склада.
func (o Options) keepsMissingWarehouse() bool {
	return o.DefaultWarehouse || o.WarehouseAlias == ""
}

func (o Options) keepsWarehouse(name string) bool {
	if o.WarehouseAlias == "" {
		return true
	}
	return strings.EqualFold(name, o.WarehouseAlias)
}
