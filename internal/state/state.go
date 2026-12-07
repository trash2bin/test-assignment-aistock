// Пакет state хранит состояние сервиса в JSON: атомарная запись через temp+fsync+rename,
// резервная копия .bak и восстановление из неё, если основной файл побился.
package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const schemaVersion = 1

// Состояние выгрузки в проходе. Страница выбирает фразу по нему: «строки читаются с ошибками»
// нельзя говорить про пустой файл, а «выгрузке нельзя верить» — про отсутствующий.
const (
	ExportOK         = "ok"
	ExportMissing    = "missing"
	ExportEmpty      = "empty"
	ExportUnreadable = "unreadable"
	ExportUnreliable = "unreliable"
)

// позиция размера (chrtId) с желаемым и фактически отправленным остатком.
// Sent меняется только после успешного ответа WB, поэтому расхождение Desired/Sent и есть очередь отправки.
type Item struct {
	ChrtID     int64     `json:"chrtId"`
	Barcode    string    `json:"barcode,omitempty"`
	VendorCode string    `json:"vendorCode,omitempty"`
	NmID       int64     `json:"nmId,omitempty"`
	Desired    int       `json:"desired"`
	Sent       int       `json:"sent"`
	SentAt     time.Time `json:"sentAt,omitzero"`
	Attempts   int       `json:"attempts,omitempty"`
	Terminal   bool      `json:"terminal,omitempty"`
	LastError  string    `json:"lastError,omitempty"`
}

// одна пара «баркод — размер» из каталога WB. Кэш переживает недоступность content API:
// без него сервис не знает chrtId и не может отправлять остатки.
type CatalogItem struct {
	ChrtID     int64  `json:"chrtId"`
	NmID       int64  `json:"nmId,omitempty"`
	VendorCode string `json:"vendorCode,omitempty"`
	Barcode    string `json:"barcode"`
	TechSize   string `json:"techSize,omitempty"`
}

// результат одного прохода синхронизации для истории и интерфейса.
type Pass struct {
	StartedAt  time.Time `json:"startedAt"`
	FinishedAt time.Time `json:"finishedAt"`
	Reason     string    `json:"reason"`
	Changed    int       `json:"changed"`
	Sent       int       `json:"sent"`
	Failed     int       `json:"failed"`
	Unmapped   int       `json:"unmapped"`
	Conflicts  int       `json:"conflicts"`
	BadRows    int       `json:"badRows"`
	Requests   int       `json:"requests"`
	Retries    int       `json:"retries"`
	Verified   int       `json:"verified"`
	Zeroed     int       `json:"zeroed"`
	// ExportState — состояние выгрузки в этом проходе, см. Export*
	ExportState string   `json:"exportState,omitempty"`
	Resync      bool     `json:"resync,omitempty"`
	DryRun      bool     `json:"dryRun"`
	DurationMS  int64    `json:"durationMs"`
	Warnings    []string `json:"warnings,omitempty"`

	// отчёт по выгрузке: строки с ошибками и баркоды, которых нет в каталоге WB
	Problems         []PassProblem `json:"problems,omitempty"`
	ProblemsOmitted  int           `json:"problemsOmitted,omitempty"`
	UnmappedBarcodes []string      `json:"unmappedBarcodes,omitempty"`
}

// PassProblem — одна проблемная строка выгрузки, как её увидел разбор.
type PassProblem struct {
	Line   int    `json:"line"`
	Level  string `json:"level"`
	Reason string `json:"reason"`
	Raw    string `json:"raw,omitempty"`
}

// Marking — память о маркировке: созданная поставка, закреплённые коды и задания в поставке.
// Ключ Orders — номер задания, значение — код Честного знака.
type Marking struct {
	SupplyID string            `json:"supplyId,omitempty"`
	Orders   map[string]string `json:"orders,omitempty"`
	Attached []int64           `json:"attached,omitempty"`
	// Failed — сколько раз WB отказал в закреплении кода: без счётчика сервис долбит
	// один и тот же отказ каждые ORDERS_INTERVAL и съедает лимит.
	Failed map[string]int `json:"failed,omitempty"`
}

// всё, что сервис помнит между запусками. Items индексируются строковым chrtId,
// потому что JSON-ключи всегда строки.
type State struct {
	Version   int       `json:"version"`
	UpdatedAt time.Time `json:"updatedAt"`
	Confirmed bool      `json:"confirmed"`
	// сколько проходов подряд выгрузка недостоверна: обнуление ждёт ZERO_CONFIRMATIONS
	UnreliableStreak int       `json:"unreliableStreak,omitempty"`
	CatalogAt        time.Time `json:"catalogAt,omitzero"`
	// TokenExpiresAt — срок действия токена, полученный при последней проверке доступа.
	// Нулевое значение означает «неизвестно»: тогда страница об истечении не предупреждает.
	TokenExpiresAt time.Time `json:"tokenExpiresAt,omitzero"`
	// состав позиций, пропавших из выгрузки в прошлый раз: подтверждение для подозрительно большой пропажи
	MissingHash    string           `json:"missingHash,omitempty"`
	MissingCount   int              `json:"missingCount,omitempty"`
	LastFullResync time.Time        `json:"lastFullResync,omitzero"`
	LastPass       *Pass            `json:"lastPass,omitempty"`
	Items          map[string]*Item `json:"items"`
	Marking        Marking          `json:"marking,omitempty"`
	Catalog        []CatalogItem    `json:"catalog,omitempty"`
}

// единственный владелец состояния. Все методы безопасны для конкурентного вызова,
// но указатели из Snapshot принадлежат копии: их можно читать и менять свободно.
type Store struct {
	path     string
	mu       sync.Mutex
	cur      State
	warnings []string
}

// читает состояние с диска. Битый основной файл не фатален: пробуем .bak,
// а если и он не годится — стартуем с пустого состояния и отдаём предупреждение.
func Open(path string) (*Store, error) {
	s := &Store{path: path}
	s.cur = State{Version: schemaVersion, Items: map[string]*Item{}}

	// без права записи сервис менял бы остатки в WB, ничего не запоминая:
	// после рестарта он повторит всё заново и потеряет подтверждение
	if err := writable(path); err != nil {
		return nil, fmt.Errorf("state directory is not writable: %w", err)
	}

	err := s.load(path)
	if err == nil {
		return s, nil
	}
	// файл мог пропасть на середине сохранения: сначала смотрим резервную копию,
	// иначе подтверждение записи и каталог теряются молча.
	if errors.Is(err, fs.ErrNotExist) {
		s.warnings = append(s.warnings, fmt.Sprintf("состояние %s не найдено, пробуем резервную копию", path))
	} else {
		s.warnings = append(s.warnings, fmt.Sprintf("состояние %s не читается (%v), пробуем резервную копию", path, err))
	}
	if berr := s.load(path + ".bak"); berr != nil {
		s.warnings = append(s.warnings, fmt.Sprintf("резервная копия тоже недоступна (%v), начинаем с пустого", berr))
		s.cur = State{Version: schemaVersion, Items: map[string]*Item{}}
	}
	return s, nil
}

// проверяет, что каталог состояния существует и доступен на запись.
func writable(path string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	probe, err := os.CreateTemp(dir, ".state-probe-*")
	if err != nil {
		return err
	}
	name := probe.Name()
	_ = probe.Close()
	return os.Remove(name)
}

func (s *Store) load(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var st State
	if err := json.Unmarshal(data, &st); err != nil {
		return err
	}
	// json.Unmarshal принимает null за пустой объект: без этой проверки файл
	// молча превращается в пустое состояние без единого предупреждения.
	if st.Version == 0 && st.Items == nil && !st.Confirmed && st.UpdatedAt.IsZero() {
		return errors.New("state file is empty or null")
	}
	if st.Items == nil {
		st.Items = map[string]*Item{}
	}
	if st.UnreliableStreak < 0 {
		st.UnreliableStreak = 0
	}
	if st.Version == 0 {
		st.Version = schemaVersion
	}
	s.cur = st
	return nil
}

// отдаёт проблемы, замеченные при загрузке: их нужно показать в логе и в интерфейсе.
func (s *Store) Warnings() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.warnings...)
}

// возвращает глубокую копию состояния: читатель не может случайно изменить живое состояние.
func (s *Store) Snapshot() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.copyLocked()
}

func (s *Store) copyLocked() State {
	cp := s.cur
	cp.Catalog = append([]CatalogItem(nil), s.cur.Catalog...)
	cp.Items = make(map[string]*Item, len(s.cur.Items))
	for k, v := range s.cur.Items {
		if v == nil {
			continue
		}
		item := *v
		cp.Items[k] = &item
	}
	if s.cur.LastPass != nil {
		p := *s.cur.LastPass
		cp.LastPass = &p
	}
	return cp
}

// применяет изменение и сразу сохраняет его на диск. Если запись не удалась,
// состояние в памяти остаётся изменённым — вызывающий решает, продолжать проход или нет.
func (s *Store) Update(fn func(*State)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn(&s.cur)
	s.cur.UpdatedAt = time.Now().UTC()
	return s.saveLocked()
}

func (s *Store) Save() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cur.UpdatedAt = time.Now().UTC()
	return s.saveLocked()
}

// пишет temp-файл, сбрасывает его на диск, подменяет основной файл и сохраняет предыдущий как .bak.
// Порядок важен: в любой момент на диске есть хотя бы один полный файл состояния.
func (s *Store) saveLocked() error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("state directory %s: %w", dir, err)
	}

	data, err := json.Marshal(s.cur)
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}

	tmp, err := os.CreateTemp(dir, ".state-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp state file: %w", err)
	}
	tmpName := tmp.Name()
	defer func() {
		tmp.Close()
		os.Remove(tmpName)
	}()

	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("write state: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("fsync state: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp state file: %w", err)
	}

	if _, err := os.Stat(s.path); err == nil {
		if err := os.Rename(s.path, s.path+".bak"); err != nil {
			return fmt.Errorf("backup state: %w", err)
		}
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("replace state: %w", err)
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// SetCatalog сохраняет каталог и время его получения: это единственный источник chrtId при недоступном WB.
func (s *Store) SetCatalog(items []CatalogItem, at time.Time) error {
	return s.Update(func(st *State) {
		st.Catalog = items
		st.CatalogAt = at
	})
}

// Catalog отдаёт копию кэша каталога и время его обновления.
func (s *Store) Catalog() ([]CatalogItem, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]CatalogItem(nil), s.cur.Catalog...), s.cur.CatalogAt
}

// фиксирует подтверждение первого запуска: после него сервис имеет право писать в WB.
func (s *Store) Confirm() error {
	return s.Update(func(st *State) { st.Confirmed = true })
}

// сообщает, подтверждал ли человек первый запуск.
func (s *Store) Confirmed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cur.Confirmed
}

// копию позиции по chrtId.
func (s *Store) Item(chrtID int64) (Item, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.cur.Items[chrtIDKey(chrtID)]
	if !ok || it == nil {
		return Item{}, false
	}
	return *it, true
}

// возвращает копии всех позиций. число проходов подряд, в которых выгрузке нельзя было верить.
// SetMissing запоминает состав пропавших позиций между проходами.
func (s *Store) SetMissing(hash string, count int) error {
	return s.Update(func(st *State) {
		st.MissingHash = hash
		st.MissingCount = count
	})
}

// запоминает срок токена: после перезапуска страница всё ещё предупреждает об истечении.
func (s *Store) SetTokenExpiresAt(at time.Time) error {
	return s.Update(func(st *State) { st.TokenExpiresAt = at.UTC() })
}

func (s *Store) Streak() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cur.UnreliableStreak
}

func (s *Store) SetStreak(n int) error {
	return s.Update(func(st *State) { st.UnreliableStreak = n })
}

func (s *Store) Items() []Item {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Item, 0, len(s.cur.Items))
	for _, it := range s.cur.Items {
		if it != nil {
			out = append(out, *it)
		}
	}
	return out
}

// сохраняет позицию без записи на диск: вызывающий сам решает, когда вызвать Save.
func (s *Store) PutItem(it Item) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := it
	s.cur.Items[chrtIDKey(it.ChrtID)] = &cp
}

func chrtIDKey(id int64) string { return fmt.Sprintf("%d", id) }
