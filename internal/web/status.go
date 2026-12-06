// Срез состояния для страницы статуса и мониторинга: шаблон не знает ничего
// про внутренности сервиса, он получает только готовые значения.
package web

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

// московское время: сервис может стоять в любой таймзоне, а склад живёт по MSK.
var msk = time.FixedZone("MSK", 3*60*60)

const (
	levelInfo  = "info"
	levelWarn  = "warn"
	levelError = "error"

	maxProblems = 200
)

// откуда брать то, чего нет в состоянии: очередь и признак остановки живут в памяти раннера.
type Runtime struct {
	QueueDepth  func() int
	AuthFailed  func() bool
	Limiter     func() wbapi.RateState
	PassStarted func() time.Time
	DryRun      func() bool
}

type Options struct {
	WarehouseID   int64
	WarehouseName string
	DryRun        bool
	Confirmed     bool
	StaleAfter    time.Duration
	ZeroWait      int
	ZeroScope     string
	StocksPath    string
	Interval      time.Duration
	StuckAfter    time.Duration
	// запись запрещена настройкой DRY_RUN=true: кнопка подтверждения не сработает
	Locked          bool
	VerifyAfterSend bool
	Runtime         Runtime
}

type Status struct {
	GeneratedAt  time.Time `json:"generatedAt"`
	GeneratedMSK string    `json:"generatedMsk"`
	NextPassMSK  string    `json:"nextPassMsk,omitempty"`
	Health       string    `json:"health"`
	// меняется только при смене структуры страницы: числа обновляются на месте
	ReloadKey string    `json:"reloadKey"`
	Warehouse Warehouse `json:"warehouse"`
	Mode      Mode      `json:"mode"`
	File      File      `json:"file"`
	LastPass  *Pass     `json:"lastPass,omitempty"`
	Catalog   Catalog   `json:"catalog"`
	Limiter   Limiter   `json:"limiter"`
	Queue     Queue     `json:"queue"`
	Pass      Running   `json:"pass"`
	Ops       []Op      `json:"ops"`
	Summary   Summary   `json:"summary"`
	CanAct    bool      `json:"canAct"`
	// проверка чтением выключена: текст про «подтверждено» был бы неправдой
	NoVerify       bool     `json:"noVerify,omitempty"`
	NoVerifyReason string   `json:"noVerifyReason,omitempty"`
	Busy           bool     `json:"busy"`
	Banners        []Banner `json:"banners"`
	// замечания, требующие действий человека, и просто пояснения
	Attention []Banner  `json:"attention"`
	Notes     []Banner  `json:"notes"`
	Problems  []Problem `json:"problems"`
	Counters  Counters  `json:"counters"`
}

type Warehouse struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

type Mode struct {
	DryRun    bool   `json:"dryRun"`
	Confirmed bool   `json:"confirmed"`
	Locked    bool   `json:"locked"`
	Title     string `json:"title"`
}

type File struct {
	Path       string `json:"path"`
	Exists     bool   `json:"exists"`
	ModifiedAt string `json:"modifiedAt,omitempty"`
	AgeMinutes int    `json:"ageMinutes"`
	AgeText    string `json:"ageText"`
	SizeBytes  int64  `json:"sizeBytes"`
	SizeText   string `json:"sizeText"`
	Stale      bool   `json:"stale"`
	Error      string `json:"error,omitempty"`
}

type Pass struct {
	Reason     string   `json:"reason"`
	ReasonText string   `json:"reasonText"`
	Duration   string   `json:"duration"`
	StartedAt  string   `json:"startedAt"`
	FinishedAt string   `json:"finishedAt,omitempty"`
	DurationMS int64    `json:"durationMs"`
	Changed    int      `json:"changed"`
	Sent       int      `json:"sent"`
	Failed     int      `json:"failed"`
	Verified   int      `json:"verified"`
	Zeroed     int      `json:"zeroed"`
	Unmapped   int      `json:"unmapped"`
	Conflicts  int      `json:"conflicts"`
	BadRows    int      `json:"badRows"`
	Requests   int      `json:"requests"`
	Retries    int      `json:"retries"`
	DryRun     bool     `json:"dryRun"`
	Warnings   []string `json:"warnings,omitempty"`

	Problems         []RowProblem `json:"problems,omitempty"`
	ProblemsOmitted  int          `json:"problemsOmitted,omitempty"`
	UnmappedBarcodes []string     `json:"unmappedBarcodes,omitempty"`
}

// RowProblem — проблемная строка выгрузки в том виде, в каком её показывает страница.
type RowProblem struct {
	Line   int    `json:"line"`
	Level  string `json:"level"`
	Reason string `json:"reason"`
	Raw    string `json:"raw,omitempty"`
}

type Catalog struct {
	Cards      int    `json:"cards"`
	Sizes      int    `json:"sizes"`
	Barcodes   int    `json:"barcodes"`
	Unmapped   int    `json:"unmapped"`
	Conflicts  int    `json:"conflicts"`
	FetchedAt  string `json:"fetchedAt,omitempty"`
	AgeMinutes int    `json:"ageMinutes"`
}

type Limiter struct {
	Requests       int    `json:"requests"`
	Consecutive429 int    `json:"consecutive429"`
	Paused         bool   `json:"paused"`
	PausedForMS    int64  `json:"pausedForMs"`
	Banned         bool   `json:"banned"`
	BannedUntil    string `json:"bannedUntil,omitempty"`
}

type Queue struct {
	Depth     int  `json:"depth"`
	AuthStuck bool `json:"authStuck"`
}

// идущий прямо сейчас проход: по нему видно, что сервис работает, а не висит.
type Running struct {
	InProgress bool   `json:"inProgress"`
	StartedAt  string `json:"startedAt,omitempty"`
	Stuck      bool   `json:"stuck"`
}

type Counters struct {
	Positions int `json:"positions"`
	Confirmed int `json:"confirmed"`
	Terminal  int `json:"terminal"`
}

type Banner struct {
	Level string `json:"level"`
	Title string `json:"title"`
	Text  string `json:"text"`
	// что человеку сделать: замечание без действия только пугает
	Action string `json:"action,omitempty"`
	// признак для фильтрации: пояснение про режим уже есть рядом с кнопками
	Key string `json:"key,omitempty"`
}

// главный ответ на вопрос менеджера: совпадают ли остатки на WB с его складом.
type Summary struct {
	State    string `json:"state"`
	Headline string `json:"headline"`
	Detail   string `json:"detail"`
}

type Problem struct {
	ChrtID     int64  `json:"chrtId"`
	Barcode    string `json:"barcode"`
	VendorCode string `json:"vendorCode"`
	Desired    int    `json:"desired"`
	Sent       int    `json:"sent"`
	Attempts   int    `json:"attempts"`
	Error      string `json:"error"`
	SentAt     string `json:"sentAt,omitempty"`
}

// собирает срез целиком: всё, что видит человек, считается здесь, а не в шаблоне.
func Build(now time.Time, opts Options, snap state.State) Status {
	status := Status{
		GeneratedAt:  now,
		GeneratedMSK: formatMSK(now),
		Warehouse:    Warehouse{ID: opts.WarehouseID, Name: opts.WarehouseName},
		Mode:         buildMode(opts),
		File:         buildFile(opts, now),
		LastPass:     buildPass(snap.LastPass),
		Catalog:      buildCatalog(snap, now),
		Counters:     buildCounters(snap),
		Problems:     buildProblems(snap),
		Limiter:      buildLimiter(opts, snap.LastPass),
		Queue:        buildQueue(opts),
		Pass:         buildRunning(opts, now),
	}
	status.NextPassMSK = nextPass(opts, snap.LastPass)
	// в пробном режиме чтения тоже не было: обещать подтверждение нельзя
	status.NoVerify = !opts.VerifyAfterSend || opts.DryRun
	status.NoVerifyReason = "VERIFY_AFTER_SEND=false"
	if opts.DryRun {
		status.NoVerifyReason = "пробный режим: остатки не отправлялись"
	}
	status.Banners = buildBanners(opts, snap, status)
	status.Health = worstLevel(status.Banners)
	status.Summary = buildSummary(snap, status)
	for _, banner := range status.Banners {
		if banner.Level == levelInfo {
			status.Notes = append(status.Notes, banner)
			continue
		}
		status.Attention = append(status.Attention, banner)
	}
	status.ReloadKey = reloadKey(status)
	return status
}

// главный ответ страницы: одной фразой, что сейчас с остатками.
func buildSummary(snap state.State, status Status) Summary {
	summary := Summary{State: status.Health}
	switch {
	case status.Pass.Stuck:
		summary.Headline = "Проход завис, отправка остатков стоит"
	case status.Queue.AuthStuck:
		summary.Headline = "Отправка остановлена: Wildberries не принял токен"
	case !status.File.Exists:
		summary.Headline = "Файла выгрузки нет"
	case snap.UnreliableStreak > 0:
		summary.Headline = "Выгрузке нельзя верить: строки читаются с ошибками"
	case status.File.Stale:
		summary.Headline = "Выгрузка не обновляется: остатки могут быть неверными"
	case status.Mode.DryRun:
		summary.Headline = "Пробный режим: в Wildberries ничего не записано"
	case status.LastPass == nil:
		summary.Headline = "Первый проход ещё не выполнялся"
	case status.LastPass.Failed > 0:
		summary.Headline = fmt.Sprintf("Не всё прошло: %d %s с ошибками",
			status.LastPass.Failed, plural(status.LastPass.Failed, "позиция", "позиции", "позиций"))
	case status.LastPass.Zeroed > 0:
		summary.Headline = fmt.Sprintf("Остатки обнулены: %d %s",
			status.LastPass.Zeroed, plural(status.LastPass.Zeroed, "позиция", "позиции", "позиций"))
	default:
		summary.Headline = "Остатки на Wildberries совпадают с выгрузкой"
	}
	summary.Detail = summaryDetail(snap, status)
	return summary
}

// вторая строка ответа: сколько позиций, когда был проход и свежий ли файл.
func summaryDetail(snap state.State, status Status) string {
	parts := make([]string, 0, 3)
	positions := len(snap.Items)
	if positions == 0 && status.LastPass != nil {
		// в пробном режиме состояние позиций не пишется: берём число из плана прохода
		positions = status.LastPass.Sent
	}
	if positions > 0 {
		parts = append(parts, fmt.Sprintf("%d %s", positions, plural(positions, "позиция", "позиции", "позиций")))
	}
	if status.LastPass != nil {
		parts = append(parts, "последний проход "+shortTimeMSK(snap.LastPass.StartedAt))
	}
	if !status.File.Exists {
		parts = append(parts, "файла нет")
	} else if status.File.Stale {
		parts = append(parts, "файл не обновлялся "+humanMinutes(status.File.AgeMinutes))
	} else {
		parts = append(parts, "файл свежий")
	}
	return strings.Join(parts, " · ")
}

// «позиция / позиции / позиций»: без этого страница говорит «1 позиций».
func plural(n int, one, few, many string) string {
	mod10, mod100 := n%10, n%100
	switch {
	case mod10 == 1 && mod100 != 11:
		return one
	case mod10 >= 2 && mod10 <= 4 && (mod100 < 12 || mod100 > 14):
		return few
	}
	return many
}

func shortTimeMSK(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.In(msk).Format("15:04")
}

// «385 мин» человеку ничего не говорит: показываем часы.
func humanMinutes(minutes int) string {
	switch {
	case minutes < 60:
		return fmt.Sprintf("%d мин", minutes)
	case minutes < 24*60:
		return fmt.Sprintf("%d ч %d мин", minutes/60, minutes%60)
	}
	return fmt.Sprintf("%d сут %d ч", minutes/(24*60), minutes%(24*60)/60)
}

// худший уровень баннеров — это и есть состояние сервиса одним словом.
func worstLevel(banners []Banner) string {
	level := levelInfo
	for _, banner := range banners {
		switch banner.Level {
		case levelError:
			return levelError
		case levelWarn:
			level = levelWarn
		}
	}
	if level == levelInfo && len(banners) == 0 {
		return "ok"
	}
	return level
}

// ключ описывает только структуру страницы: числа и время обновляются на месте,
// перезагрузка нужна лишь когда поменялся набор баннеров, строк таблицы или признаков.
func reloadKey(status Status) string {
	parts := []string{
		status.Health,
		status.Summary.State + "|" + status.Summary.Headline,
		strconv.FormatBool(status.File.Exists),
		strconv.FormatBool(status.File.Stale),
		strconv.FormatBool(status.Mode.DryRun),
		strconv.FormatBool(status.Limiter.Banned),
		strconv.FormatBool(status.NextPassMSK != ""),
		strconv.FormatBool(status.Pass.Stuck),
	}
	for _, banner := range status.Banners {
		parts = append(parts, banner.Level+"|"+banner.Title)
	}
	parts = append(parts, strconv.Itoa(len(status.Problems)))
	for _, problem := range status.Problems {
		parts = append(parts, strconv.FormatInt(problem.ChrtID, 10)+"|"+problem.Error)
	}
	parts = append(parts, strconv.FormatBool(status.Busy))
	for _, op := range status.Ops {
		parts = append(parts, op.ID+"|"+op.State)
	}
	return strings.Join(parts, ";")
}

func buildMode(opts Options) Mode {
	mode := Mode{DryRun: opts.DryRun, Confirmed: opts.Confirmed, Locked: opts.Locked, Title: "запись в WB включена"}
	switch {
	case opts.DryRun:
		mode.Title = "пробный режим: в WB ничего не записывается"
	case !opts.Confirmed:
		mode.Title = "первый запуск не подтверждён"
	}
	return mode
}

func buildFile(opts Options, now time.Time) File {
	file := File{Path: opts.StocksPath}
	info, err := os.Stat(opts.StocksPath)
	if err != nil {
		file.Error = err.Error()
		return file
	}
	if info.IsDir() {
		file.Error = "по этому пути каталог, а не файл выгрузки"
		return file
	}
	file.Exists = true
	file.ModifiedAt = formatMSK(info.ModTime())
	// часы складской программы могут уйти вперёд: отрицательный возраст читается как ошибка
	file.AgeMinutes = max(0, int(now.Sub(info.ModTime()).Minutes()))
	file.AgeText = humanMinutes(file.AgeMinutes)
	file.SizeBytes = info.Size()
	file.SizeText = humanBytes(info.Size())
	file.Stale = opts.StaleAfter > 0 && now.Sub(info.ModTime()) > opts.StaleAfter
	return file
}

func buildPass(pass *state.Pass) *Pass {
	if pass == nil {
		return nil
	}
	return &Pass{
		Reason:           pass.Reason,
		ReasonText:       reasonText(pass.Reason),
		StartedAt:        formatMSK(pass.StartedAt),
		FinishedAt:       formatMSK(pass.FinishedAt),
		DurationMS:       pass.DurationMS,
		Duration:         durationText(pass.DurationMS),
		Changed:          pass.Changed,
		Sent:             pass.Sent,
		Failed:           pass.Failed,
		Verified:         pass.Verified,
		Zeroed:           pass.Zeroed,
		Unmapped:         pass.Unmapped,
		Conflicts:        pass.Conflicts,
		BadRows:          pass.BadRows,
		Requests:         pass.Requests,
		Retries:          pass.Retries,
		DryRun:           pass.DryRun,
		Warnings:         pass.Warnings,
		Problems:         problems(pass.Problems),
		ProblemsOmitted:  pass.ProblemsOmitted,
		UnmappedBarcodes: pass.UnmappedBarcodes,
	}
}

func problems(stored []state.PassProblem) []RowProblem {
	if len(stored) == 0 {
		return nil
	}
	out := make([]RowProblem, 0, len(stored))
	for _, problem := range stored {
		out = append(out, RowProblem{
			Line:   problem.Line,
			Level:  problem.Level,
			Reason: problem.Reason,
			Raw:    problem.Raw,
		})
	}
	return out
}

func buildCatalog(snap state.State, now time.Time) Catalog {
	catalog := Catalog{Sizes: len(snap.Catalog)}
	cards := make(map[int64]struct{}, len(snap.Catalog))
	barcodes := make(map[string]struct{}, len(snap.Catalog))
	for _, item := range snap.Catalog {
		cards[item.NmID] = struct{}{}
		if item.Barcode != "" {
			barcodes[item.Barcode] = struct{}{}
		}
	}
	catalog.Cards = len(cards)
	catalog.Barcodes = len(barcodes)
	if !snap.CatalogAt.IsZero() {
		catalog.FetchedAt = formatMSK(snap.CatalogAt)
		catalog.AgeMinutes = int(now.Sub(snap.CatalogAt).Minutes())
	}
	if last := snap.LastPass; last != nil {
		catalog.Unmapped = last.Unmapped
		catalog.Conflicts = last.Conflicts
	}
	return catalog
}

func buildCounters(snap state.State) Counters {
	counters := Counters{Positions: len(snap.Items)}
	for _, item := range snap.Items {
		if item.Terminal {
			counters.Terminal++
			continue
		}
		if !item.SentAt.IsZero() && item.Sent == item.Desired {
			counters.Confirmed++
		}
	}
	return counters
}

func buildLimiter(opts Options, pass *state.Pass) Limiter {
	limiter := Limiter{}
	if pass != nil {
		limiter.Requests = pass.Requests
	}
	if opts.Runtime.Limiter == nil {
		return limiter
	}
	rate := opts.Runtime.Limiter()
	limiter.Consecutive429 = rate.Consecutive429
	limiter.PausedForMS = rate.BlockedFor.Milliseconds()
	limiter.Paused = rate.BlockedFor > 0
	limiter.Banned = !rate.BannedUntil.IsZero() && rate.BannedUntil.After(time.Now())
	if limiter.Banned {
		limiter.BannedUntil = formatMSK(rate.BannedUntil)
	}
	return limiter
}

// проход, который идёт заметно дольше обычного, считается зависшим: иначе
// «ничего не отправляется» выглядит как «нечего отправлять».
func buildRunning(opts Options, now time.Time) Running {
	if opts.Runtime.PassStarted == nil {
		return Running{}
	}
	started := opts.Runtime.PassStarted()
	if started.IsZero() {
		return Running{}
	}
	limit := opts.StuckAfter
	if limit <= 0 {
		limit = 5 * time.Minute
		if opts.Interval > 0 {
			limit = max(2*opts.Interval, time.Minute)
		}
	}
	return Running{
		InProgress: true,
		StartedAt:  formatMSK(started),
		Stuck:      now.Sub(started) > limit,
	}
}

func buildQueue(opts Options) Queue {
	queue := Queue{}
	if opts.Runtime.QueueDepth != nil {
		queue.Depth = opts.Runtime.QueueDepth()
	}
	if opts.Runtime.AuthFailed != nil {
		queue.AuthStuck = opts.Runtime.AuthFailed()
	}
	return queue
}

// позиции, которые разошлись с WB: терминальный отказ, ошибка или неподтверждённое значение.
func buildProblems(snap state.State) []Problem {
	problems := make([]Problem, 0, len(snap.Items))
	for _, item := range snap.Items {
		if !item.Terminal && item.LastError == "" && (item.SentAt.IsZero() || item.Sent == item.Desired) {
			continue
		}
		problems = append(problems, Problem{
			ChrtID:     item.ChrtID,
			Barcode:    item.Barcode,
			VendorCode: item.VendorCode,
			Desired:    item.Desired,
			Sent:       item.Sent,
			Attempts:   item.Attempts,
			Error:      item.LastError,
			SentAt:     formatMSK(item.SentAt),
		})
	}
	sort.Slice(problems, func(i, j int) bool { return problems[i].ChrtID < problems[j].ChrtID })
	if len(problems) > maxProblems {
		problems = problems[:maxProblems]
	}
	return problems
}

// баннеры отвечают на вопрос «что сейчас не так»; порядок — от самого опасного.
func buildBanners(opts Options, snap state.State, status Status) []Banner {
	var banners []Banner

	if status.Pass.Stuck {
		banners = append(banners, Banner{Level: levelError,
			Title:  "Проход завис",
			Text:   "Проход идёт с " + status.Pass.StartedAt + " и не завершился. Отправка остатков стоит.",
			Action: "Посмотрите лог: logs/stocksync.log. Если проход не двигается, перезапустите сервис."})
	}
	if status.Queue.AuthStuck {
		banners = append(banners, Banner{Level: levelError,
			Title:  "Отправка остановлена",
			Text:   "WB отклонил токен (401/403). Остатки не отправляются до перезапуска с рабочим токеном.",
			Action: "Проверьте токен в .env и перезапустите сервис."})
	}
	if snap.UnreliableStreak > 0 {
		banners = append(banners, Banner{Level: levelError,
			Title:  "Выгрузке нельзя верить",
			Text:   describeStreak(snap.UnreliableStreak, opts.ZeroWait),
			Action: "Проверьте файл выгрузки: он читается с ошибками. Подробности в отчёте по выгрузке."})
	}
	if last := snap.LastPass; last != nil && last.Zeroed > 0 {
		banners = append(banners, Banner{Level: levelError,
			Title:  "Остатки обнулены",
			Text:   describeZeroed(last.Zeroed, opts.ZeroScope, last.DryRun),
			Action: "Проверьте, что файл выгрузки на месте и не пустой: нули уходят, когда товара нет в файле."})
	}
	if status.File.Stale {
		banners = append(banners, Banner{Level: levelWarn,
			Title:  "Выгрузка не обновляется",
			Text:   describeStale(status.File.AgeMinutes, opts.StaleAfter),
			Action: "Проверьте обмен со складской программой: файл должен обновляться сам."})
	}
	if !status.File.Exists {
		banners = append(banners, Banner{Level: levelError,
			Title:  "Файла выгрузки нет",
			Text:   "Сервис не может прочитать " + opts.StocksPath + ": " + status.File.Error,
			Action: "Положите файл по этому пути. Пока файла нет, остатки обнуляются, чтобы не продать лишнее."})
	}
	switch {
	case status.Mode.DryRun && status.Mode.Locked:
		banners = append(banners, Banner{Level: levelInfo, Key: "dry_run",
			Title: "Пробный режим включён настройкой",
			Text: "Запись в Wildberries выключена настройкой DRY_RUN=true. Кнопка «Включить запись» " +
				"не сработает: уберите настройку из .env и перезапустите сервис.",
			Action: "Уберите DRY_RUN=true из .env и перезапустите сервис."})
	case status.Mode.DryRun:
		banners = append(banners, Banner{Level: levelInfo, Key: "dry_run",
			Title: "Пробный режим (dry-run)",
			Text: "Остатки в Wildberries не меняются: сервис только показывает, что отправил бы. " +
				"Чтобы начать писать по-настоящему, нажмите «Включить запись в WB».",
			Action: "Нажмите «Включить запись в WB» — решение сохранится и переживёт перезапуск."})
	case !status.Mode.Confirmed:
		banners = append(banners, Banner{Level: levelWarn, Key: "first_run",
			Title:  "Первый запуск не подтверждён",
			Text:   "Отправка заблокирована до подтверждения (FIRST_RUN_CONFIRM).",
			Action: "Нажмите «Включить запись в WB», когда посмотрите план."})
	}
	if status.Catalog.Unmapped > 0 {
		banners = append(banners, Banner{Level: levelInfo,
			Title:  "Есть баркоды вне WB",
			Text:   describeUnmapped(status.Catalog.Unmapped),
			Action: "Если товар только что завели в WB, нажмите «Обновить каталог»."})
	}
	return banners
}

func reasonText(reason string) string {
	switch reason {
	case "start":
		return "запуск сервиса"
	case "interval":
		return "по таймеру"
	case "file_changed":
		return "файл изменился"
	case "manual":
		return "ручной запуск"
	default:
		return reason
	}
}

func durationText(ms int64) string {
	if ms < 1000 {
		return strconv.FormatInt(ms, 10) + " мс"
	}
	return strconv.FormatFloat(float64(ms)/1000, 'f', 1, 64) + " с"
}

// следующий плановый проход: наблюдатель может сработать раньше по изменению файла.
func nextPass(opts Options, pass *state.Pass) string {
	if pass == nil || opts.Interval <= 0 || pass.StartedAt.IsZero() {
		return ""
	}
	next := pass.StartedAt.Add(opts.Interval)
	// после простоя расписание из прошлого читается как сломанное
	if next.Before(time.Now()) {
		next = time.Now()
	}
	return formatMSK(next)
}

func humanBytes(size int64) string {
	const unit = 1024
	if size < unit {
		return strconv.FormatInt(size, 10) + " Б"
	}
	value := float64(size)
	for _, suffix := range []string{"КБ", "МБ", "ГБ"} {
		value /= unit
		if value < unit {
			return strconv.FormatFloat(value, 'f', 1, 64) + " " + suffix
		}
	}
	return strconv.FormatInt(size, 10) + " Б"
}

func formatMSK(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.In(msk).Format("02.01.2006 15:04:05")
}

func zeroWaitText(wait int) string {
	switch {
	case wait < 0:
		return "автообнуление отключено, нужно решение человека"
	case wait <= 1:
		return "обнуление срабатывает сразу"
	default:
		return "обнуление срабатывает после " + strconv.Itoa(wait) + " недостоверных проходов подряд"
	}
}

func describeStreak(streak, wait int) string {
	return "Недостоверных проходов подряд: " + strconv.Itoa(streak) + ". " +
		zeroWaitText(wait) + ". Остатки не изменены до подтверждения."
}

func describeZeroed(count int, scope string, dryRun bool) string {
	text := "Обнулено позиций: " + strconv.Itoa(count) + " (режим " + scope + ")."
	if dryRun {
		return text + " Это был пробный режим: в Wildberries ничего не ушло."
	}
	return text + " Проверьте выгрузку складской программы."
}

func describeStale(ageMinutes int, after time.Duration) string {
	return "Файл не менялся " + humanMinutes(ageMinutes) + " (порог " + humanMinutes(int(after.Minutes())) +
		"). Остатки не обнуляются, но могут быть неактуальными."
}

func describeUnmapped(count int) string {
	return "Баркодов из выгрузки нет в каталоге WB: " + strconv.Itoa(count) +
		". Они пропускаются: остаток по ним отправить некуда."
}
