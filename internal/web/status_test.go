// Страница статуса, JSON и healthz: формат времени, баннеры и коды ответов.
package web

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"stocksync/internal/delivery"
	"stocksync/internal/state"
)

func TestBuildUsesMoscowTime(t *testing.T) {
	utc := time.Date(2026, 12, 6, 11, 57, 0, 0, time.UTC)
	status := Build(utc, testOptions(t), state.State{})

	if status.GeneratedMSK != "06.12.2026 14:57:00" {
		t.Fatalf("generated = %q, want MSK", status.GeneratedMSK)
	}
	if status.GeneratedAt.Location() != utc.Location() {
		t.Fatal("JSON должен остаться в исходной зоне, MSK — только для отображения")
	}
}

func TestBuildMarksStaleFile(t *testing.T) {
	opts := testOptions(t)
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(opts.StocksPath, old, old); err != nil {
		t.Fatalf("chtimes: %v", err)
	}

	status := Build(time.Now(), opts, state.State{})

	if !status.File.Stale || status.File.AgeMinutes < 100 {
		t.Fatalf("file = %+v", status.File)
	}
	if !hasBanner(status, "Выгрузка не обновляется") {
		t.Fatalf("баннер об устаревании не появился: %+v", status.Banners)
	}
	if status.Health != levelWarn {
		t.Fatalf("health = %q, want warn", status.Health)
	}
}

func TestBuildBannersForZeroingAndStreak(t *testing.T) {
	opts := testOptions(t)
	snap := state.State{
		UnreliableStreak: 2,
		LastPass:         &state.Pass{Zeroed: 12, Reason: "interval"},
	}

	status := Build(time.Now(), opts, snap)

	if !hasBanner(status, "Остатки обнулены") || !hasBanner(status, "Выгрузке нельзя верить") {
		t.Fatalf("banners = %+v", status.Banners)
	}
	if status.Health != levelError {
		t.Fatalf("health = %q, want error", status.Health)
	}
}

func TestBuildBannersWhenZeroingDisabled(t *testing.T) {
	opts := testOptions(t)
	opts.ZeroWait = -1

	status := Build(time.Now(), opts, state.State{UnreliableStreak: 5})

	if !strings.Contains(textOf(status, "Выгрузке нельзя верить"), "отключено") {
		t.Fatalf("текст баннера не объясняет отключение: %+v", status.Banners)
	}
}

func TestBuildHidesConfirmedPositionsFromProblems(t *testing.T) {
	snap := state.State{Items: map[string]*state.Item{
		"1": {ChrtID: 1, Desired: 5, Sent: 5, SentAt: time.Now()},
		"2": {ChrtID: 2, Desired: 5, Sent: 0, SentAt: time.Now()},
		"3": {ChrtID: 3, Desired: 5, Sent: 5, Terminal: true, LastError: "NotFound"},
	}}

	status := Build(time.Now(), testOptions(t), snap)

	if len(status.Problems) != 2 {
		t.Fatalf("problems = %+v, want 2", status.Problems)
	}
	if status.Counters.Confirmed != 1 || status.Counters.Terminal != 1 {
		t.Fatalf("counters = %+v", status.Counters)
	}
}

// отсутствие файла — штатный режим ТЗ: остатки обнуляются, сервис жив.
// 503 здесь заставил бы Docker и systemd перезапускать здоровый сервис по кругу.
func TestHealthzIsOkWhenFileIsMissing(t *testing.T) {
	opts := testOptions(t)
	opts.StocksPath = filepath.Join(t.TempDir(), "нет.csv")
	server := testServer(t, opts, state.State{})

	response := get(t, server, "/healthz")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", response.StatusCode)
	}
}

func TestHealthzStopsOnAuthFailure(t *testing.T) {
	opts := testOptions(t)
	opts.Runtime.AuthFailed = func() bool { return true }
	server := testServer(t, opts, state.State{})

	if code := get(t, server, "/healthz").StatusCode; code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", code)
	}
}

func TestHealthzIsOkOnStaleFile(t *testing.T) {
	server := testServer(t, testOptions(t), state.State{})

	if code := get(t, server, "/healthz").StatusCode; code != http.StatusOK {
		t.Fatalf("status = %d, want 200: устаревший файл не повод считать сервис мёртвым", code)
	}
}

func TestStatusJSONShape(t *testing.T) {
	snap := state.State{Items: map[string]*state.Item{"101": {ChrtID: 101, Desired: 5, Sent: 5, SentAt: time.Now()}}}
	server := testServer(t, testOptions(t), snap)

	response := get(t, server, "/api/status")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", response.StatusCode)
	}
	if got := response.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("cache-control = %q", got)
	}

	var status Status
	if err := json.Unmarshal([]byte(readBody(t, response)), &status); err != nil {
		t.Fatalf("json: %v", err)
	}
	if status.Warehouse.ID != 918681 || status.ReloadKey == "" {
		t.Fatalf("status = %+v", status)
	}
}

func TestPageRendersEmptyState(t *testing.T) {
	opts := testOptions(t)
	opts.VerifyAfterSend = true
	server := testServer(t, opts, state.State{})

	response := get(t, server, "/")
	body := readBody(t, response)

	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", response.StatusCode)
	}
	for _, want := range []string{"Синхронизация остатков", "Проходов ещё не было", "Расхождений нет"} {
		if !strings.Contains(body, want) {
			t.Fatalf("на странице нет %q", want)
		}
	}
}

func TestPageRendersProblemsAndBanners(t *testing.T) {
	snap := state.State{
		UnreliableStreak: 2,
		LastPass:         &state.Pass{StartedAt: time.Now(), Zeroed: 1, Reason: "interval"},
		Items: map[string]*state.Item{
			"101": {ChrtID: 101, Barcode: "2000000000001", VendorCode: "TS-1", Desired: 5, Sent: 0,
				SentAt: time.Now(), Attempts: 3, LastError: "NotFound"},
		},
	}

	body := readBody(t, get(t, testServer(t, testOptions(t), snap), "/"))

	for _, want := range []string{"Остатки обнулены", "Выгрузке нельзя верить", "2000000000001", "TS-1", "NotFound"} {
		if !strings.Contains(body, want) {
			t.Fatalf("на странице нет %q", want)
		}
	}
}

func TestPageHidesMissingPaths(t *testing.T) {
	server := testServer(t, testOptions(t), state.State{})

	if code := get(t, server, "/nope").StatusCode; code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", code)
	}
}

func TestStaticAssetsAreServed(t *testing.T) {
	server := testServer(t, testOptions(t), state.State{})

	response := get(t, server, "/static/status.css")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", response.StatusCode)
	}
	if !strings.Contains(readBody(t, response), "--card") {
		t.Fatal("css не отдан")
	}
}

// числа обновляются на месте, поэтому новый проход не требует перезагрузки страницы.
func TestReloadKeyIgnoresNumbers(t *testing.T) {
	opts := testOptions(t)
	pass := func(sent int) *state.Pass { return &state.Pass{StartedAt: time.Now(), Sent: sent, Changed: sent} }
	before := Build(time.Now(), opts, state.State{LastPass: pass(0)})
	after := Build(time.Now(), opts, state.State{LastPass: pass(5)})

	if before.ReloadKey != after.ReloadKey {
		t.Fatal("смена чисел не должна перезагружать страницу")
	}
}

func TestReloadKeyFollowsBanners(t *testing.T) {
	opts := testOptions(t)
	before := Build(time.Now(), opts, state.State{})
	after := Build(time.Now(), opts, state.State{UnreliableStreak: 2})

	if before.ReloadKey == after.ReloadKey {
		t.Fatal("новый баннер должен перерисовать страницу")
	}
}

func TestStuckPassIsReported(t *testing.T) {
	opts := testOptions(t)
	opts.Runtime.PassStarted = func() time.Time { return time.Now().Add(-time.Hour) }

	status := Build(time.Now(), opts, state.State{})

	if !status.Pass.Stuck || !hasBanner(status, "Проход завис") {
		t.Fatalf("зависший проход не замечен: %+v", status.Pass)
	}
	if code := get(t, testServer(t, opts, state.State{}), "/healthz").StatusCode; code != http.StatusServiceUnavailable {
		t.Fatalf("healthz = %d, want 503", code)
	}
}

func TestHumanBytes(t *testing.T) {
	cases := map[int64]string{512: "512 Б", 2048: "2.0 КБ", 3 << 20: "3.0 МБ"}
	for size, want := range cases {
		if got := humanBytes(size); got != want {
			t.Fatalf("humanBytes(%d) = %q, want %q", size, got, want)
		}
	}
}

func testOptions(t *testing.T) Options {
	t.Helper()
	path := filepath.Join(t.TempDir(), "stocks.csv")
	if err := os.WriteFile(path, []byte("баркод;остаток\n2000000000001;5\n"), 0o644); err != nil {
		t.Fatalf("write csv: %v", err)
	}
	return Options{
		WarehouseID:   918681,
		WarehouseName: "Основной склад",
		StaleAfter:    30 * time.Minute,
		ZeroWait:      2,
		ZeroScope:     "catalog",
		StocksPath:    path,
		Interval:      time.Minute,
	}
}

func testServer(t *testing.T, opts Options, snap state.State) http.Handler {
	t.Helper()
	store, err := state.Open(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatalf("open state: %v", err)
	}
	if err := store.Update(func(st *state.State) { *st = snap }); err != nil {
		t.Fatalf("seed state: %v", err)
	}

	server, err := NewServer("127.0.0.1:0", opts, store, slog.New(slog.NewTextHandler(io.Discard, nil)), Deps{})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	return server.Handler()
}

// сервер с подключёнными действиями: без них панель кнопок не рендерится.
func testServerWithActions(t *testing.T, opts Options, snap state.State) http.Handler {
	t.Helper()
	store, err := state.Open(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatalf("open state: %v", err)
	}
	if err := store.Update(func(st *state.State) { *st = snap }); err != nil {
		t.Fatalf("seed state: %v", err)
	}
	server, err := NewServer("127.0.0.1:0", opts, store, slog.New(slog.NewTextHandler(io.Discard, nil)),
		Deps{Actions: &Actions{Store: store, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	return server.Handler()
}

func get(t *testing.T, handler http.Handler, path string) *http.Response {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
	return recorder.Result()
}

func readBody(t *testing.T, response *http.Response) string {
	t.Helper()
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return string(body)
}

func hasBanner(status Status, title string) bool {
	for _, banner := range status.Banners {
		if banner.Title == title {
			return true
		}
	}
	return false
}

func textOf(status Status, title string) string {
	for _, banner := range status.Banners {
		if banner.Title == title {
			return banner.Text
		}
	}
	return ""
}

func TestStatusCarriesExportReport(t *testing.T) {
	opts := testOptions(t)
	snap := state.State{LastPass: &state.Pass{
		Reason:           "start",
		BadRows:          2,
		Unmapped:         1,
		ProblemsOmitted:  3,
		Problems:         []state.PassProblem{{Line: 4, Level: "warn", Reason: "некорректный баркод", Raw: "ABC;1"}},
		UnmappedBarcodes: []string{"2099999999999"},
	}}

	status := Build(time.Now(), opts, snap)
	if status.LastPass == nil || len(status.LastPass.Problems) != 1 {
		t.Fatalf("отчёт по строкам должен попадать в статус: %+v", status.LastPass)
	}
	if status.LastPass.Problems[0].Line != 4 || status.LastPass.ProblemsOmitted != 3 {
		t.Fatalf("строка отчёта потерялась: %+v", status.LastPass.Problems[0])
	}
	if len(status.LastPass.UnmappedBarcodes) != 1 {
		t.Fatalf("список несопоставленных баркодов должен попадать в статус: %+v", status.LastPass)
	}
}

func TestPageRendersExportReport(t *testing.T) {
	handler := testServer(t, testOptions(t), state.State{LastPass: &state.Pass{
		Reason:           "start",
		BadRows:          1,
		Unmapped:         1,
		Problems:         []state.PassProblem{{Line: 7, Level: "warn", Reason: "некорректный баркод", Raw: "ABC;1"}},
		UnmappedBarcodes: []string{"2099999999999"},
	}})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))
	body := recorder.Body.String()

	for _, want := range []string{"Отчёт по выгрузке", "некорректный баркод", "2099999999999", "Обновить каталог"} {
		if !strings.Contains(body, want) {
			t.Errorf("на странице нет %q", want)
		}
	}
}

func TestPageExplainsJargon(t *testing.T) {
	handler := testServer(t, testOptions(t), state.State{})
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))
	body := recorder.Body.String()

	for _, want := range []string{
		"Что значат слова на этой странице",
		"Пробный режим",
		"chrtId",
		"Вне каталога WB",
		"Подтверждено чтением",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("на странице нет пояснения %q", want)
		}
	}
	if strings.Contains(body, ">dry-run<") {
		t.Error("слово dry-run не должно оставаться без пояснения")
	}
}

func TestBannerExplainsLockedWriting(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	opts.Locked = true

	banners := Build(time.Now(), opts, state.State{}).Banners
	found := false
	for _, banner := range banners {
		if strings.Contains(banner.Text, "DRY_RUN=true") {
			found = true
		}
		if strings.Contains(banner.Text, "нажмите «Включить запись") {
			t.Fatalf("нельзя звать нажимать выключенную кнопку: %q", banner.Text)
		}
	}
	if !found {
		t.Fatalf("баннер должен объяснять, что запись запрещена настройкой: %+v", banners)
	}
}

func TestConfirmButtonHiddenWhenWritingIsOn(t *testing.T) {
	handler := testServer(t, testOptions(t), state.State{})
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))

	if strings.Contains(recorder.Body.String(), `data-action="confirm"`) {
		t.Error("когда запись уже включена, кнопка подтверждения не нужна")
	}
}

func TestConfirmButtonShownWhenPaused(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	handler := testServerWithActions(t, opts, state.State{})
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))

	if !strings.Contains(recorder.Body.String(), `data-action="confirm"`) {
		t.Error("при включённой паузе кнопка подтверждения обязана быть")
	}
}

// подтверждение можно дать настройкой CONFIRMED=true: страница обязана это учитывать,
// иначе она говорит «не пишет», пока сервис пишет.
func TestStatusHonoursConfirmedFromConfig(t *testing.T) {
	opts := testOptions(t)
	opts.Confirmed = true
	server := testServer(t, opts, state.State{})

	response := get(t, server, "/api/status")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", response.StatusCode)
	}
	var status Status
	if err := json.Unmarshal([]byte(readBody(t, response)), &status); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if !status.Mode.Confirmed {
		t.Fatalf("подтверждение из настройки не учтено: %+v", status.Mode)
	}
	if status.Mode.DryRun {
		t.Fatal("запись включена настройкой, а страница показывает пробный режим")
	}
}

func TestActionRejectsHostRebinding(t *testing.T) {
	server := testServerWithActions(t, testOptions(t), state.State{})

	request := httptest.NewRequest(http.MethodPost, "/actions/pass", nil)
	request.Host = "attacker.example"
	request.Header.Set("Origin", "http://attacker.example")
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusForbidden {
		t.Fatalf("чужой домен получил %d: подмена Host открывает кнопки записи", recorder.Code)
	}
}

func TestPageForbidsFraming(t *testing.T) {
	server := testServer(t, testOptions(t), state.State{})

	response := get(t, server, "/")
	if response.Header.Get("X-Frame-Options") == "" {
		t.Fatal("страницу можно вставить в чужой iframe и подсунуть клик по кнопке записи")
	}
	if response.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("нет X-Content-Type-Options: nosniff")
	}
}

func TestDirectoryInsteadOfExportIsNotTreatedAsFile(t *testing.T) {
	opts := testOptions(t)
	opts.StocksPath = t.TempDir()
	status := Build(time.Now(), opts, state.State{})

	if status.File.Exists && status.File.Error == "" {
		t.Fatalf("каталог показан как выгрузка: %+v", status.File)
	}
}

func TestFutureFileAgeIsNotNegative(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stocks.csv")
	if err := os.WriteFile(path, []byte("баркод;остаток\n"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	future := time.Now().Add(89 * time.Minute)
	if err := os.Chtimes(path, future, future); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	opts := testOptions(t)
	opts.StocksPath = path

	status := Build(time.Now(), opts, state.State{})
	if status.File.AgeMinutes < 0 {
		t.Fatalf("возраст выгрузки отрицательный: %d мин", status.File.AgeMinutes)
	}
}

func TestNextPassIsNotInThePast(t *testing.T) {
	opts := testOptions(t)
	now := time.Now()
	status := Build(now, opts, state.State{LastPass: &state.Pass{StartedAt: now.Add(-3 * time.Hour)}})

	if status.NextPassMSK != "" {
		parsed, err := time.ParseInLocation("02.01.2006 15:04", status.NextPassMSK, msk)
		if err == nil && parsed.Before(now.Add(-time.Minute)) {
			t.Fatalf("следующий проход в прошлом: %s при текущем %s",
				status.NextPassMSK, now.In(msk).Format("02.01.2006 15:04"))
		}
	}
}

// проверка чтением выключена: страница не имеет права утверждать, что остатки подтверждены.
func TestPageDoesNotClaimVerificationWhenDisabled(t *testing.T) {
	opts := testOptions(t)
	opts.VerifyAfterSend = false
	handler := testServer(t, opts, state.State{})

	body := readBody(t, get(t, handler, "/"))
	if strings.Contains(body, "подтверждено чтением из WB") {
		t.Fatal("проверка чтением выключена, а страница утверждает, что всё подтверждено")
	}
	if !strings.Contains(body, "VERIFY_AFTER_SEND=false") {
		t.Fatal("причина не названа")
	}
}

// «расхождений нет» и «проверки не было» — взаимоисключающие утверждения в одном абзаце.
func TestPageDoesNotClaimNoDivergencesWithoutVerification(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	handler := testServer(t, opts, state.State{LastPass: &state.Pass{StartedAt: time.Now()}})

	body := readBody(t, get(t, handler, "/"))
	if strings.Contains(body, "Расхождений нет") {
		t.Fatal("проверки не было, а страница утверждает, что расхождений нет")
	}
	if !strings.Contains(body, "Не проверялось") {
		t.Fatal("страница не говорит, что сверки не было")
	}
}

// заголовок проблемы живёт в сводке: в списке задач остаётся только действие.
func TestAttentionDoesNotRepeatSummaryHeadline(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(opts.StocksPath, old, old); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	handler := testServer(t, opts, state.State{
		LastPass: &state.Pass{StartedAt: time.Now(), ExportState: state.ExportOK},
	})

	body := readBody(t, get(t, handler, "/"))
	if strings.Contains(body, "<strong>Выгрузка не обновляется</strong>") {
		t.Fatal("заголовок проблемы повторяется в списке задач")
	}
	if !strings.Contains(body, "Что сделать:") {
		t.Fatal("в списке задач пропало действие")
	}
}

// страница отвечает на вопрос менеджера сверху: совпадают ли остатки и что делать.
func TestSummaryAnswersManagerQuestion(t *testing.T) {
	opts := testOptions(t)
	status := Build(time.Now(), opts, state.State{
		LastPass: &state.Pass{StartedAt: time.Now(), Changed: 3, Sent: 3},
		Items:    map[string]*state.Item{"100": {ChrtID: 100, Sent: 3}},
	})

	if status.Summary.Headline != "Остатки на Wildberries совпадают с выгрузкой" {
		t.Fatalf("главный ответ = %q", status.Summary.Headline)
	}
	if !strings.Contains(status.Summary.Detail, "1 позиция") {
		t.Fatalf("во второй строке нет числа позиций: %q", status.Summary.Detail)
	}
}

func TestSummaryNamesTheProblemFirst(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	status := Build(time.Now(), opts, state.State{LastPass: &state.Pass{StartedAt: time.Now(), DryRun: true}})

	if !strings.Contains(status.Summary.Headline, "Пробный режим") {
		t.Fatalf("в пробном режиме главный ответ должен это называть: %q", status.Summary.Headline)
	}
}

// пояснения про режим не повторяются рядом с кнопками и в списке заметок.
func TestNotesSkipModeWhenActionsAreVisible(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	handler := testServerWithActions(t, opts, state.State{})

	body := readBody(t, get(t, handler, "/"))
	if strings.Count(body, "DRY_RUN=true") > 2 {
		t.Fatalf("про DRY_RUN=true сказано больше двух раз")
	}
	if !strings.Contains(body, "Включить запись в WB") {
		t.Fatal("кнопки включения записи нет")
	}
}

// в пробном режиме состояние позиций не пишется, но число всё равно должно быть видно.
func TestSummaryCountsPositionsInDryRun(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	status := Build(time.Now(), opts, state.State{
		LastPass: &state.Pass{StartedAt: time.Now(), Sent: 2885, DryRun: true},
	})

	if !strings.Contains(status.Summary.Detail, "2885 позиций") {
		t.Fatalf("в пробном режиме число позиций потерялось: %q", status.Summary.Detail)
	}
}

// вкладка должна отличаться от остальных: иконка есть в разметке и отдаётся по адресу.
func TestPageHasFavicon(t *testing.T) {
	handler := testServerWithActions(t, testOptions(t), state.State{})

	body := readBody(t, get(t, handler, "/"))
	if !strings.Contains(body, `href="/static/favicon.svg"`) {
		t.Fatal("в <head> нет иконки вкладки")
	}

	response := get(t, handler, "/static/favicon.svg")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("иконка не отдаётся: %d", response.StatusCode)
	}
	if ct := response.Header.Get("Content-Type"); !strings.Contains(ct, "image/svg") {
		t.Fatalf("неожиданный Content-Type иконки: %q", ct)
	}
}

// пустой файл и файл из мусора — разные сообщения: искать надо разное.
func TestSummaryNamesExportState(t *testing.T) {
	cases := map[string]string{
		state.ExportMissing:    "Файла выгрузки нет",
		state.ExportEmpty:      "Файл выгрузки пуст",
		state.ExportUnreadable: "Файл выгрузки не читается",
		state.ExportUnreliable: "Выгрузке нельзя верить",
	}

	for export, want := range cases {
		opts := testOptions(t)
		status := Build(time.Now(), opts, state.State{
			UnreliableStreak: 1,
			LastPass:         &state.Pass{StartedAt: time.Now(), ExportState: export},
		})

		if !strings.Contains(status.Summary.Headline, want) {
			t.Errorf("%s: сводка = %q, ожидалось %q", export, status.Summary.Headline, want)
		}
		if strings.Contains(status.Summary.Headline, "строки читаются с ошибками") && export != state.ExportUnreliable {
			t.Errorf("%s: сводка говорит про ошибки в строках: %q", export, status.Summary.Headline)
		}
	}
}

// причины прохода видны человеку, а не только в JSON.
func TestPageShowsPassReasons(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	handler := testServer(t, opts, state.State{
		UnreliableStreak: 1,
		LastPass: &state.Pass{StartedAt: time.Now(), ExportState: state.ExportEmpty,
			Warnings: []string{"файл выгрузки пуст", "обнуление ждёт подтверждения: 1 из 2"}},
	})

	body := readBody(t, get(t, handler, "/"))
	for _, want := range []string{"файл выгрузки пуст", "обнуление ждёт подтверждения: 1 из 2"} {
		if !strings.Contains(body, want) {
			t.Errorf("на странице нет причины %q", want)
		}
	}
}

// одна и та же причина не показывается дважды: в замечании и в карточке.
func TestReasonsAreNotRepeatedInCard(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	status := Build(time.Now(), opts, state.State{
		UnreliableStreak: 1,
		LastPass: &state.Pass{StartedAt: time.Now(), ExportState: state.ExportEmpty,
			Warnings: []string{"файл выгрузки пуст"}},
	})

	if len(status.CardReasons) != 0 {
		t.Fatalf("причина повторяется в карточке: %v", status.CardReasons)
	}
	if len(status.Attention) == 0 || len(status.Attention[0].Reasons) == 0 {
		t.Fatal("причина должна быть в замечании")
	}
}

func TestReasonsStayInCardWhenNothingNeedsAttention(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	status := Build(time.Now(), opts, state.State{
		LastPass: &state.Pass{StartedAt: time.Now(), ExportState: state.ExportOK,
			Warnings: []string{"файл изменился во время чтения: проход отложен"}},
	})

	if len(status.CardReasons) != 1 {
		t.Fatalf("причина потерялась: %v", status.CardReasons)
	}
}

// без файла замечание о недостоверном содержимом бессмысленно.
func TestMissingFileGivesOneNote(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	opts.StocksPath = filepath.Join(t.TempDir(), "нет-такого.csv")
	status := Build(time.Now(), opts, state.State{
		UnreliableStreak: 1,
		LastPass:         &state.Pass{StartedAt: time.Now(), ExportState: state.ExportMissing},
	})

	if len(status.Attention) != 1 {
		t.Fatalf("замечаний = %d, ожидалось 1: %+v", len(status.Attention), status.Attention)
	}
	if status.Attention[0].Title != "Файла выгрузки нет" {
		t.Fatalf("замечание = %q", status.Attention[0].Title)
	}
}

// английский текст ОС в интерфейсе читать некому.
func TestFileErrorIsRussian(t *testing.T) {
	opts := testOptions(t)
	opts.StocksPath = filepath.Join(t.TempDir(), "нет-такого.csv")

	status := Build(time.Now(), opts, state.State{})
	if strings.Contains(status.File.Error, "no such file") {
		t.Fatalf("английская ошибка на странице: %q", status.File.Error)
	}
	if status.File.Error != "файла нет по этому пути" {
		t.Fatalf("ошибка = %q", status.File.Error)
	}
}

// повторы — единственное место, где видно выполнение «повторять, пока не пройдёт».
func TestPageShowsRetriesAndTerminal(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	handler := testServer(t, opts, state.State{
		LastPass: &state.Pass{StartedAt: time.Now(), ExportState: state.ExportOK, Retries: 3},
		Items: map[string]*state.Item{
			"101": {ChrtID: 101, Barcode: "2000000000001", Desired: 5, Terminal: true, Attempts: 4},
		},
	})

	body := readBody(t, get(t, handler, "/"))
	for _, want := range []string{"повторов", "окончательно отказано"} {
		if !strings.Contains(body, want) {
			t.Errorf("на странице нет %q", want)
		}
	}
}

func TestPageHidesTerminalWhenThereAreNone(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	handler := testServer(t, opts, state.State{
		LastPass: &state.Pass{StartedAt: time.Now(), ExportState: state.ExportOK},
	})

	body := readBody(t, get(t, handler, "/"))
	if strings.Contains(body, "окончательно отказано") {
		t.Fatal("строка про окончательные отказы не должна появляться, когда их нет")
	}
}

// «первые 200» без полного числа читается как «всего 200».
func TestProblemsShowTotal(t *testing.T) {
	items := map[string]*state.Item{}
	for i := 0; i < maxProblems+50; i++ {
		id := int64(1000 + i)
		items[strconv.FormatInt(id, 10)] = &state.Item{
			ChrtID: id, Barcode: "2000000000001", Desired: 5, Attempts: 2, LastError: "NotFound",
		}
	}
	opts := testOptions(t)
	opts.DryRun = true
	handler := testServer(t, opts, state.State{Items: items})

	body := readBody(t, get(t, handler, "/"))
	want := "из " + strconv.Itoa(maxProblems+50)
	if !strings.Contains(body, want) {
		t.Fatalf("нет полного числа расхождений %q", want)
	}
}

func TestProblemsDoNotMentionTruncationWhenAllShown(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	handler := testServer(t, opts, state.State{Items: map[string]*state.Item{
		"101": {ChrtID: 101, Barcode: "2000000000001", Desired: 5, Attempts: 2, LastError: "NotFound"},
	}})

	body := readBody(t, get(t, handler, "/"))
	if strings.Contains(body, "Показаны первые") {
		t.Fatal("фраза про обрезку не должна появляться, когда показаны все")
	}
}

// значение настройки на странице читать некому.
func TestZeroScopeIsSpelledOut(t *testing.T) {
	for scope, want := range map[string]string{
		"catalog":    "по каталогу WB",
		"last_known": "по последним известным остаткам",
		"warehouse":  "по складу WB",
	} {
		text := describeZeroed(12, scope, false)
		if !strings.Contains(text, want) {
			t.Errorf("%s: текст = %q, ожидалось %q", scope, text, want)
		}
		if strings.Contains(text, "режим "+scope) {
			t.Errorf("%s: на странице осталось значение настройки: %q", scope, text)
		}
	}
}

// идущий проход — это событие, о котором человек должен знать.
func TestSummaryTellsAboutRunningPass(t *testing.T) {
	opts := testOptions(t)
	opts.Runtime.PassStarted = func() time.Time { return time.Now().Add(-10 * time.Second) }

	status := Build(time.Now(), opts, state.State{})
	if !strings.Contains(status.Summary.Headline, "Идёт проход") {
		t.Fatalf("сводка = %q", status.Summary.Headline)
	}
	if !strings.Contains(status.Summary.Detail, "начался в") {
		t.Fatalf("в сводке нет времени начала: %q", status.Summary.Detail)
	}
}

func TestScheduledPassBlocksActions(t *testing.T) {
	opts := testOptions(t)
	opts.Runtime.PassStarted = func() time.Time { return time.Now() }
	handler := testServerWithActions(t, opts, state.State{})

	body := readBody(t, get(t, handler, "/"))
	if !strings.Contains(body, "busy") {
		t.Fatal("страница должна быть занята, пока идёт плановый проход")
	}
}

func TestTokenWarning(t *testing.T) {
	opts := testOptions(t)
	opts.TokenWarnDays = 7
	now := time.Now()

	cases := []struct {
		name   string
		expiry time.Time
		warn   bool
	}{
		{"скоро", now.Add(6 * 24 * time.Hour), true},
		{"далеко", now.Add(30 * 24 * time.Hour), false},
		{"неизвестно", time.Time{}, false},
	}
	for _, tc := range cases {
		status := Build(now, opts, state.State{TokenExpiresAt: tc.expiry})
		if status.Token.Warn != tc.warn {
			t.Errorf("%s: warn = %v, ожидалось %v", tc.name, status.Token.Warn, tc.warn)
		}
	}

	opts.TokenWarnDays = 0
	status := Build(now, opts, state.State{TokenExpiresAt: now.Add(24 * time.Hour)})
	if status.Token.Warn {
		t.Error("TOKEN_WARN_DAYS=0 должен отключать предупреждение")
	}
}

// пустой файл сам объясняет, почему остатков нет: «не обновляется» рядом с ним — шум.
func TestStaleFileIsQuietWhenExportIsUnusable(t *testing.T) {
	opts := testOptions(t)
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(opts.StocksPath, old, old); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	status := Build(time.Now(), opts, state.State{
		LastPass: &state.Pass{StartedAt: time.Now(), ExportState: state.ExportEmpty},
	})

	for _, banner := range status.Banners {
		if banner.Title == "Выгрузка не обновляется" {
			t.Fatal("про пустой файл нечего говорить, что он не обновляется")
		}
	}
}

// про устаревший файл уже сказано баннером: в карточке та же фраза не повторяется.
func TestStaleReasonIsNotRepeatedInCard(t *testing.T) {
	opts := testOptions(t)
	opts.DryRun = true
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(opts.StocksPath, old, old); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	status := Build(time.Now(), opts, state.State{
		LastPass: &state.Pass{StartedAt: time.Now(), ExportState: state.ExportOK,
			Warnings: []string{delivery.StaleReasonPrefix + " 2 ч 0 мин при пороге 30 мин: остатки не обнуляются"}},
	})

	if len(status.CardReasons) != 0 {
		t.Fatalf("свежесть повторяется в карточке: %v", status.CardReasons)
	}
}
