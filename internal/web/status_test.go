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
	"strings"
	"testing"
	"time"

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

func TestHealthzReportsMissingFile(t *testing.T) {
	opts := testOptions(t)
	opts.StocksPath = filepath.Join(t.TempDir(), "нет.csv")
	server := testServer(t, opts, state.State{})

	response := get(t, server, "/healthz")
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", response.StatusCode)
	}
	if !strings.Contains(readBody(t, response), "missing") {
		t.Fatal("причина отказа не названа")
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
	server := testServer(t, testOptions(t), state.State{})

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
