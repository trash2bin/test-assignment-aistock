// Слой операций: мгновенный ответ, запрет параллельного запуска, журнал и действия.
package web

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"stocksync/internal/delivery"
	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

func TestOpReturnsIDBeforeWorkFinishes(t *testing.T) {
	ops := NewOps(context.Background(), nil)
	release := make(chan struct{})

	op, err := ops.Start(ActionPass, "проход", func(ctx context.Context) (string, []OpDetail, error) {
		<-release
		return "готово", nil, nil
	})
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if op.ID == "" || op.State != OpRunning {
		t.Fatalf("op = %+v", op)
	}

	snapshot := ops.Snapshot()
	if len(snapshot) != 1 || snapshot[0].State != OpRunning {
		t.Fatalf("операция должна быть видна сразу: %+v", snapshot)
	}

	close(release)
	waitForOp(t, ops, op.ID, OpOK)
}

func TestOpsRejectSecondOperation(t *testing.T) {
	ops := NewOps(context.Background(), nil)
	release := make(chan struct{})
	defer close(release)

	if _, err := ops.Start(ActionPass, "проход", func(ctx context.Context) (string, []OpDetail, error) {
		<-release
		return "", nil, nil
	}); err != nil {
		t.Fatalf("first: %v", err)
	}

	if _, err := ops.Start(ActionCheck, "проверка", func(ctx context.Context) (string, []OpDetail, error) {
		return "", nil, nil
	}); err != ErrBusy {
		t.Fatalf("вторая операция должна быть отклонена, получили %v", err)
	}
}

func TestOpsJournalKeepsLastFifty(t *testing.T) {
	ops := NewOps(context.Background(), nil)
	for i := 0; i < 60; i++ {
		if _, err := ops.Start(ActionCheck, "проверка", func(ctx context.Context) (string, []OpDetail, error) {
			return "ок", nil, nil
		}); err != nil {
			t.Fatalf("start %d: %v", i, err)
		}
		for ops.Running() {
			time.Sleep(time.Millisecond)
		}
	}

	snapshot := ops.Snapshot()
	if len(snapshot) != maxOps {
		t.Fatalf("журнал держит %d записей, want %d", len(snapshot), maxOps)
	}
	if snapshot[0].ID == snapshot[len(snapshot)-1].ID {
		t.Fatal("журнал должен хранить разные операции")
	}
}

func TestOpsErrorTextStaysRussianForUI(t *testing.T) {
	ops := NewOps(context.Background(), nil)

	op, err := ops.Start(ActionCatalog, "обновление каталога", func(ctx context.Context) (string, []OpDetail, error) {
		return "каталог не обновлён", nil, errors.New("catalog refresh failed")
	})
	if err != nil {
		t.Fatalf("start: %v", err)
	}

	finished := waitForOp(t, ops, op.ID, OpError)
	if finished.Message != "каталог не обновлён" {
		t.Fatalf("сообщение для UI = %q", finished.Message)
	}
}

func TestOpsReportFailure(t *testing.T) {
	ops := NewOps(context.Background(), nil)

	op, err := ops.Start(ActionCheck, "проверка", func(ctx context.Context) (string, []OpDetail, error) {
		return "проверка не пройдена: ping", []OpDetail{{Title: "ping", OK: false, Text: "401"}}, context.DeadlineExceeded
	})
	if err != nil {
		t.Fatalf("start: %v", err)
	}

	finished := waitForOp(t, ops, op.ID, OpError)
	if !strings.Contains(finished.Message, "не пройдена") || len(finished.Details) != 1 {
		t.Fatalf("в журнал должен попасть текст для человека: %+v", finished)
	}
}

func TestActionRejectsForeignOrigin(t *testing.T) {
	_, handler := testActionServer(t, testActions(t))

	request := httptest.NewRequest(http.MethodPost, "/actions/pass", nil)
	request.Header.Set("Origin", "https://evil.example")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusForbidden {
		t.Fatalf("чужой Origin должен получать 403, получено %d", recorder.Code)
	}
}

func TestActionAcceptsSameOrigin(t *testing.T) {
	server, handler := testActionServer(t, testActions(t))

	request := httptest.NewRequest(http.MethodPost, "/actions/pass", nil)
	request.Host = "127.0.0.1:8080"
	request.Header.Set("Origin", "http://127.0.0.1:8080")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("свой Origin должен проходить, получено %d: %s", recorder.Code, recorder.Body.String())
	}
	waitIdle(t, server)
}

func TestActionUnknownKind(t *testing.T) {
	_, handler := testActionServer(t, nil)

	if code := post(t, handler, "/actions/nope").StatusCode; code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", code)
	}
}

func TestActionWithoutActionsIsUnavailable(t *testing.T) {
	_, handler := testActionServer(t, nil)

	if code := post(t, handler, "/actions/pass").StatusCode; code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", code)
	}
}

func TestActionConflictsWhileBusy(t *testing.T) {
	server, handler := testActionServer(t, testActions(t))
	release := make(chan struct{})
	defer close(release)

	if _, err := server.ops.Start(ActionPass, "проход", func(ctx context.Context) (string, []OpDetail, error) {
		<-release
		return "", nil, nil
	}); err != nil {
		t.Fatalf("start: %v", err)
	}

	if code := post(t, handler, "/actions/check").StatusCode; code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", code)
	}
}

func TestActionConfirmEnablesWriting(t *testing.T) {
	actions := testActions(t)

	if !actions.Runner.DryRun() {
		t.Fatal("до подтверждения сервис не должен писать")
	}
	if _, _, err := actions.Run(context.Background(), ActionConfirm); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if actions.Runner.DryRun() || !actions.Store.Confirmed() {
		t.Fatal("подтверждение должно включить запись и сохраниться в состоянии")
	}
}

func TestActionRetryReturnsFailedPositions(t *testing.T) {
	actions := testActions(t)
	if err := actions.Store.Update(func(st *state.State) {
		st.Items["101"] = &state.Item{ChrtID: 101, Desired: 5, Sent: 0, Terminal: true, LastError: "NotFound"}
		st.Items["102"] = &state.Item{ChrtID: 102, Desired: 5, Sent: 5, SentAt: time.Now()}
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	message, _, err := actions.Run(context.Background(), ActionRetry)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if !strings.Contains(message, "1") {
		t.Fatalf("сообщение не называет количество: %q", message)
	}

	item, _ := actions.Store.Item(101)
	if item.Terminal || item.LastError != "" {
		t.Fatalf("позиция должна вернуться в очередь: %+v", item)
	}
	if stats := actions.Runner.Stats(); stats.QueueDepth != 1 {
		t.Fatalf("очередь = %d, want 1", stats.QueueDepth)
	}
}

func TestActionCheckNeverWrites(t *testing.T) {
	var mu sync.Mutex
	methods := map[string]int{}
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		methods[r.Method+" "+r.URL.Path]++
		mu.Unlock()

		switch r.URL.Path {
		case "/ping":
			w.WriteHeader(http.StatusOK)
		case "/api/v1/seller-info":
			_, _ = w.Write([]byte(`{"name":"ИП Тест","sid":"00000000-0000-0000-0000-000000000000"}`))
		case "/api/v3/warehouses":
			_, _ = w.Write([]byte(`[{"id":918681,"name":"Основной склад"}]`))
		case "/api/v3/stocks/918681":
			_, _ = w.Write([]byte(`{"stocks":[{"chrtId":101,"amount":5}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer fake.Close()

	client := wbapi.New(wbapi.Config{
		Token:          "token",
		CommonURL:      fake.URL,
		MarketplaceURL: fake.URL,
		ContentURL:     fake.URL,
		HTTPTimeout:    5 * time.Second,
		MarketplaceRPS: 100,
		ContentRPS:     100,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	actions := testActions(t)
	actions.Client = client

	message, details, err := actions.Run(context.Background(), ActionCheck)
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if message == "" || len(details) < 4 {
		t.Fatalf("проверка должна вернуть пункты: %q, %+v", message, details)
	}

	mu.Lock()
	defer mu.Unlock()
	for call := range methods {
		if strings.HasPrefix(call, http.MethodPut) {
			t.Fatalf("проверка не должна писать в WB: %s", call)
		}
	}
}

func TestOpsEndpointReturnsJournal(t *testing.T) {
	server, handler := testActionServer(t, testActions(t))
	t.Cleanup(func() { waitIdle(t, server) })

	response := post(t, handler, "/actions/confirm")
	if response.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", response.StatusCode)
	}

	var op Op
	if err := json.NewDecoder(response.Body).Decode(&op); err != nil {
		t.Fatalf("decode: %v", err)
	}
	_ = response.Body.Close()
	if op.ID == "" || op.State != OpRunning {
		t.Fatalf("op = %+v", op)
	}

	time.Sleep(50 * time.Millisecond)
	journal := get(t, handler, "/api/ops")
	var body struct {
		Ops     []Op `json:"ops"`
		Running bool `json:"running"`
	}
	if err := json.NewDecoder(journal.Body).Decode(&body); err != nil {
		t.Fatalf("decode journal: %v", err)
	}
	_ = journal.Body.Close()
	if len(body.Ops) != 1 || body.Ops[0].ID != op.ID {
		t.Fatalf("журнал = %+v", body.Ops)
	}
}

func waitForOp(t *testing.T, ops *Ops, id, want string) Op {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, op := range ops.Snapshot() {
			if op.ID == id && op.State == want {
				return op
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("операция %s не дошла до состояния %s", id, want)
	return Op{}
}

func testActions(t *testing.T) *Actions {
	t.Helper()
	store, err := state.Open(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatalf("open state: %v", err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := store.SetCatalog([]state.CatalogItem{{ChrtID: 101, Barcode: "2000000000001"}}, time.Now()); err != nil {
		t.Fatalf("catalog: %v", err)
	}
	runner := delivery.NewRunner(delivery.Options{DryRun: true, RPS: 1000}, log, store, nil, nil, nil)

	return &Actions{Runner: runner, Store: store, WarehouseID: 918681, Log: log}
}

func testActionServer(t *testing.T, actions *Actions) (*Server, http.Handler) {
	t.Helper()
	store, err := state.Open(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatalf("open state: %v", err)
	}
	server, err := NewServer("127.0.0.1:0", testOptions(t), store, slog.New(slog.NewTextHandler(io.Discard, nil)),
		Deps{Actions: actions})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	return server, server.Handler()
}

// операция пишет в каталог теста: даём ей закончить, иначе t.TempDir не уберётся.
func waitIdle(t *testing.T, server *Server) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for server.ops.Running() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
}

func post(t *testing.T, handler http.Handler, path string) *http.Response {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, path, nil))
	return recorder.Result()
}

func TestOpsSurvivePanic(t *testing.T) {
	ops := NewOps(context.Background(), nil)

	op, err := ops.Start(ActionPass, "проход", func(ctx context.Context) (string, []OpDetail, error) {
		panic("boom")
	})
	if err != nil {
		t.Fatalf("start: %v", err)
	}

	finished := waitForOp(t, ops, op.ID, OpError)
	if finished.Message == "" {
		t.Fatal("паника должна попадать в журнал как ошибка операции")
	}
	if ops.Running() {
		t.Fatal("после паники сервис обязан принимать следующие операции")
	}
}

func TestLongPassIsNotStuck(t *testing.T) {
	opts := testOptions(t)
	opts.StuckAfter = time.Hour
	opts.Runtime.PassStarted = func() time.Time { return time.Now().Add(-10 * time.Minute) }

	status := Build(time.Now(), opts, state.State{})
	if status.Pass.Stuck {
		t.Fatalf("проход на 3000 позиций идёт десятки минут — это не зависание: %+v", status.Pass)
	}
}

func TestOperationStopsWithServer(t *testing.T) {
	base, cancel := context.WithCancel(context.Background())
	ops := NewOps(base, nil)
	stopped := make(chan struct{})

	op, err := ops.Start(ActionPass, "проход", func(ctx context.Context) (string, []OpDetail, error) {
		<-ctx.Done()
		close(stopped)
		return "остановлено", nil, nil
	})
	if err != nil {
		t.Fatalf("start: %v", err)
	}

	cancel()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("остановка сервиса должна отменять ручную операцию")
	}
	waitForOp(t, ops, op.ID, OpOK)
}

func TestConfirmRefusedWhenWritingLocked(t *testing.T) {
	actions := testActions(t)
	actions.Locked = true
	actions.Runner.SetDryRun(true)

	message, _, err := actions.Run(context.Background(), ActionConfirm)
	if err == nil {
		t.Fatal("DRY_RUN=true должен запрещать включение записи из интерфейса")
	}
	if !strings.Contains(message, "DRY_RUN") {
		t.Fatalf("человек должен понять причину: %q", message)
	}
	if !actions.Runner.DryRun() {
		t.Fatal("запись не должна включиться в обход настройки")
	}
}

func TestConfirmWorksWithoutLock(t *testing.T) {
	actions := testActions(t)
	actions.Runner.SetDryRun(true)

	if _, _, err := actions.Run(context.Background(), ActionConfirm); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if actions.Runner.DryRun() {
		t.Fatal("подтверждение должно включать запись")
	}
}
