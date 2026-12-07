// Политики отказов: недостоверная выгрузка, подтверждения обнуления, устаревший файл.
package delivery

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"stocksync/internal/config"
	"stocksync/internal/ingest"
	"stocksync/internal/mapping"
	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

// обнуление по каталогу трогает все размеры, включая те, которых нет в выгрузке.
func TestZeroCatalogCoversEverySize(t *testing.T) {
	runner, sender, store, _ := testRunner(t, "", Options{
		ZeroScope:         config.ZeroCatalog,
		ZeroConfirmations: 0,
	})

	pass := runner.Pass(context.Background(), "test")

	if pass.Zeroed != 40 || len(sentAmounts(sender)) != 40 {
		t.Fatalf("pass = %+v, отправлено %d позиций", pass, len(sentAmounts(sender)))
	}
	for chrtID, amount := range sentAmounts(sender) {
		if amount != 0 {
			t.Fatalf("chrtId %d отправлен с остатком %d, ожидали 0", chrtID, amount)
		}
	}
	if store.Streak() != 1 {
		t.Fatalf("streak = %d, want 1", store.Streak())
	}
}

// повторное обнуление уже нулевого склада не тратит запросы.
func TestZeroSkipsAlreadyZeroedPositions(t *testing.T) {
	runner, sender, _, _ := testRunner(t, "", Options{
		ZeroScope:         config.ZeroCatalog,
		ZeroConfirmations: 0,
	})

	runner.Pass(context.Background(), "test")
	if len(sender.batches) != 1 {
		t.Fatalf("первый проход обнуляет всё: %d батчей", len(sender.batches))
	}

	pass := runner.Pass(context.Background(), "test")
	if len(sender.batches) != 1 || pass.Zeroed != 0 {
		t.Fatalf("второй проход не должен слать нули повторно: %+v, батчей %d", pass, len(sender.batches))
	}
}

func TestZeroLastKnownTouchesOnlySentPositions(t *testing.T) {
	runner, sender, store, _ := testRunner(t, "", Options{
		ZeroScope:         config.ZeroLastKnown,
		ZeroConfirmations: 0,
	})
	store.PutItem(state.Item{ChrtID: 101, Sent: 5, SentAt: time.Now()})
	store.PutItem(state.Item{ChrtID: 102, Sent: 0, SentAt: time.Now()})

	pass := runner.Pass(context.Background(), "test")

	if pass.Zeroed != 1 {
		t.Fatalf("zeroed = %d, want 1", pass.Zeroed)
	}
	if got := sentAmounts(sender); len(got) != 1 || got[101] != 0 {
		t.Fatalf("отправлено %v", got)
	}
}

// обнуляем только то, что реально стоит на складе: нулевые позиции в запросе — лишний трафик.
func TestZeroWarehouseReadsStockFirst(t *testing.T) {
	runner, sender, _, _ := testRunner(t, "", Options{
		ZeroScope:         config.ZeroWarehouse,
		ZeroConfirmations: 0,
	})
	verifier := &fakeVerifier{stocks: map[int64]int{101: 7, 102: 0, 103: 4}}
	runner.verifier = verifier

	pass := runner.Pass(context.Background(), "test")

	if verifier.calls != 1 {
		t.Fatalf("чтений склада = %d, want 1", verifier.calls)
	}
	got := sentAmounts(sender)
	if pass.Zeroed != 2 || len(got) != 2 || got[101] != 0 || got[103] != 0 {
		t.Fatalf("pass = %+v, отправлено %v", pass, got)
	}
}

// первый недостоверный проход только предупреждает: обнуление ждёт подтверждения.
func TestZeroWaitsForConfirmations(t *testing.T) {
	runner, sender, store, _ := testRunner(t, "", Options{
		ZeroScope:         config.ZeroCatalog,
		ZeroConfirmations: 2,
	})

	first := runner.Pass(context.Background(), "test")
	if first.Zeroed != 0 || len(sender.batches) != 0 {
		t.Fatalf("первый проход не должен обнулять: %+v", first)
	}
	if store.Streak() != 1 {
		t.Fatalf("streak = %d, want 1", store.Streak())
	}

	second := runner.Pass(context.Background(), "test")
	if second.Zeroed != 40 || len(sender.batches) != 1 {
		t.Fatalf("второй проход должен обнулить: %+v", second)
	}
}

func TestZeroDisabledByMinusOne(t *testing.T) {
	runner, sender, _, _ := testRunner(t, "", Options{
		ZeroScope:         config.ZeroCatalog,
		ZeroConfirmations: -1,
	})

	for i := 0; i < 3; i++ {
		pass := runner.Pass(context.Background(), "test")
		if pass.Zeroed != 0 {
			t.Fatalf("проход %d обнулил при ZERO_CONFIRMATIONS=-1", i+1)
		}
		if len(pass.Warnings) == 0 {
			t.Fatal("отключённое обнуление должно быть видно в предупреждениях")
		}
	}
	if len(sender.batches) != 0 {
		t.Fatalf("запросов в WB быть не должно, было %d", len(sender.batches))
	}
}

// годная выгрузка сбрасывает счётчик: подтверждения считаются подряд.
func TestGoodPassResetsStreak(t *testing.T) {
	runner, _, store, _ := testRunner(t, csvOf(barcodeOf(1)+";5"), Options{
		ZeroScope:         config.ZeroCatalog,
		ZeroConfirmations: 2,
	})
	if err := store.SetStreak(1); err != nil {
		t.Fatalf("streak: %v", err)
	}

	runner.Pass(context.Background(), "test")

	if store.Streak() != 0 {
		t.Fatalf("streak = %d, want 0", store.Streak())
	}
}

func TestZeroAbortsWithoutCatalog(t *testing.T) {
	runner, sender, _, _ := testRunner(t, "", Options{
		ZeroScope:         config.ZeroCatalog,
		ZeroConfirmations: 0,
	})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	runner.refresher = mapping.NewRefresher(mapping.RefresherConfig{
		Source: &fakeCards{err: errors.New("нет доступа к каталогу")},
		TTL:    time.Hour,
		Log:    log,
	}, nil, time.Time{})

	pass := runner.Pass(context.Background(), "test")

	if pass.Zeroed != 0 || len(sender.batches) != 0 {
		t.Fatalf("без каталога обнулять нечем: %+v", pass)
	}
	if len(pass.Warnings) == 0 {
		t.Fatal("отказ должен быть виден в предупреждениях")
	}
}

func TestStaleFileWarnsButKeepsStock(t *testing.T) {
	runner, sender, _, _ := testRunner(t, csvOf(barcodeOf(1)+";5"), Options{
		ZeroScope:         config.ZeroCatalog,
		ZeroConfirmations: 0,
		StaleAfter:        time.Minute,
	})
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(runner.opts.StocksPath, old, old); err != nil {
		t.Fatalf("chtimes: %v", err)
	}

	pass := runner.Pass(context.Background(), "test")

	if pass.Zeroed != 0 || pass.Sent != 1 || sentAmounts(sender)[101] != 5 {
		t.Fatalf("устаревший файл не обнуляет: %+v, отправлено %v", pass, sentAmounts(sender))
	}
	if len(pass.Warnings) != 1 {
		t.Fatalf("ожидали предупреждение об устаревании, получили %v", pass.Warnings)
	}
}

func TestParseErrorsSplitIntoDeferredAndUnreliable(t *testing.T) {
	runner, sender, store, _ := testRunner(t, "", Options{ZeroConfirmations: 0})

	var pass state.Pass
	if !runner.handleParseError(context.Background(), &pass, ingest.ErrFileChanged) {
		t.Fatal("гонку чтения проход должен заканчивать")
	}
	if store.Streak() != 0 || len(sender.batches) != 0 {
		t.Fatal("гонка чтения не повод обнулять склад")
	}
	if len(pass.Warnings) == 0 {
		t.Fatal("отложенный проход должен быть виден в предупреждениях")
	}

	pass = state.Pass{}
	if !runner.handleParseError(context.Background(), &pass, ingest.ErrUnreadable) {
		t.Fatal("нечитаемый файл проход должен заканчивать")
	}
	if store.Streak() != 0 {
		t.Fatalf("ошибка доступа к файлу не делает выгрузку недостоверной: streak = %d", store.Streak())
	}
	if len(pass.Warnings) == 0 {
		t.Fatal("пропущенный проход должен быть виден в предупреждениях")
	}
}

func TestZeroWarningsExplainWhatHappened(t *testing.T) {
	runner, _, _, _ := testRunner(t, "", Options{
		ZeroScope:         config.ZeroCatalog,
		ZeroConfirmations: 0,
	})

	pass := runner.Pass(context.Background(), "test")

	if len(pass.Warnings) < 2 {
		t.Fatalf("ожидали причину и итог обнуления, получили %v", pass.Warnings)
	}
	if pass.Reason != "test" {
		t.Fatalf("причина прохода потерялась: %q", pass.Reason)
	}
}

func TestChunksCoverWarehouseReads(t *testing.T) {
	ids := make([]int64, 2500)
	for i := range ids {
		ids[i] = int64(i)
	}
	if got := len(wbapi.Chunks(ids, wbapi.MaxBatchSize)); got != 3 {
		t.Fatalf("склад читается порциями по %d, получили %d запросов", wbapi.MaxBatchSize, got)
	}
}

func sentAmounts(f *fakeSender) map[int64]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	amounts := make(map[int64]int)
	for _, batch := range f.batches {
		for _, item := range batch {
			amounts[item.ChrtID] = item.Amount
		}
	}
	return amounts
}

// часы уехали назад: файл выглядит «из будущего», и защита от устаревшей выгрузки
// выключается — обнулять по такому файлу нельзя.
func TestFutureModTimeDoesNotLookFresh(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stocks.csv")
	if err := os.WriteFile(path, []byte("баркод;остаток\n"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	future := time.Now().Add(2 * time.Hour)
	if err := os.Chtimes(path, future, future); err != nil {
		t.Fatalf("chtimes: %v", err)
	}

	if got := staleWarning(path, time.Minute); got == "" {
		t.Fatal("файл с временем из будущего признан свежим: обнуление сработает раньше срока")
	}
}

func TestOversizedExportSkipsPassWithoutZeroing(t *testing.T) {
	runner, sender, store, _ := testRunner(t, csvOf(barcodeOf(1)+";5"), Options{
		ZeroConfirmations: 0,
		// MaxAmount задан, иначе помощник подменит весь Ingest своими умолчаниями
		Ingest: ingest.Options{MaxAmount: 100000, MaxBytes: 4},
	})

	pass := runner.Pass(context.Background(), "test")

	if len(sender.batches) != 0 || pass.Sent != 0 || pass.Zeroed != 0 {
		t.Fatalf("слишком большой файл не должен ничего отправлять: %+v", pass)
	}
	if store.Streak() != 0 {
		t.Fatalf("размер файла не делает выгрузку недостоверной: streak = %d", store.Streak())
	}
	if len(pass.Warnings) == 0 {
		t.Fatal("отказ должен быть виден в предупреждениях")
	}
}
