package delivery

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testWatcher(t *testing.T, path string, watch, interval time.Duration) (context.CancelFunc, chan Signal) {
	t.Helper()
	watcher := &Watcher{
		Path:          path,
		WatchInterval: watch,
		Interval:      interval,
		Log:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	ctx, cancel := context.WithCancel(context.Background())
	signals := make(chan Signal, 1)
	go func() { _ = watcher.Run(ctx, signals) }()
	return cancel, signals
}

func TestWatcherDetectsFileChange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stocks.csv")
	if err := os.WriteFile(path, []byte("first"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	cancel, signals := testWatcher(t, path, 5*time.Millisecond, time.Hour)
	defer cancel()

	time.Sleep(20 * time.Millisecond)
	if err := os.WriteFile(path, []byte("second version"), 0o644); err != nil {
		t.Fatalf("rewrite: %v", err)
	}

	select {
	case signal := <-signals:
		if signal != SignalFileChanged {
			t.Fatalf("signal = %s, want %s", signal, SignalFileChanged)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no signal after file change")
	}
}

func TestWatcherTicksWithoutChanges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stocks.csv")
	if err := os.WriteFile(path, []byte("first"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	cancel, signals := testWatcher(t, path, time.Hour, 5*time.Millisecond)
	defer cancel()

	select {
	case signal := <-signals:
		if signal != SignalInterval {
			t.Fatalf("signal = %s, want %s", signal, SignalInterval)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("interval tick did not fire")
	}
}

func TestWatcherDoesNotQueueSignals(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stocks.csv")
	if err := os.WriteFile(path, []byte("first"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	cancel, signals := testWatcher(t, path, 5*time.Millisecond, time.Hour)
	defer cancel()

	for _, body := range []string{"second", "third", "fourth"} {
		time.Sleep(20 * time.Millisecond)
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("rewrite: %v", err)
		}
	}
	time.Sleep(100 * time.Millisecond)

	if got := len(signals); got != 1 {
		t.Fatalf("pending signals = %d, want 1: passes must not stack up", got)
	}
}

func TestWatcherReportsMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stocks.csv")
	if err := os.WriteFile(path, []byte("first"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	cancel, signals := testWatcher(t, path, 5*time.Millisecond, time.Hour)
	defer cancel()

	time.Sleep(20 * time.Millisecond)
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove: %v", err)
	}

	select {
	case signal := <-signals:
		if signal != SignalFileChanged {
			t.Fatalf("signal = %s, want %s", signal, SignalFileChanged)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("disappeared file must produce a signal")
	}
}
