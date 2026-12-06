// Наблюдение за выгрузкой: изменение файла запускает проход сразу, тик страхует от
// пропущенного события. Ожидающий сигнал только один, поэтому проходы не накладываются.
package delivery

import (
	"context"
	"log/slog"
	"os"
	"time"
)

type Signal string

const (
	SignalStart       Signal = "start"
	SignalFileChanged Signal = "file_changed"
	SignalInterval    Signal = "interval"
)

type Watcher struct {
	Path          string
	WatchInterval time.Duration
	Interval      time.Duration
	Log           *slog.Logger
}

type fileState struct {
	size    int64
	modTime time.Time
	exists  bool
}

// пишет сигналы в out и завершается по отмене контекста.
func (w *Watcher) Run(ctx context.Context, out chan Signal) error {
	previous := statFile(w.Path)
	watch := time.NewTicker(w.WatchInterval)
	defer watch.Stop()
	tick := time.NewTicker(w.Interval)
	defer tick.Stop()

	missing := !previous.exists
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-watch.C:
			current := statFile(w.Path)
			if current == previous {
				continue
			}
			previous = current
			if current.exists {
				w.Log.Info("export file changed", "size", current.size, "mtime", current.modTime)
			} else if !missing {
				w.Log.Warn("export file is gone", "path", w.Path)
			}
			missing = !current.exists
			send(out, SignalFileChanged)
		case <-tick.C:
			send(out, SignalInterval)
		}
	}
}

func statFile(path string) fileState {
	info, err := os.Stat(path)
	if err != nil {
		return fileState{}
	}
	return fileState{size: info.Size(), modTime: info.ModTime(), exists: true}
}

func send(out chan Signal, signal Signal) {
	select {
	case out <- signal:
		return
	default:
	}
	select {
	case <-out:
	default:
	}
	select {
	case out <- signal:
	default:
	}
}
