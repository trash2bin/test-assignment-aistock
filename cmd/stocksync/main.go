// Точка входа сервиса: загрузка конфига, логов и состояния, затем ожидание сигнала остановки.
// Сам конвейер синхронизации подключается в следующих группах задач.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"stocksync/internal/config"
	"stocksync/internal/ingest"
	"stocksync/internal/logging"
	"stocksync/internal/mapping"
	"stocksync/internal/state"
	"stocksync/internal/wbapi"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ошибка:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		configPath  = flag.String("config", "", "путь к config.json (по умолчанию CONFIG_PATH или ./config.json)")
		check       = flag.Bool("check", false, "проверить конфигурацию и состояние, затем выйти")
		catalogDump = flag.Bool("catalog", false, "прочитать каталог WB, сверить с выгрузкой и выйти")
	)
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}

	_, statErr := os.Stat(cfg.StatePath)
	freshState := os.IsNotExist(statErr)

	st, err := state.Open(cfg.StatePath)
	if err != nil {
		return err
	}

	if *check {
		return printCheck(cfg, st.Confirmed())
	}

	log, closeLog, err := logging.New(logging.Options{
		File:       cfg.LogFile,
		Level:      cfg.LogLevel,
		MaxSizeMB:  cfg.LogMaxSizeMB,
		MaxBackups: cfg.LogMaxBackups,
		MaxAgeDays: cfg.LogMaxAgeDays,
		Secrets:    []string{cfg.Token},
	})
	if err != nil {
		return err
	}
	defer func() { _ = closeLog() }()

	for _, w := range st.Warnings() {
		log.Warn(w)
	}

	if freshState {
		if err := st.Save(); err != nil {
			log.Error("failed to create state file", "path", cfg.StatePath, "error", err)
		} else {
			log.Info("state file created", "path", cfg.StatePath)
		}
	}

	dryRun := cfg.EffectiveDryRun(st.Confirmed())
	log.Info("service started",
		"warehouse_id", cfg.WarehouseID,
		"dry_run", dryRun,
		"write_mode", writeMode(dryRun),
		"stocks_path", cfg.StocksPath,
		"state_path", cfg.StatePath,
		"web_addr", cfg.WebAddr,
		"send_mode", cfg.SendMode,
	)
	if dryRun {
		log.Warn("stock writes disabled: first run is not confirmed or DRY_RUN is on")
	}
	log.Debug("effective config", "config", cfg.Redacted())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *catalogDump {
		return dumpCatalog(ctx, cfg, log, st)
	}

	<-ctx.Done()
	log.Info("shutdown signal received")
	return nil
}

func clientFor(cfg *config.Config, log *slog.Logger) *wbapi.Client {
	return wbapi.New(wbapi.Config{
		Token:          cfg.Token,
		ContentURL:     cfg.ContentURL,
		MarketplaceURL: cfg.MarketplaceURL,
		CommonURL:      cfg.CommonURL,
		HTTPTimeout:    cfg.HTTPTimeout.D(),
		ConnectTimeout: cfg.ConnectTimeout.D(),
		MarketplaceRPS: cfg.RPS,
		ContentRPS:     cfg.ContentRPS,
	}, log)
}

func ingestOptions(cfg *config.Config) ingest.Options {
	return ingest.Options{
		DuplicatePolicy:      cfg.DuplicatePolicy,
		InvalidAmountPolicy:  cfg.InvalidAmountPolicy,
		InvalidBarcodePolicy: cfg.InvalidBarcodePolicy,
		MaxAmount:            cfg.MaxAmount,
		MaxBadRatio:          cfg.MaxBadRatio,
		ReadAttempts:         2,
	}
}

// dumpCatalog — диагностика без записи в WB: проверяет доступ к каталогу и показывает,
// сколько баркодов выгрузки вообще может быть отправлено.
func dumpCatalog(ctx context.Context, cfg *config.Config, log *slog.Logger, st *state.Store) error {
	client := clientFor(cfg, log)
	catalog := mapping.NewCatalog()

	started := time.Now()
	if err := client.Cards(ctx, func(cards []wbapi.Card) error {
		catalog.Add(cards)
		return nil
	}); err != nil {
		return err
	}
	catalog.FetchedAt = time.Now().UTC()
	if err := st.SetCatalog(catalog.Items(), catalog.FetchedAt); err != nil {
		log.Warn("catalog cache not saved", "error", err)
	}

	fmt.Printf("каталог: карточек %d, размеров %d, баркодов %d, конфликтов %d, за %s\n",
		catalog.Cards, len(catalog.ByChrtID), catalog.Skus, len(catalog.Conflicts),
		time.Since(started).Round(time.Millisecond))

	snapshot, err := ingest.Parse(cfg.StocksPath, ingestOptions(cfg))
	if err != nil {
		return err
	}
	result := mapping.Map(snapshot.Positions, catalog, cfg.DuplicatePolicy)

	fmt.Printf("выгрузка: строк %d, позиций %d, битых %d\n", snapshot.Rows, len(snapshot.Positions), snapshot.BadRows)
	fmt.Printf("сопоставлено размеров %d, не сопоставлено баркодов %d, конфликтов остатков %d\n",
		len(result.Desired), len(result.Unmapped), len(result.Conflicts))
	for i, barcode := range result.Unmapped {
		if i == 10 {
			fmt.Printf("  ... и ещё %d\n", len(result.Unmapped)-10)
			break
		}
		fmt.Println("  нет в каталоге:", barcode)
	}
	return nil
}

func writeMode(dryRun bool) string {
	if dryRun {
		return "dry-run"
	}
	return "запись в WB включена"
}

// печатает действующие настройки без секрета: это первый шаг диагностики перед запуском.
func printCheck(cfg *config.Config, confirmed bool) error {
	redacted, err := json.MarshalIndent(cfg.Redacted(), "", "  ")
	if err != nil {
		return err
	}
	dryRun := cfg.EffectiveDryRun(confirmed)

	fmt.Println(string(redacted))
	fmt.Printf("первый запуск подтверждён: %t\n", confirmed)
	fmt.Printf("режим записи: %s\n", writeMode(dryRun))
	if !dryRun {
		fmt.Println("внимание: сервис будет писать остатки в WB")
	}
	return nil
}
