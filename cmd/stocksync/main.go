// Точка входа сервиса: конфиг, логи, состояние, затем конвейер синхронизации и интерфейс.
// Флаги -check, -catalog, -check-wb, -once и -healthcheck дают разовые запуски без постоянной работы.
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
	"stocksync/internal/delivery"
	"stocksync/internal/ingest"
	"stocksync/internal/logging"
	"stocksync/internal/mapping"
	"stocksync/internal/state"
	"stocksync/internal/wbapi"
	"stocksync/internal/web"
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
		checkWB     = flag.Bool("check-wb", false, "проверить доступ к WB без изменения остатков и выйти")
		once        = flag.Bool("once", false, "выполнить один проход и выйти")
		healthz     = flag.Bool("healthcheck", false, "спросить /healthz у работающего сервиса и выйти с кодом 0 или 1")
	)
	flag.Parse()

	// конфиг может быть неполным: healthcheck нужен и тогда, когда сервис не стартовал
	if *healthz {
		return runHealthcheck(*configPath)
	}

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
	if *checkWB {
		return checkWBAPI(ctx, cfg, log, st)
	}
	if *once {
		return runOnce(ctx, cfg, log, st, dryRun)
	}

	runSync(ctx, cfg, log, st, dryRun)

	log.Info("shutdown signal received")
	return nil
}

// отправитель всегда настоящий: режим dry-run выбирается на каждый батч,
// иначе подтверждение записи не включает отправку до перезапуска.
func senderFor(cfg *config.Config, client *wbapi.Client, log *slog.Logger) delivery.Sender {
	return delivery.NewWBSender(client, log, cfg.IsolationBudget)
}

// поднимает наблюдателя за файлом и воркер проходов вместе с интерфейсом.
func runSync(ctx context.Context, cfg *config.Config, log *slog.Logger, st *state.Store, dryRun bool) {
	client := clientFor(cfg, log)
	refresher := refresherFor(cfg, log, st, client)
	runner := buildRunner(cfg, log, st, client, refresher, dryRun)

	actions := &web.Actions{
		Runner:      runner,
		Client:      client,
		Store:       st,
		Refresher:   refresher,
		WarehouseID: cfg.WarehouseID,
		Locked:      cfg.DryRun,
		Log:         log,
	}
	webServer, err := web.NewServer(cfg.WebAddr, webOptions(ctx, cfg, log, st, runner, client, dryRun), st, log, web.Deps{Actions: actions, Base: ctx})
	if err != nil {
		log.Error("web ui is not available", "error", err)
	} else {
		go func() {
			if err := webServer.Run(ctx); err != nil {
				log.Error("web ui stopped", "error", err)
			}
		}()
	}

	watcher := &delivery.Watcher{
		Path:          cfg.StocksPath,
		WatchInterval: cfg.WatchInterval.D(),
		Interval:      cfg.Interval.D(),
		Log:           log,
	}

	signals := make(chan delivery.Signal, 1)
	go func() {
		if err := watcher.Run(ctx, signals); err != nil {
			log.Error("watcher stopped", "error", err)
		}
	}()
	go runner.Run(ctx, signals)

	signals <- delivery.SignalStart
	<-ctx.Done()
}

// один проход и выход: так сервис запускают при сдаче и в разовых проверках.
func runOnce(ctx context.Context, cfg *config.Config, log *slog.Logger, st *state.Store, dryRun bool) error {
	client := clientFor(cfg, log)
	refresher := refresherFor(cfg, log, st, client)
	runner := buildRunner(cfg, log, st, client, refresher, dryRun)

	pass := runner.Pass(ctx, "ручной запуск")
	printPass(pass)
	if pass.Failed > 0 {
		return fmt.Errorf("проход завершён с ошибками: не отправлено позиций %d", pass.Failed)
	}
	return nil
}

func printPass(pass state.Pass) {
	fmt.Printf("проход %s, %.1f с\n", pass.Reason, float64(pass.DurationMS)/1000)
	if pass.DryRun {
		fmt.Println("режим dry-run: остатки в WB не изменялись")
	}
	fmt.Printf("  изменено %d, отправлено %d, ошибок %d, запросов %d\n",
		pass.Changed, pass.Sent, pass.Failed, pass.Requests)
	fmt.Printf("  подтверждено чтением %d, обнулено %d\n", pass.Verified, pass.Zeroed)
	fmt.Printf("  вне каталога %d, конфликтов %d, битых строк %d\n", pass.Unmapped, pass.Conflicts, pass.BadRows)
	for _, warning := range pass.Warnings {
		fmt.Println("  замечание:", warning)
	}
}

func refresherFor(cfg *config.Config, log *slog.Logger, st *state.Store, client *wbapi.Client) *mapping.Refresher {
	cached, cachedAt := st.Catalog()
	return mapping.NewRefresher(mapping.RefresherConfig{
		Source: client,
		TTL:    cfg.CatalogTTL.D(),
		Log:    log,
		Save:   st.SetCatalog,
	}, cached, cachedAt)
}

func buildRunner(cfg *config.Config, log *slog.Logger, st *state.Store,
	client *wbapi.Client, refresher *mapping.Refresher, dryRun bool) *delivery.Runner {
	return delivery.NewRunner(delivery.Options{
		StocksPath:        cfg.StocksPath,
		WarehouseID:       cfg.WarehouseID,
		BatchSize:         cfg.BatchSize,
		SmallDelta:        cfg.SmallDelta,
		SendMode:          cfg.SendMode,
		RetryInterval:     cfg.RetryInterval.D(),
		AuthRetry:         cfg.AuthRetryInterval.D(),
		PriorityAging:     cfg.PriorityAging.D(),
		QuotaReserve:      cfg.QuotaReserve,
		RPS:               cfg.RPS,
		DryRun:            dryRun,
		VerifyAfterSend:   cfg.VerifyAfterSend,
		FullResync:        cfg.FullResyncInterval.D(),
		DuplicatePolicy:   cfg.DuplicatePolicy,
		ZeroScope:         cfg.ZeroScope,
		ZeroConfirmations: cfg.ZeroConfirmations,
		StaleAfter:        cfg.StaleAfter.D(),
		Ingest:            ingestOptions(cfg),
	}, log, st, refresher, senderFor(cfg, client, log), client)
}

func webOptions(ctx context.Context, cfg *config.Config, log *slog.Logger, st *state.Store,
	runner *delivery.Runner, client *wbapi.Client, dryRun bool) web.Options {
	return web.Options{
		WarehouseID:     cfg.WarehouseID,
		WarehouseName:   warehouseName(ctx, client, cfg, log),
		DryRun:          dryRun,
		Confirmed:       cfg.Confirmed || st.Confirmed(),
		StaleAfter:      cfg.StaleAfter.D(),
		ZeroWait:        cfg.ZeroConfirmations,
		ZeroScope:       cfg.ZeroScope,
		StocksPath:      cfg.StocksPath,
		Interval:        cfg.Interval.D(),
		StuckAfter:      stuckAfter(cfg, st),
		Locked:          cfg.DryRun,
		VerifyAfterSend: cfg.VerifyAfterSend,
		TokenWarnDays:   cfg.TokenWarnDays,
		Runtime: web.Runtime{
			QueueDepth:  func() int { return runner.Stats().QueueDepth },
			AuthFailed:  func() bool { return runner.Stats().AuthFailed },
			Limiter:     client.RateState,
			PassStarted: func() time.Time { return runner.Stats().PassStarted },
			DryRun:      runner.DryRun,
		},
	}
}

// имя склада нужно только для страницы: без него интерфейс покажет один номер.
func warehouseName(ctx context.Context, client *wbapi.Client, cfg *config.Config, log *slog.Logger) string {
	warehouses, err := client.Warehouses(ctx)
	if err != nil {
		log.Debug("warehouse name is unavailable", "error", err)
		return ""
	}
	for _, warehouse := range warehouses {
		if warehouse.ID == cfg.WarehouseID {
			return warehouse.Name
		}
	}
	return ""
}

// проход в режиме per_item идёт по секунде на позицию: порог «завис» должен это учитывать,
// иначе нормальный проход на 3000 позиций выглядит как зависший.
func stuckAfter(cfg *config.Config, st *state.Store) time.Duration {
	positions := 0
	if catalog, _ := st.Catalog(); len(catalog) > 0 {
		positions = len(catalog)
	}
	expected := time.Duration(float64(positions)/cfg.RPS*float64(time.Second)) + 2*cfg.Interval.D()
	return max(2*expected, 2*cfg.Interval.D())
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

// диагностика без записи в WB: проверяет доступ к каталогу и показывает,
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

// будущее действие «Проверка» в интерфейсе: только чтение, ни одного PUT.
func checkWBAPI(ctx context.Context, cfg *config.Config, log *slog.Logger, st *state.Store) error {
	client := clientFor(cfg, log)

	sample := make([]int64, 0, 5)
	if catalog, _ := st.Catalog(); len(catalog) > 0 {
		for _, item := range catalog {
			if len(sample) == 5 {
				break
			}
			sample = append(sample, item.ChrtID)
		}
	}

	report := client.Check(ctx, cfg.WarehouseID, sample)

	fmt.Println("Проверка доступа к WB")
	for _, item := range report.Items {
		if item.OK {
			fmt.Printf("  ok   %s: %s\n", item.Title, item.Text)
			continue
		}
		fmt.Printf("  FAIL %s: %s\n", item.Title, item.Text)
	}

	if !report.OK() {
		return fmt.Errorf("проверка не пройдена: провалено пунктов %d", report.Failures())
	}
	fmt.Println("всё в порядке, остатки не изменялись")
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
