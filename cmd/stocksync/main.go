// Точка входа сервиса: загрузка конфига, логов и состояния, затем ожидание сигнала остановки.
// Сам конвейер синхронизации подключается в следующих группах задач.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"stocksync/internal/config"
	"stocksync/internal/logging"
	"stocksync/internal/state"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ошибка:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		configPath = flag.String("config", "", "путь к config.json (по умолчанию CONFIG_PATH или ./config.json)")
		check      = flag.Bool("check", false, "проверить конфигурацию и состояние, затем выйти")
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
			log.Error("не удалось создать файл состояния", "path", cfg.StatePath, "error", err)
		} else {
			log.Info("создан файл состояния", "path", cfg.StatePath)
		}
	}

	dryRun := cfg.EffectiveDryRun(st.Confirmed())
	log.Info("сервис запущен",
		"warehouse_id", cfg.WarehouseID,
		"dry_run", dryRun,
		"write_mode", writeMode(dryRun),
		"stocks_path", cfg.StocksPath,
		"state_path", cfg.StatePath,
		"web_addr", cfg.WebAddr,
		"send_mode", cfg.SendMode,
	)
	if dryRun {
		log.Warn("запись остатков отключена: первый запуск не подтверждён или включён DRY_RUN")
	}
	log.Debug("действующая конфигурация", "config", cfg.Redacted())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	<-ctx.Done()
	log.Info("получен сигнал остановки, завершаемся")
	return nil
}

func writeMode(dryRun bool) string {
	if dryRun {
		return "dry-run"
	}
	return "запись в WB включена"
}

// printCheck печатает действующие настройки без секрета: это первый шаг диагностики перед запуском.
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
