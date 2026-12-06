// Журнал операций: действие сразу возвращает идентификатор, а результат появляется здесь.
package web

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	OpRunning = "running"
	OpOK      = "ok"
	OpError   = "error"

	maxOps = 50
)

var ErrBusy = errors.New("another operation is already running")

type OpDetail struct {
	Title string `json:"title"`
	OK    bool   `json:"ok"`
	Text  string `json:"text"`
}

type Op struct {
	ID         string     `json:"id"`
	Kind       string     `json:"kind"`
	Title      string     `json:"title"`
	State      string     `json:"state"`
	StartedAt  string     `json:"startedAt"`
	FinishedAt string     `json:"finishedAt,omitempty"`
	DurationMS int64      `json:"durationMs"`
	Message    string     `json:"message"`
	Details    []OpDetail `json:"details,omitempty"`
}

// что должна сделать операция: короткий итог и, если есть, разбивка по пунктам.
type Work func(ctx context.Context) (message string, details []OpDetail, err error)

// одновременно выполняется только одна операция: проход и подтверждение
// не должны спорить за очередь и состояние.
type Ops struct {
	base    context.Context
	log     *slog.Logger
	mu      sync.Mutex
	items   []*Op
	seq     atomic.Int64
	running atomic.Bool
}

func NewOps(base context.Context, log *slog.Logger) *Ops {
	if base == nil {
		base = context.Background()
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Ops{base: base, log: log}
}

func (o *Ops) Start(kind, title string, work Work) (Op, error) {
	if !o.running.CompareAndSwap(false, true) {
		return Op{}, ErrBusy
	}

	started := time.Now()
	op := &Op{
		ID:        "op-" + strconv.FormatInt(o.seq.Add(1), 10),
		Kind:      kind,
		Title:     title,
		State:     OpRunning,
		StartedAt: formatMSK(started),
	}

	o.mu.Lock()
	o.items = append([]*Op{op}, o.items...)
	if len(o.items) > maxOps {
		o.items = o.items[:maxOps]
	}
	snapshot := *op
	o.mu.Unlock()

	go o.run(op, started, work)
	return snapshot, nil
}

func (o *Ops) run(op *Op, started time.Time, work Work) {
	defer o.running.Store(false)
	defer func() {
		if recovered := recover(); recovered != nil {
			o.log.Error("operation panicked", "id", op.ID, "kind", op.Kind, "panic", recovered)
			o.mu.Lock()
			op.State = OpError
			op.Message = "операция прервана из-за внутренней ошибки"
			op.FinishedAt = formatMSK(time.Now())
			o.mu.Unlock()
		}
	}()

	message, details, err := work(o.base)
	finished := time.Now()

	o.mu.Lock()
	defer o.mu.Unlock()
	op.DurationMS = finished.Sub(started).Milliseconds()
	op.FinishedAt = formatMSK(finished)
	op.Details = details
	op.Message = message
	if err != nil {
		op.State = OpError
		o.log.Error("operation failed", "id", op.ID, "kind", op.Kind, "error", err)
		return
	}
	op.State = OpOK
}

func (o *Ops) Running() bool {
	return o.running.Load()
}

func (o *Ops) Snapshot() []Op {
	o.mu.Lock()
	defer o.mu.Unlock()

	ops := make([]Op, 0, len(o.items))
	for _, op := range o.items {
		copied := *op
		copied.Details = append([]OpDetail(nil), op.Details...)
		ops = append(ops, copied)
	}
	return ops
}
