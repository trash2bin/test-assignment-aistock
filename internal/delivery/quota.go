// Квота запросов: один токен на один запрос в WB, часть слотов зарезервирована под изменения,
// чтобы повторы не вытеснили свежие остатки. Квоту трогает только воркер, мьютекса нет.
package delivery

import (
	"context"
	"math"
	"time"
)

type Quota struct {
	interval time.Duration
	period   int64
	next     time.Time
	issued   int64
}

func NewQuota(rps, reserve float64) *Quota {
	if rps <= 0 {
		rps = 1
	}
	quota := &Quota{interval: time.Duration(float64(time.Second) / rps), period: 1}
	if reserve > 0 && reserve < 1 {
		quota.period = int64(math.Round(1 / reserve))
		if quota.period < 2 {
			quota.period = 2
		}
	}
	return quota
}

// Take ждёт свободный слот. Повтор, попавший на зарезервированный слот, ждёт следующий.
func (q *Quota) Take(ctx context.Context, retry bool) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		slot := q.issued
		at := q.next
		if now := time.Now(); at.Before(now) {
			at = now
		}
		q.next = at.Add(q.interval)
		q.issued++

		if err := sleepUntil(ctx, at); err != nil {
			return err
		}
		if q.allowed(retry, slot) {
			return nil
		}
	}
}

func (q *Quota) allowed(retry bool, slot int64) bool {
	if !retry || q.period <= 1 {
		return true
	}
	return slot%q.period != 0
}

func sleepUntil(ctx context.Context, at time.Time) error {
	delay := time.Until(at)
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
