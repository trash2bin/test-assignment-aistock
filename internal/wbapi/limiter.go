// Лимитер запросов: равномерные слоты без всплесков, с возможностью поставить паузу по требованию сервера.
package wbapi

import (
	"context"
	"sync"
	"time"
)

// выдаёт не больше одного разрешения за интервал 1/rps и не копит разрешения:
// всплеск в два запроса подряд гарантированно даёт 429, а за ним бан на минуту.
type Limiter struct {
	mu       sync.Mutex
	interval time.Duration
	next     time.Time
	blocked  time.Time
}

func NewLimiter(rps float64) *Limiter {
	if rps <= 0 {
		rps = 1
	}
	return &Limiter{interval: time.Duration(float64(time.Second) / rps)}
}

// ждёт ближайший свободный слот. Отмена контекста прерывает ожидание.
func (l *Limiter) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	now := time.Now()
	slot := now
	if l.next.After(slot) {
		slot = l.next
	}
	if l.blocked.After(slot) {
		slot = l.blocked
	}
	l.next = slot.Add(l.interval)
	l.mu.Unlock()

	delay := time.Until(slot)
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

// останавливает выдачу разрешений на d: так сервис соблюдает паузу из 429 и бан.
func (l *Limiter) Block(d time.Duration) {
	if d <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	until := time.Now().Add(d)
	if until.After(l.blocked) {
		l.blocked = until
	}
}

// сообщает, сколько ещё ждать: интерфейс показывает это как состояние лимитера.
func (l *Limiter) BlockedFor() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	if d := time.Until(l.blocked); d > 0 {
		return d
	}
	return 0
}
