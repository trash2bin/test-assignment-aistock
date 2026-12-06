// Лимитер запросов: равномерные слоты без всплесков, с возможностью поставить паузу по требованию сервера.
package wbapi

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

// выдаёт не больше одного разрешения за интервал 1/rps и не копит разрешения:
// всплеск в два запроса подряд гарантированно даёт 429, а за ним бан на минуту.
type Limiter struct {
	mu       sync.Mutex
	interval time.Duration
	jitter   time.Duration
	next     time.Time
	blocked  time.Time
}

func NewLimiter(rps float64) *Limiter {
	if rps <= 0 {
		rps = 1
	}
	// Запас 10%: окно на стороне WB считается от прихода запроса, и ровно 1 rps
	// упирается в 429 на четвёртом запросе подряд.
	interval := time.Duration(float64(time.Second) / rps * 1.1)
	return &Limiter{interval: interval, jitter: interval / 10}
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
	l.next = slot.Add(l.interval + l.randomJitter())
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

func (l *Limiter) randomJitter() time.Duration {
	if l.jitter <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(l.jitter)))
}

// Observe сдвигает следующий слот от момента ответа: WB считает секунду от завершения
// запроса, и медленный ответ иначе съедает наш запас.
func (l *Limiter) Observe() {
	l.mu.Lock()
	defer l.mu.Unlock()
	next := time.Now().Add(l.interval + l.randomJitter())
	if next.After(l.next) {
		l.next = next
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
