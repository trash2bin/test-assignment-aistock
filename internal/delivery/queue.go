// Очередь задач на отправку: приоритет по классу, пауза на отдельную позицию и старение,
// чтобы отложенные повторы не застревали под потоком изменений.
package delivery

import (
	"sort"
	"sync"
	"time"
)

type Class int

const (
	ClassChange Class = iota
	ClassVerify
	ClassRetry
	ClassResync
)

// одна задача на отправку остатка.
type Item struct {
	ChrtID    int64
	Barcode   string
	Amount    int
	Class     Class
	Attempts  int
	NotBefore time.Time
	Enqueued  time.Time
	seq       int64
}

// очередь трогает воркер прохода, но длину читает веб-горутина для статуса:
// поэтому методы под мьютексом, а Pop отдаёт позиции уже без блокировки.
type Queue struct {
	mu    sync.Mutex
	items []*Item
	index map[int64]*Item
	seq   int64
	aging time.Duration
}

func NewQueue(aging time.Duration) *Queue {
	return &Queue{index: make(map[int64]*Item), aging: aging}
}

// обновляет существующую задачу вместо второй копии: один chrtId — одна отправка.
// Новый остаток сбрасывает историю повторов, тот же остаток её сохраняет.
func (q *Queue) Push(item Item) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if item.Enqueued.IsZero() {
		item.Enqueued = time.Now()
	}
	if existing, ok := q.index[item.ChrtID]; ok {
		if existing.Amount != item.Amount {
			existing.Amount = item.Amount
			existing.Class = item.Class
			existing.Attempts = 0
		}
		if !existing.NotBefore.After(time.Now()) {
			existing.NotBefore = item.NotBefore
		}
		return
	}
	q.seq++
	stored := item
	stored.seq = q.seq
	q.items = append(q.items, &stored)
	q.index[item.ChrtID] = &stored
}

// оставляет только то, что совпадает с текущим планом: пока позиция ждала повтора,
// остаток в выгрузке мог измениться, и отправлять старое число нельзя.
func (q *Queue) Retain(want map[int64]int) {
	q.mu.Lock()
	defer q.mu.Unlock()

	kept := q.items[:0]
	for _, item := range q.items {
		if amount, ok := want[item.ChrtID]; !ok || amount != item.Amount {
			delete(q.index, item.ChrtID)
			continue
		}
		kept = append(kept, item)
	}
	q.items = kept
}

func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// забирает не больше limit готовых задач в порядке приоритета.
// Задачи в паузе остаются в очереди и не задерживают остальные.
func (q *Queue) Pop(now time.Time, limit int) []*Item {
	q.mu.Lock()
	defer q.mu.Unlock()

	if limit <= 0 || len(q.items) == 0 {
		return nil
	}

	type candidate struct {
		index     int
		class     Class
		notBefore time.Time
		seq       int64
	}
	ready := make([]candidate, 0, len(q.items))
	for i, item := range q.items {
		if item.NotBefore.After(now) {
			continue
		}
		ready = append(ready, candidate{i, q.effective(item, now), item.NotBefore, item.seq})
	}
	if len(ready) == 0 {
		return nil
	}

	sort.Slice(ready, func(i, j int) bool {
		if ready[i].class != ready[j].class {
			return ready[i].class < ready[j].class
		}
		if !ready[i].notBefore.Equal(ready[j].notBefore) {
			return ready[i].notBefore.Before(ready[j].notBefore)
		}
		return ready[i].seq < ready[j].seq
	})
	if len(ready) > limit {
		ready = ready[:limit]
	}
	// батч не смешивает приоритеты: отчёт и повторы считаются по классу, а не по первой позиции
	first := ready[0].class
	for i, cand := range ready {
		if cand.class != first {
			ready = ready[:i]
			break
		}
	}

	taken := make(map[int]struct{}, len(ready))
	out := make([]*Item, 0, len(ready))
	for _, cand := range ready {
		taken[cand.index] = struct{}{}
		item := q.items[cand.index]
		delete(q.index, item.ChrtID)
		out = append(out, item)
	}

	kept := q.items[:0]
	for i, item := range q.items {
		if _, ok := taken[i]; !ok {
			kept = append(kept, item)
		}
	}
	q.items = kept
	return out
}

// сообщает, сколько ждать до ближайшей задачи в паузе.
func (q *Queue) NextWait(now time.Time) (time.Duration, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	var wait time.Duration
	found := false
	for _, item := range q.items {
		if !item.NotBefore.After(now) {
			continue
		}
		d := item.NotBefore.Sub(now)
		if !found || d < wait {
			wait, found = d, true
		}
	}
	return wait, found
}

// старение поднимает задачу на класс выше за каждый период ожидания: повтор,
// застрявший под потоком изменений, всё равно получает свой запрос.
func (q *Queue) effective(item *Item, now time.Time) Class {
	if q.aging <= 0 || item.Enqueued.IsZero() || item.Class == ClassChange {
		return item.Class
	}
	steps := int(now.Sub(item.Enqueued) / q.aging)
	class := int(item.Class) - steps
	if class < int(ClassChange) {
		class = int(ClassChange)
	}
	return Class(class)
}
