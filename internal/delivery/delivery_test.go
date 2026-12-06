package delivery

import (
	"context"
	"testing"
	"time"
)

func TestDiffSkipsConfirmedAmounts(t *testing.T) {
	desired := map[int64]int{1: 5, 2: 0, 3: 7}
	sent := map[int64]int{1: 5, 2: 3, 3: 7}
	barcodes := map[int64]string{1: "111", 2: "222"}

	changes := Diff(desired, sent, barcodes)
	if len(changes) != 1 || changes[0].ChrtID != 2 || changes[0].Amount != 0 || changes[0].Barcode != "222" {
		t.Fatalf("unexpected changes: %+v", changes)
	}
}

func TestDiffSendsNewItems(t *testing.T) {
	changes := Diff(map[int64]int{1: 4, 2: 9}, map[int64]int{1: 4}, nil)
	if len(changes) != 1 || changes[0].ChrtID != 2 {
		t.Fatalf("unexpected changes: %+v", changes)
	}
}

func TestDiffIsSorted(t *testing.T) {
	changes := Diff(map[int64]int{30: 1, 10: 1, 20: 1}, nil, nil)
	for i := 1; i < len(changes); i++ {
		if changes[i-1].ChrtID > changes[i].ChrtID {
			t.Fatalf("changes are not sorted: %+v", changes)
		}
	}
}

func TestQueueOrdersByClass(t *testing.T) {
	q := NewQueue(0)
	now := time.Now()
	q.Push(Item{ChrtID: 1, Class: ClassRetry})
	q.Push(Item{ChrtID: 2, Class: ClassChange})
	q.Push(Item{ChrtID: 3, Class: ClassVerify})

	// батч не смешивает приоритеты: каждая выборка — один класс
	for i, want := range []int64{2, 3, 1} {
		items := q.Pop(now, 10)
		if len(items) != 1 || items[0].ChrtID != want {
			t.Fatalf("выборка %d = %+v, ожидалась позиция %d", i, items, want)
		}
	}
	if q.Len() != 0 {
		t.Fatalf("queue must be empty, got %d", q.Len())
	}
}

func TestQueueSkipsPausedItems(t *testing.T) {
	q := NewQueue(0)
	now := time.Now()
	q.Push(Item{ChrtID: 1, Class: ClassChange, NotBefore: now.Add(time.Minute)})
	q.Push(Item{ChrtID: 2, Class: ClassRetry})

	items := q.Pop(now, 10)
	if len(items) != 1 || items[0].ChrtID != 2 {
		t.Fatalf("paused item must not block others: %+v", items)
	}
	if q.Len() != 1 {
		t.Fatalf("paused item must stay in queue, got %d", q.Len())
	}

	wait, ok := q.NextWait(now)
	if !ok || wait < 50*time.Second {
		t.Fatalf("next wait = %s, ok = %v", wait, ok)
	}
}

func TestQueueRespectsBatchLimit(t *testing.T) {
	q := NewQueue(0)
	for i := 0; i < 10; i++ {
		q.Push(Item{ChrtID: int64(i)})
	}
	if got := len(q.Pop(time.Now(), 4)); got != 4 {
		t.Fatalf("popped %d, want 4", got)
	}
	if got := len(q.Pop(time.Now(), 100)); got != 6 {
		t.Fatalf("popped %d, want 6", got)
	}
}

func TestQueueAgingPromotesStaleRetry(t *testing.T) {
	q := NewQueue(10 * time.Minute)
	now := time.Now()
	q.Push(Item{ChrtID: 1, Class: ClassVerify, Enqueued: now})
	q.Push(Item{ChrtID: 2, Class: ClassRetry, Enqueued: now.Add(-25 * time.Minute)})

	items := q.Pop(now, 1)
	if len(items) != 1 || items[0].ChrtID != 2 {
		t.Fatalf("aged retry must outrank fresh verification: %+v", items)
	}
}

func TestQueueChangeOutranksAgedRetry(t *testing.T) {
	q := NewQueue(10 * time.Minute)
	now := time.Now()
	q.Push(Item{ChrtID: 1, Class: ClassChange, Enqueued: now})
	q.Push(Item{ChrtID: 2, Class: ClassRetry, Enqueued: now.Add(-2 * time.Hour)})

	items := q.Pop(now, 1)
	if len(items) != 1 || items[0].ChrtID != 1 {
		t.Fatalf("fresh change must stay ahead of any retry: %+v", items)
	}
}

func TestQueueFreshRetryWaits(t *testing.T) {
	q := NewQueue(10 * time.Minute)
	now := time.Now()
	q.Push(Item{ChrtID: 1, Class: ClassChange, Enqueued: now})
	q.Push(Item{ChrtID: 2, Class: ClassRetry, Enqueued: now})

	items := q.Pop(now, 1)
	if len(items) != 1 || items[0].ChrtID != 1 {
		t.Fatalf("fresh change must go first: %+v", items)
	}
}

func TestQuotaReservesSlotsForChanges(t *testing.T) {
	quota := NewQuota(1, 0.25)
	if quota.period != 4 {
		t.Fatalf("period = %d, want 4", quota.period)
	}

	for slot := int64(0); slot < 12; slot++ {
		reserved := slot%4 == 0
		if got := quota.allowed(true, slot); got == reserved {
			t.Fatalf("slot %d: retry allowed = %v, reserved = %v", slot, got, reserved)
		}
		if !quota.allowed(false, slot) {
			t.Fatalf("slot %d: changes must use every slot", slot)
		}
	}
}

func TestQuotaWithoutReserve(t *testing.T) {
	quota := NewQuota(1, 0)
	for slot := int64(0); slot < 10; slot++ {
		if !quota.allowed(true, slot) {
			t.Fatalf("slot %d: retry must be allowed without reserve", slot)
		}
	}
}

func TestQuotaSpacesRequests(t *testing.T) {
	quota := NewQuota(1000, 0)
	start := time.Now()
	for i := 0; i < 10; i++ {
		if err := quota.Take(context.Background(), false); err != nil {
			t.Fatalf("take: %v", err)
		}
	}
	if elapsed := time.Since(start); elapsed < 5*time.Millisecond {
		t.Fatalf("10 takes took %s, expected pacing", elapsed)
	}
}

func TestQuotaRespectsContext(t *testing.T) {
	quota := NewQuota(1, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := quota.Take(ctx, false); err == nil {
		t.Fatal("cancelled context must stop the wait")
	}
}
