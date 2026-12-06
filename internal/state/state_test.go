package state

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data", "state.json")
	st, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if len(st.Warnings()) == 0 {
		t.Error("для отсутствующего файла ожидалось предупреждение")
	}

	err = st.Update(func(s *State) {
		s.Items["123"] = &Item{ChrtID: 123, Barcode: "2000000000001", Desired: 5, Sent: 4}
		s.LastPass = &Pass{Reason: "test", Sent: 1}
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}

	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("повторный Open: %v", err)
	}
	item, ok := reopened.Item(123)
	if !ok {
		t.Fatal("позиция не восстановилась")
	}
	if item.Desired != 5 || item.Sent != 4 || item.Barcode != "2000000000001" {
		t.Errorf("позиция восстановилась неверно: %+v", item)
	}
	if reopened.Snapshot().LastPass == nil {
		t.Error("проход не восстановился")
	}
}

func TestRecoversFromBackup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Update(func(s *State) { s.Items["1"] = &Item{ChrtID: 1, Desired: 10} }); err != nil {
		t.Fatal(err)
	}
	if err := st.Update(func(s *State) { s.Items["2"] = &Item{ChrtID: 2, Desired: 20} }); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(path, []byte("{это не json"), 0o600); err != nil {
		t.Fatal(err)
	}

	recovered, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !hasWarning(recovered, "резервную копию") {
		t.Errorf("ожидалось предупреждение о восстановлении, получено: %v", recovered.Warnings())
	}
	if _, ok := recovered.Item(1); !ok {
		t.Error("состояние из .bak не поднялось")
	}
}

func TestFreshStateWhenEverythingBroken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(path, []byte("мусор"), 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if len(st.Items()) != 0 {
		t.Error("ожидалось пустое состояние")
	}
	if !hasWarning(st, "начинаем с пустого") {
		t.Errorf("ожидалось предупреждение, получено: %v", st.Warnings())
	}
}

func TestNoTempFilesLeft(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Update(func(s *State) { s.Items["1"] = &Item{ChrtID: 1} }); err != nil {
		t.Fatal(err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".state-") {
			t.Errorf("остался временный файл %s", e.Name())
		}
	}
}

func TestSnapshotIsIndependent(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Update(func(s *State) { s.Items["7"] = &Item{ChrtID: 7, Desired: 3} }); err != nil {
		t.Fatal(err)
	}

	snap := st.Snapshot()
	snap.Items["7"].Desired = 999
	delete(snap.Items, "7")

	item, ok := st.Item(7)
	if !ok || item.Desired != 3 {
		t.Errorf("изменение снапшота затронуло состояние: %+v", item)
	}
}

func TestConcurrentUpdates(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			_ = st.Update(func(s *State) { s.Items[chrtIDKey(int64(n))] = &Item{ChrtID: int64(n), Desired: n} })
			_ = st.Snapshot()
			_, _ = st.Item(int64(n))
		}(i)
	}
	wg.Wait()

	if got := len(st.Items()); got != 20 {
		t.Errorf("ожидалось 20 позиций, получено %d", got)
	}
}

func TestConfirmPersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Confirmed() {
		t.Error("новое состояние не должно быть подтверждённым")
	}
	if err := st.Confirm(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reopened.Confirmed() {
		t.Error("подтверждение не сохранилось")
	}
}

func hasWarning(st *Store, substr string) bool {
	for _, w := range st.Warnings() {
		if strings.Contains(w, substr) {
			return true
		}
	}
	return false
}
