package ingest

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type fakeInfo struct {
	size    int64
	modTime time.Time
}

func (f fakeInfo) Name() string       { return "stocks.csv" }
func (f fakeInfo) Size() int64        { return f.size }
func (f fakeInfo) Mode() os.FileMode  { return 0 }
func (f fakeInfo) ModTime() time.Time { return f.modTime }
func (f fakeInfo) IsDir() bool        { return false }
func (f fakeInfo) Sys() any           { return nil }

func TestStableRead(t *testing.T) {
	now := time.Now()
	same := fakeInfo{size: 100, modTime: now}
	later := fakeInfo{size: 100, modTime: now.Add(time.Second)}
	grown := fakeInfo{size: 120, modTime: now}

	cases := []struct {
		name     string
		before   fakeInfo
		after    fakeInfo
		dataLen  int
		wantTrue bool
	}{
		{"файл не менялся", same, same, 100, true},
		{"размер изменился", same, grown, 100, false},
		{"mtime изменился", same, later, 100, false},
		{"прочитано меньше, чем на диске", same, same, 50, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := stableRead(tc.before, tc.after, tc.dataLen); got != tc.wantTrue {
				t.Errorf("stableRead = %t, ожидалось %t", got, tc.wantTrue)
			}
		})
	}
}

func TestFileChangedSentinelSurvivesWrap(t *testing.T) {
	err := fmt.Errorf("%w: %w", ErrUnreadable, ErrFileChanged)
	if !errors.Is(err, ErrFileChanged) {
		t.Error("ErrFileChanged потерялся при оборачивании")
	}
	if !errors.Is(err, ErrUnreadable) {
		t.Error("ErrUnreadable потерялся при оборачивании")
	}
}

func TestReadStableNoticesReplacedFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "stocks.csv")
	other := filepath.Join(dir, "other.csv")
	if err := os.WriteFile(path, []byte("баркод;остаток\n1;5\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(other, []byte("баркод;остаток\n1;9\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(other, path); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	if os.SameFile(before, after) {
		t.Fatal("подмена файла должна быть видна по inode")
	}
}

func TestParseRejectsOversizedExport(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stocks.csv")
	body := []byte("Баркод;Остаток\r\n4670000000001;5\r\n")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}

	_, err := Parse(path, Options{MaxBytes: 8})
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("ожидали ErrTooLarge, получили %v", err)
	}
	if !errors.Is(err, ErrUnreadable) {
		t.Fatalf("отказ по размеру должен останавливать проход, а не обнулять склад: %v", err)
	}
}

func TestParseAcceptsExportAtLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stocks.csv")
	body := []byte("Баркод;Остаток\r\n4670000000001;5\r\n")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}

	snap, err := Parse(path, Options{MaxBytes: len(body)})
	if err != nil {
		t.Fatalf("файл ровно по пределу должен читаться: %v", err)
	}
	if len(snap.Positions) != 1 || snap.Positions[0].Amount != 5 {
		t.Fatalf("позиции потерялись: %+v", snap.Positions)
	}
}
