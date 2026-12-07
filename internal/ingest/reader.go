// Чтение файла выгрузки: устойчивое к правкам во время чтения, с автоопределением кодировки и разделителя.
package ingest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/encoding/unicode"
	"golang.org/x/text/transform"
)

var (
	utf8BOM    = []byte{0xEF, 0xBB, 0xBF}
	utf16BOMLE = []byte{0xFF, 0xFE}
	utf16BOMBE = []byte{0xFE, 0xFF}
)

// выгрузку перезаписывали прямо во время чтения: это повод повторить быстро,
// а не считать файл сломанным навсегда.
var ErrFileChanged = errors.New("export file changed while reading")

type rawFile struct {
	data    []byte
	modTime time.Time
	size    int64
	hash    string
}

// читает файл и сверяет размер с mtime до и после чтения.
// Если выгрузка пишется прямо сейчас, делается ещё одна попытка: половина файла хуже, чем ничего.
// Файл больше maxBytes не читается вовсе: гигабайтная выгрузка иначе съест память процесса.
func readStable(path string, attempts, maxBytes int) (*rawFile, error) {
	if attempts < 1 {
		attempts = 1
	}
	var lastErr error
	for i := 0; i < attempts; i++ {
		before, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		if maxBytes > 0 && before.Size() > int64(maxBytes) {
			return nil, fmt.Errorf("%w: %s при пределе %s", ErrTooLarge, humanSize(before.Size()), humanSize(int64(maxBytes)))
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		after, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		// os.SameFile ловит подмену файла тем же размером в ту же секунду
		if stableRead(before, after, len(data)) && os.SameFile(before, after) {
			sum := sha256.Sum256(data)
			return &rawFile{
				data:    data,
				modTime: after.ModTime(),
				size:    after.Size(),
				hash:    hex.EncodeToString(sum[:]),
			}, nil
		}
		lastErr = ErrFileChanged
	}
	return nil, lastErr
}

// считает чтение достоверным, если размер и mtime не изменились, а прочитано ровно столько,
// сколько лежит на диске. Иначе выгрузку писали прямо во время чтения.
func stableRead(before, after os.FileInfo, dataLen int) bool {
	return before.ModTime().Equal(after.ModTime()) &&
		before.Size() == after.Size() &&
		int64(dataLen) == after.Size()
}

// убирает BOM и подбирает кодировку: UTF-8, UTF-16 (1С умеет так выгружать) или Windows-1251.
func decode(data []byte) (string, string) {
	if bytes.HasPrefix(data, utf8BOM) {
		return string(data[len(utf8BOM):]), encodingUTF8
	}
	if bytes.HasPrefix(data, utf16BOMLE) || bytes.HasPrefix(data, utf16BOMBE) {
		decoder := unicode.UTF16(unicode.LittleEndian, unicode.UseBOM).NewDecoder()
		if out, _, err := transform.Bytes(decoder, data); err == nil {
			return string(out), encodingUTF16
		}
	}
	if utf8.Valid(data) {
		return string(data), encodingUTF8
	}
	out, _, err := transform.Bytes(charmap.Windows1251.NewDecoder(), data)
	if err != nil {
		return string(data), encodingUTF8
	}
	return string(out), encodingCP1251
}

// выбирает разделитель по первой строке. При равенстве побеждает `;`:
// это формат выгрузки, а запятая чаще встречается внутри значений.
// разделитель считаем по всему файлу: титульная строка с запятой не должна
// перебивать настоящий разделитель данных.
func detectDelimiter(text string) (rune, string) {
	semi := strings.Count(text, ";")
	comma := strings.Count(text, ",")
	tab := strings.Count(text, "\t")

	best, count := ';', semi
	if comma > count {
		best, count = ',', comma
	}
	if tab > count {
		best = '\t'
	}
	return best, string(best)
}

// переводы строк CR без LF встречаются в выгрузках 1С. Встречаются и смешанные файлы,
// поэтому нормализуем оба варианта: иначе остаток склеивается с баркодом следующей строки.
func normalizeNewlines(text string) string {
	if !strings.Contains(text, "\r") {
		return text
	}
	return strings.ReplaceAll(strings.ReplaceAll(text, "\r\n", "\n"), "\r", "\n")
}

func firstNonEmptyLine(text string) string {
	for _, line := range strings.Split(text, "\n") {
		if line = strings.TrimRight(line, "\r"); strings.TrimSpace(line) != "" {
			return line
		}
	}
	return ""
}

// размер выгрузки человеческими словами: сообщение читает менеджер, а не программист.
func humanSize(bytes int64) string {
	if bytes < 1024 {
		return fmt.Sprintf("%d Б", bytes)
	}
	units := []string{"КБ", "МБ", "ГБ", "ТБ"}
	value := float64(bytes)
	unit := -1
	for value >= 1024 && unit < len(units)-1 {
		value /= 1024
		unit++
	}
	return fmt.Sprintf("%.1f %s", value, units[unit])
}
