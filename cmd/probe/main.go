// Временный зонд: смотрит, что стенд отдаёт по заданиям, поставкам и кодам маркировки.
package main

import (
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"stocksync/internal/config"
)

type order struct {
	ID           int64    `json:"id"`
	Article      string   `json:"article"`
	SKUs         []string `json:"skus"`
	ChrtID       int64    `json:"chrtId"`
	NmID         int64    `json:"nmId"`
	WarehouseID  int64    `json:"warehouseId"`
	RequiredMeta []string `json:"requiredMeta"`
	OptionalMeta []string `json:"optionalMeta"`
	CreatedAt    string   `json:"createdAt"`
}

func main() {
	orders := flag.Bool("orders", false, "показать новые задания")
	all := flag.Bool("all", false, "показать все задания")
	statuses := flag.Bool("statuses", false, "статусы всех заданий")
	verify := flag.Bool("verify", false, "сверить остатки стенда с выгрузкой по складам")
	dumpFlag := flag.Bool("dump-stocks", false, "выгрузить все остатки складов в /tmp/stocks.json")
	method := flag.String("method", "GET", "HTTP method")
	body := flag.String("body", "", "request body")
	flag.Parse()

	cfg, err := config.Load("")
	if err != nil {
		fmt.Println("config:", err)
		return
	}

	if *dumpFlag {
		dumpAllStocks(cfg)
		return
	}

	if *verify {
		verifyStocks(cfg)
		return
	}

	if *statuses {
		var all struct {
			Orders []order `json:"orders"`
		}
		do(cfg, http.MethodGet, "/api/v3/orders?limit=1000&next=0", "", &all)
		ids := make([]int64, 0, len(all.Orders))
		for _, o := range all.Orders {
			ids = append(ids, o.ID)
		}
		body, _ := json.Marshal(map[string]any{"orders": ids})
		var st struct {
			Orders []struct {
				ID             int64  `json:"id"`
				SupplierStatus string `json:"supplierStatus"`
				WBStatus       string `json:"wbStatus"`
			} `json:"orders"`
		}
		do(cfg, http.MethodPost, "/api/v3/orders/status", string(body), &st)
		byID := map[int64]string{}
		for _, s := range st.Orders {
			byID[s.ID] = s.SupplierStatus + "/" + s.WBStatus
		}
		for _, o := range all.Orders {
			fmt.Printf("  id=%d article=%s sku=%v status=%s created=%s\n", o.ID, o.Article, o.SKUs, byID[o.ID], o.CreatedAt)
		}
		return
	}

	if *orders || *all {
		path := "/api/v3/orders/new"
		if *all {
			path = "/api/v3/orders?limit=1000&next=0"
		}
		var resp struct {
			Orders []order `json:"orders"`
		}
		do(cfg, http.MethodGet, path, "", &resp)
		fmt.Printf("=== %s: заданий %d\n", path, len(resp.Orders))
		for _, o := range resp.Orders {
			if !*all && len(o.RequiredMeta) == 0 && len(o.OptionalMeta) == 0 &&
				!strings.HasPrefix(o.Article, "TS-0065") && !strings.HasPrefix(o.Article, "TS-0321") {
				continue
			}
			fmt.Printf("  id=%d article=%s sku=%v chrtId=%d wh=%d requiredMeta=%v created=%s\n",
				o.ID, o.Article, o.SKUs, o.ChrtID, o.WarehouseID, o.RequiredMeta, o.CreatedAt)
		}
		return
	}

	for _, path := range flag.Args() {
		do(cfg, *method, path, *body, nil)
	}
}

// выгружает все остатки обоих складов, чтобы разбирать расхождения без спешки.
func dumpAllStocks(cfg *config.Config) {
	catalog := map[string]int64{}
	var st struct {
		Catalog []struct {
			ChrtID  int64  `json:"chrtId"`
			Barcode string `json:"barcode"`
		} `json:"catalog"`
	}
	raw, err := os.ReadFile("data/state.json")
	if err != nil {
		fmt.Println("состояние:", err)
		return
	}
	_ = json.Unmarshal(raw, &st)
	ids := make([]int64, 0, len(st.Catalog))
	for _, c := range st.Catalog {
		catalog[c.Barcode] = c.ChrtID
		if _, seen := map[int64]bool{}[c.ChrtID]; !seen {
			ids = append(ids, c.ChrtID)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	result := map[string]map[int64]int{}
	for alias, wh := range map[string]int64{"Основной": 918681, "Реутов": 888965} {
		result[alias] = map[int64]int{}
		for start := 0; start < len(ids); start += 1000 {
			end := start + 1000
			if end > len(ids) {
				end = len(ids)
			}
			body, _ := json.Marshal(map[string]any{"chrtIds": ids[start:end]})
			var got struct {
				Stocks []struct {
					ChrtID int64 `json:"chrtId"`
					Amount int   `json:"amount"`
				} `json:"stocks"`
			}
			do(cfg, http.MethodPost, fmt.Sprintf("/api/v3/stocks/%d", wh), string(body), &got)
			for _, s := range got.Stocks {
				result[alias][s.ChrtID] = s.Amount
			}
		}
		fmt.Printf("%s: прочитано %d позиций\n", alias, len(result[alias]))
	}
	out, _ := json.MarshalIndent(result, "", " ")
	_ = os.WriteFile("/tmp/stocks.json", out, 0o644)
	fmt.Println("сохранено в /tmp/stocks.json")
}

// сверяет выгрузку со стендом по складам. Остаток свёрнут по размеру так же,
// как в сервисе: несколько баркодов одного размера дают меньший остаток.
func verifyStocks(cfg *config.Config) {
	warehouses := map[string]int64{"Основной": 918681, "Реутов": 888965}

	catalog := map[string]int64{}
	var st struct {
		Catalog []struct {
			ChrtID  int64  `json:"chrtId"`
			Barcode string `json:"barcode"`
		} `json:"catalog"`
	}
	raw, err := os.ReadFile("data/state.json")
	if err != nil {
		fmt.Println("состояние:", err)
		return
	}
	_ = json.Unmarshal(raw, &st)
	for _, c := range st.Catalog {
		if _, seen := catalog[c.Barcode]; !seen {
			catalog[c.Barcode] = c.ChrtID
		}
	}

	file, err := os.Open("stocks-v3.csv")
	if err != nil {
		fmt.Println("файл:", err)
		return
	}
	defer file.Close()
	reader := csv.NewReader(file)
	reader.Comma = ';'
	records, _ := reader.ReadAll()

	expected := map[string]map[int64]int{}
	for i, rec := range records {
		if i == 0 || len(rec) < 3 {
			continue
		}
		amount, err := strconv.Atoi(strings.TrimSpace(rec[2]))
		if err != nil {
			continue
		}
		chrtID, ok := catalog[rec[0]]
		if !ok {
			continue
		}
		if expected[rec[1]] == nil {
			expected[rec[1]] = map[int64]int{}
		}
		if current, seen := expected[rec[1]][chrtID]; !seen || amount < current {
			expected[rec[1]][chrtID] = amount
		}
	}

	for alias, wh := range warehouses {
		want := expected[alias]
		ids := make([]int64, 0, len(want))
		for chrtID := range want {
			ids = append(ids, chrtID)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		step := len(ids)/40 + 1
		sampled := make([]int64, 0, 40)
		for i := 0; i < len(ids) && len(sampled) < 40; i += step {
			sampled = append(sampled, ids[i])
		}

		body, _ := json.Marshal(map[string]any{"chrtIds": sampled})
		var got struct {
			Stocks []struct {
				ChrtID int64 `json:"chrtId"`
				Amount int   `json:"amount"`
			} `json:"stocks"`
		}
		do(cfg, http.MethodPost, fmt.Sprintf("/api/v3/stocks/%d", wh), string(body), &got)
		actual := map[int64]int{}
		for _, s := range got.Stocks {
			actual[s.ChrtID] = s.Amount
		}
		mismatch := 0
		for _, chrtID := range sampled {
			if actual[chrtID] != want[chrtID] {
				mismatch++
				fmt.Printf("  РАСХОЖДЕНИЕ chrtId %d: в файле %d, на стенде %d\n", chrtID, want[chrtID], actual[chrtID])
			}
		}
		fmt.Printf("%s (склад %d): проверено %d из %d размеров, расхождений %d\n",
			alias, wh, len(sampled), len(want), mismatch)
	}
}

func do(cfg *config.Config, method, path, body string, out any) {
	url := path
	if !strings.HasPrefix(url, "http") {
		url = cfg.MarketplaceURL + path
	}
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		fmt.Println(path, "build:", err)
		return
	}
	req.Header.Set("Authorization", cfg.Token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Println(path, "error:", err)
		return
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	fmt.Printf("=== %s %s -> %d\n%s\n", method, path, resp.StatusCode, truncate(string(raw), 700))
	if out != nil && resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(raw, out); err != nil {
			fmt.Println("decode:", err)
		}
	}
	time.Sleep(1300 * time.Millisecond)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "...(обрезано)"
}
