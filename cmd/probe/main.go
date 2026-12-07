// Временный зонд: смотрит, что стенд отдаёт по заданиям, поставкам и кодам маркировки.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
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
	method := flag.String("method", "GET", "HTTP method")
	body := flag.String("body", "", "request body")
	flag.Parse()

	cfg, err := config.Load("")
	if err != nil {
		fmt.Println("config:", err)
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
