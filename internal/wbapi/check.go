// Проверка доступа к WB: токен, продавец, склады и чтение остатков. Ничего не меняет.
package wbapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

type CheckItem struct {
	Title string `json:"title"`
	OK    bool   `json:"ok"`
	Text  string `json:"text"`
}

type CheckReport struct {
	Items []CheckItem `json:"items"`
}

func (r CheckReport) OK() bool {
	return r.Failures() == 0
}

func (r CheckReport) Failures() int {
	failures := 0
	for _, item := range r.Items {
		if !item.OK {
			failures++
		}
	}
	return failures
}

// проверяет то, без чего сервис не сможет работать; чтение остатков идёт по выборке,
// потому что цель — доступ, а не инвентаризация.
func (c *Client) Check(ctx context.Context, warehouseID int64, sample []int64) CheckReport {
	var report CheckReport

	if expiry, ok := TokenExpiry(c.cfg.Token); ok {
		if expiry.Before(time.Now()) {
			report.Items = append(report.Items, CheckItem{"токен", false, "истёк " + mskTime(expiry)})
		} else {
			report.Items = append(report.Items, CheckItem{"токен", true, "действует до " + mskTime(expiry)})
		}
	} else {
		report.Items = append(report.Items, CheckItem{"токен", true, "срок не указан в токене"})
	}

	if err := c.Ping(ctx); err != nil {
		report.Items = append(report.Items, CheckItem{"ping", false, err.Error()})
	} else {
		report.Items = append(report.Items, CheckItem{"ping", true, "отвечает"})
	}

	info, err := c.SellerInfo(ctx)
	if err != nil {
		report.Items = append(report.Items, CheckItem{"продавец", false, err.Error()})
	} else {
		report.Items = append(report.Items, CheckItem{"продавец", true, info.SupplierName + " (id " + info.SupplierID + ")"})
	}

	warehouses, err := c.Warehouses(ctx)
	if err != nil {
		report.Items = append(report.Items, CheckItem{"склады", false, err.Error()})
	} else {
		report.Items = append(report.Items, CheckItem{"склады", true, fmt.Sprintf("доступно %d", len(warehouses))})
		found := false
		for _, warehouse := range warehouses {
			if warehouse.ID == warehouseID {
				found = true
				report.Items = append(report.Items, CheckItem{"настроенный склад", true,
					fmt.Sprintf("%d «%s»", warehouse.ID, warehouse.Name)})
			}
		}
		if !found {
			report.Items = append(report.Items, CheckItem{"настроенный склад", false,
				fmt.Sprintf("склад %d не найден", warehouseID)})
		}
	}

	switch {
	case len(sample) == 0:
		report.Items = append(report.Items, CheckItem{"остатки", false, "каталог не загружен, читать нечего"})
	default:
		stocks, err := c.Stocks(ctx, warehouseID, sample)
		if err != nil {
			report.Items = append(report.Items, CheckItem{"остатки", false, err.Error()})
		} else {
			report.Items = append(report.Items, CheckItem{"остатки", true,
				fmt.Sprintf("прочитано %d из %d размеров", len(stocks), len(sample))})
		}
	}

	return report
}

// время в отчёте показываем по Москве: отчёт читает человек, а склад живёт по MSK.
func mskTime(t time.Time) string {
	return t.In(time.FixedZone("MSK", 3*60*60)).Format("02.01.2006 15:04") + " МСК"
}

// срок действия берём из полезной нагрузки JWT: подпись не проверяется,
// это подсказка для человека, а не проверка подлинности токена.
func TokenExpiry(token string) (time.Time, bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return time.Time{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, false
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Exp == 0 {
		return time.Time{}, false
	}
	return time.Unix(claims.Exp, 0), true
}
