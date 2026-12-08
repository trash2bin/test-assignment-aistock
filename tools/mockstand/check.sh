#!/bin/sh
# Проверка всех ручек мок-стенда через curl: короткие факты вместо простыней.
# При инстансе с --rps 1 между запросами выдерживается интервал; FAST=1 — для --rps 1000.
set -e
B=${B:-http://127.0.0.1:18099}
T="Authorization: Bearer mock-token-abcdefghijklmnop"
J="Content-Type: application/json"
OUT=/tmp/mockcheck.out

code() { curl -s -o $OUT -w "%{http_code}" "$@"; }
s() { [ "${FAST:-0}" = 1 ] || sleep 1.1; }
say() { printf '%-30s -> %s\n' "$1" "$2"; }

echo "--- common"
s; say "GET /ping" "$(code -H "$T" $B/ping) $(cat $OUT)"
s; say "GET /api/v1/seller-info" "$(code -H "$T" $B/api/v1/seller-info) $(cat $OUT)"
s; say "GET /api/v3/warehouses" "$(code -H "$T" $B/api/v3/warehouses) $(cat $OUT)"

echo "--- остатки"
s; say "POST stocks/918681 (3 ids)" "$(code -H "$T" -H "$J" -d '{"chrtIds":[100696672,101604190,999999]}' $B/api/v3/stocks/918681) $(cat $OUT)"
s; say "POST stocks/888965 (1 id)" "$(code -H "$T" -H "$J" -d '{"chrtIds":[104060103]}' $B/api/v3/stocks/888965) $(cat $OUT)"
s; say "POST stocks по skus" "$(code -H "$T" -H "$J" -d '{"skus":["2022725294708"]}' $B/api/v3/stocks/918681) $(cat $OUT)"
s; say "PUT stocks 2 валидных + чужой" "$(code -X PUT -H "$T" -H "$J" -d '{"stocks":[{"chrtId":100696672,"amount":7},{"chrtId":101604190,"amount":8},{"chrtId":999999,"amount":1}]}' $B/api/v3/stocks/918681) $(cat $OUT)"
s; say "PUT stocks всё валидно" "$(code -X PUT -H "$T" -H "$J" -d '{"stocks":[{"chrtId":100696672,"amount":95}]}' $B/api/v3/stocks/918681)"

echo "--- задания и поставки"
s; st=$(code -H "$T" $B/api/v3/orders/new); say "GET /api/v3/orders/new" "$st заказов $(python3 -c 'import json;print(len(json.load(open("/tmp/mockcheck.out"))["orders"]))')"
s; say "GET /api/v3/orders?limit=3" "$(code -H "$T" "$B/api/v3/orders?limit=3") $(head -c 100 $OUT)"
s; say "POST /api/v3/orders/status" "$(code -H "$T" -H "$J" -d '{"orders":[5000003301,5000003385]}' $B/api/v3/orders/status) $(cat $OUT)"
s; say "PUT meta/sgtin валидный код" "$(code -X PUT -H "$T" -H "$J" -d '{"sgtins":["010203001155821221F3xlNu9H98C8Y938BJ9"]}' $B/api/v3/orders/5000003302/meta/sgtin) $(cat $OUT)"
s; say "PUT meta/sgtin \"123\"" "$(code -X PUT -H "$T" -H "$J" -d '{"sgtins":["123"]}' $B/api/v3/orders/5000003302/meta/sgtin) $(cat $OUT)"
s; say "PUT meta/sgtin заказ 42" "$(code -X PUT -H "$T" -H "$J" -d '{"sgtins":["010203001155821221F3xlNu9H98C8Y938BJ9"]}' $B/api/v3/orders/42/meta/sgtin) $(cat $OUT)"
s; say "POST /api/v3/supplies (мусор)" "$(code -X POST -H "$T" -H "$J" -d 'not json {{{' $B/api/v3/supplies) $(cat $OUT)"
s; say "GET /api/v3/supplies" "$(code -H "$T" $B/api/v3/supplies) $(head -c 100 $OUT)"
s; say "PATCH supply/orders" "$(code -X PATCH -H "$T" $B/api/v3/supplies/WB-GI-1234567/orders/5000003302) $(cat $OUT)"

echo "--- каталог"
s; st=$(code -H "$T" -H "$J" -d '{"settings":{"cursor":{"limit":100}}}' "$B/content/v2/get/cards/list?locale=ru")
say "POST cards/list limit=100" "$st $(python3 -c 'import json;d=json.load(open("/tmp/mockcheck.out"));print("карточек",len(d["cards"]),"cursor.nmID",d["cursor"]["nmID"])')"

echo "--- защита"
s; say "без токена" "$(code $B/api/v3/warehouses) $(cat $OUT)"
s; say "неизвестный маршрут" "$(code -H "$T" $B/api/v3/nothing) $(cat $OUT)"
st=$(code $B/__mock/state)
say "служебный снимок стенда" "$st $(python3 -c 'import json;d=json.load(open("/tmp/mockcheck.out"));print("склады",{k:v["positions"] for k,v in d["warehouses"].items()},"заказов",d["orders"]["total"],"put",d["puts_applied"])')"
