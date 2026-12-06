# Сборка и запуск сервиса остатков: сборка с полным тулчейном, запуск в образе без shell и пакетов.
FROM golang:1.27-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/stocksync ./cmd/stocksync

# distroless не умеет mkdir: каталоги для томов готовим здесь, чтобы docker создал их
# с владельцем nonroot и сервис мог писать состояние и лог
RUN mkdir -p /out/root/data /out/root/logs /out/root/in

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build --chown=65532:65532 /out/root/data /data
COPY --from=build --chown=65532:65532 /out/root/logs /logs
COPY --from=build --chown=65532:65532 /out/root/in /in
COPY --from=build --chown=65532:65532 /out/stocksync /usr/local/bin/stocksync

WORKDIR /app

VOLUME ["/data", "/logs"]

ENV WEB_ADDR=0.0.0.0:8080 \
    STATE_PATH=/data/state.json \
    STOCKS_PATH=/in/stocks.csv \
    LOG_FILE=/logs/stocksync.log

EXPOSE 8080

# shell и curl в образе нет, поэтому /healthz спрашивает сам бинарник
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["/usr/local/bin/stocksync", "-healthcheck"]

ENTRYPOINT ["/usr/local/bin/stocksync"]
