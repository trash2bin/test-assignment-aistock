BINARY := stocksync
PKG := ./cmd/stocksync

.PHONY: run build test race vet check clean fresh dist docker-build docker-up docker-down docker-logs

DIST := dist
ZIP := $(DIST)/stocksync.zip
MAX_ZIP_MB := 20

# сессия ИИ не хранится в git (19 МБ и она не код), но в архив сдачи входит
DIST_EXTRA := dialogue-with-agent

run:
	go run $(PKG)

build:
	go build -trimpath -o $(BINARY) $(PKG)

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

check: vet race

clean:
	rm -rf $(BINARY) dist

# чистое состояние перед ответственным прогоном: сбрасывает память об отправках по всем складам
fresh:
	rm -f data/state.json data/state.json.bak data/state-*.json data/state-*.json.bak
	@echo "состояние удалено: следующий проход отправит всё заново"

# Архив для сдачи: только файлы из git плюс .git, без секретов, данных и артефактов сборки.
dist:
	rm -rf $(DIST)
	mkdir -p $(DIST)/stocksync
	git -c core.quotePath=false ls-files > $(DIST)/.files
	git -c core.quotePath=false ls-files --others --exclude-standard >> $(DIST)/.files
	@while IFS= read -r f; do if [ -e "$$f" ]; then printf '%s\n' "$$f"; fi; done < $(DIST)/.files > $(DIST)/.files.tmp
	@mv $(DIST)/.files.tmp $(DIST)/.files
	@if [ -d $(DIST_EXTRA) ]; then find $(DIST_EXTRA) -type f >> $(DIST)/.files; fi
	rsync -a --files-from=$(DIST)/.files . $(DIST)/stocksync/
	rm $(DIST)/.files
	cp -R .git $(DIST)/stocksync/.git
	cd $(DIST) && zip -qry stocksync.zip stocksync
	@mb=$$(du -sm $(ZIP) | cut -f1); \
	 echo "$(ZIP): $${mb} МБ из $(MAX_ZIP_MB) допустимых"; \
	 if [ "$$mb" -gt "$(MAX_ZIP_MB)" ]; then echo "архив больше $(MAX_ZIP_MB) МБ"; exit 1; fi

docker-build:
	docker build -t stocksync:local .

docker-up:
	docker compose up -d --build || docker-compose up -d --build

docker-down:
	docker compose down || docker-compose down

docker-logs:
	docker compose logs -f || docker-compose logs -f
