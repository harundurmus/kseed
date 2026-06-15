BINARY := kseed
PKG    := ./cmd/kseed
ARGS   ?= --help

.PHONY: all build run init validate seed demo test test-integration lint tidy clean help

all: build

## build: derle ve ./kseed binary'sini üret
build:
	go build -o $(BINARY) $(PKG)

## run: CLI'yi çalıştır (örn: make run ARGS="seed seed.yaml")
run: build
	./$(BINARY) $(ARGS)

## init: başlangıç seed.yaml dosyası oluştur
init: build
	./$(BINARY) init

## validate: config + şemaları broker'sız doğrula (örn: make validate FILE=seed.yaml)
validate: build
	./$(BINARY) validate $(FILE)

## seed: veri üret ve broker'a gönder (örn: make seed FILE=seed.yaml)
seed: build
	./$(BINARY) seed $(FILE)

## demo: uçtan uca demo (Docker'da Redpanda ayağa kaldırır, seed eder, okur, temizler)
demo:
	./scripts/local-demo.sh

## test: unit testler
test:
	go test ./...

## test-integration: integration testler (Docker gerekir)
test-integration:
	go test -tags=integration ./internal/runner/...

## lint: golangci-lint çalıştır
lint:
	golangci-lint run

## tidy: go.mod/go.sum düzenle
tidy:
	go mod tidy

## clean: üretilen binary'yi sil
clean:
	rm -f $(BINARY)

## help: hedefleri listele
help:
	@grep -E '^## ' $(MAKEFILE_LIST) | sed 's/## //'
