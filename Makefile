.PHONY: build pack
build:
	mkdir -p bin
	go build -trimpath -o bin/postaddcheck-worker ./cmd/postaddcheck-worker

pack:
	bash scripts/pack.sh dist
