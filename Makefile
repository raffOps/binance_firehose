FIELDALIGNMENT := go run golang.org/x/tools/go/analysis/passes/fieldalignment/cmd/fieldalignment@latest

.PHONY: fieldalignment fieldalignment-fix vet build

fieldalignment:
	$(FIELDALIGNMENT) ./...

fieldalignment-fix:
	$(FIELDALIGNMENT) -fix ./...

vet:
	go vet ./...

build:
	go build ./...
