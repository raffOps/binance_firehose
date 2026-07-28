FIELDALIGNMENT := go run golang.org/x/tools/go/analysis/passes/fieldalignment/cmd/fieldalignment@latest

KAFKA_CONTAINER := kafka1
KAFKA_BOOTSTRAP := localhost:9092

.PHONY: fieldalignment fieldalignment-fix vet build topics-clean

fieldalignment:
	$(FIELDALIGNMENT) ./...

fieldalignment-fix:
	$(FIELDALIGNMENT) -fix ./...

vet:
	go vet ./...

build:
	go build ./...

topics-clean:
	docker exec $(KAFKA_CONTAINER) kafka-topics --bootstrap-server $(KAFKA_BOOTSTRAP) --list | \
		grep -vE '^(__consumer_offsets|_schemas)$$' | \
		xargs -r -I{} docker exec $(KAFKA_CONTAINER) kafka-topics --bootstrap-server $(KAFKA_BOOTSTRAP) --delete --topic {}
