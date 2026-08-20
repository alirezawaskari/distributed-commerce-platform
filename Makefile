.PHONY: up down build logs test integration-test load-test chaos fmt vet proto

up:
	docker compose up -d --build

down:
	docker compose down

build:
	go build ./pkg/... ./services/gateway/... ./services/user-service/... \
		./services/order-service/... ./services/payment-service/... \
		./services/notification-service/... ./services/event-processor/...

logs:
	docker compose logs -f

test:
	go test ./pkg/... ./services/gateway/... ./services/user-service/... \
		./services/order-service/... ./services/payment-service/... \
		./services/notification-service/... ./services/event-processor/...

integration-test:
	docker compose up -d
	go test -tags=integration -v ./test/integration/...

load-test:
	k6 run test/load/order_creation.js

chaos:
	@for s in scripts/chaos/0*.sh; do echo "=== $$s ==="; bash $$s; done

fmt:
	gofmt -l .

vet:
	go vet ./pkg/... ./services/gateway/... ./services/user-service/... \
		./services/order-service/... ./services/payment-service/... \
		./services/notification-service/... ./services/event-processor/...

# Regenerates pkg/genproto/userpb from proto/user.proto. Requires protoc,
# protoc-gen-go, and protoc-gen-go-grpc on PATH (`go install
# google.golang.org/protobuf/cmd/protoc-gen-go@latest` and
# `google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest`). Output is
# checked in, so this only needs to run after editing the .proto file.
proto:
	protoc -I proto \
		--go_out=. --go_opt=module=github.com/alirezawaskari/distributed-commerce-platform \
		--go-grpc_out=. --go-grpc_opt=module=github.com/alirezawaskari/distributed-commerce-platform \
		user.proto
