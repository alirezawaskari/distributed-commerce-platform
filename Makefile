.PHONY: up down build logs test integration-test load-test chaos fmt vet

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
	go test ./pkg/... ./services/...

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
