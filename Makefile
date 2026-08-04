SHELL := /bin/sh

.PHONY: config build up down reset demo smoke test test-go test-java logs ps

config:
	docker compose config --quiet

build: config
	docker compose build

up: config
	docker compose --profile tools up -d --build --wait

down:
	docker compose --profile tools down

reset:
	@printf 'This removes all playground Kafka, Flink, registry, and telemetry volumes.\n'
	docker compose --profile tools down --volumes --remove-orphans

demo:
	curl --fail-with-body -X POST 'http://localhost:$${ORDER_GENERATOR_PORT:-8088}/demo?count=10'

smoke:
	./scripts/smoke.sh

test: test-go test-java

test-go:
	cd producers/order-generator-go && go test -race ./...

test-java:
	mvn -f jobs/flink/order-analytics-java/pom.xml verify

logs:
	docker compose logs --tail=200 -f kafka schema-registry jobmanager taskmanager job-submitter order-generator otel-collector

ps:
	docker compose --profile tools ps

