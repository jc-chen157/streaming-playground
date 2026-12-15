SHELL := /bin/sh
BAZEL ?= $(or $(shell command -v bazel || command -v bazelisk),./bin/bazel)
COMPOSE := docker compose -p streaming-playground-dev -f compose.yaml --profile local --profile flink --profile tools
DEV := $(BAZEL) run //infra/dev:dev --

.PHONY: config build up down down-all clear clear-check reset demo smoke test test-java test-python logs ps sql urls

config:
	$(COMPOSE) config --quiet

build: config
	$(BAZEL) build //producers/usage-generator-java:server_libs //jobs/flink/usage-aggregation-java:job_deploy.jar
	$(DEV) stage "$$($(BAZEL) info bazel-bin)"

up: build
	$(DEV) up

down:
	$(DEV) down

down-all:
	$(DEV) down-all

clear:
	$(DEV) clear

clear-check:
	$(DEV) clear --dry-run

reset:
	@printf 'Removing only the shared development stack and its data volumes.\n'
	$(COMPOSE) down --volumes --remove-orphans

demo: up

sql:
	$(COMPOSE) exec starrocks mysql -h127.0.0.1 -P9030 -uroot usage_direct

smoke:
	$(DEV) status

urls:
	@$(DEV) urls

test: test-java test-python

test-java:
	$(BAZEL) test //schemas/usage/... //producers/usage-generator-java/... //jobs/flink/usage-aggregation-java/...

test-python:
	$(BAZEL) test //:python_deps_test //benchmarks/starrocks/... //infra/dev:dev_test

logs:
	$(COMPOSE) logs --tail=100 -f

ps:
	$(COMPOSE) ps
