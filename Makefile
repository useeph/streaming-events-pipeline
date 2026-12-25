# Requires GNU make + docker compose. On Windows without make, use scripts/pipeline.sh.
EVENTS ?= 5000
RATE ?= 100
BAD ?= 0.05
LATE ?= 0.05

.PHONY: up build job logs produce query psql down clean

up:            ## start Kafka (KRaft) + Postgres and create topics
	docker compose up -d kafka postgres kafka-init

build:         ## build spark + producer images
	docker compose --profile job --profile produce build

job:           ## start the Spark Structured Streaming job (detached)
	docker compose --profile job up -d --build spark

logs:          ## follow Spark job logs
	docker compose --profile job logs -f spark

produce:       ## send EVENTS fake clickstream events at RATE/s
	docker compose --profile produce run --rm --build producer \
		--events $(EVENTS) --rate $(RATE) --bad-fraction $(BAD) --late-fraction $(LATE)

query:         ## print result tables
	docker compose exec -T postgres psql -U pipeline -d events -f - < sql/queries.sql

psql:          ## interactive psql
	docker compose exec postgres psql -U pipeline -d events

down:          ## stop everything and remove volumes
	docker compose --profile job --profile produce down -v
