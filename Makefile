# ── Prerequisites (Windows with Git Bash) ─────────────────────────────────────
# 1. Docker Desktop   https://www.docker.com/products/docker-desktop/
# 2. make             choco install make        (run PowerShell as Admin)
# 3. Git Bash         bundled with Git for Windows — used as SHELL below
# ─────────────────────────────────────────────────────────────────────────────

SHELL := C:/Program Files/Git/bin/bash.exe

.PHONY: help up down build logs demo status lock-status get-request

## Show this help
help:
	@echo ""
	@echo "  make up            Build images and start all containers (3 server replicas + nginx + mongo + redis)"
	@echo "  make down          Stop and remove all containers + volumes"
	@echo "  make build         Rebuild images without starting"
	@echo "  make logs          Tail logs from server replicas and nginx"
	@echo "  make status        Show running container status"
	@echo "  make demo          Fire 6 requests through the load balancer"
	@echo "  make lock-status   Show which flow currently holds the distributed lock"
	@echo "  make get-request id=<request_id>   Poll a specific request's state"
	@echo ""

## Build images and start everything detached
up:
	docker compose up --build -d

## Stop everything and remove the mongo volume
down:
	docker compose down -v

## Rebuild images only
build:
	docker compose build

## Tail logs from all server replicas and nginx
logs:
	docker compose logs -f server nginx

## Show container status
status:
	docker compose ps

## Send 6 requests through nginx — hits all 3 replicas via round-robin
demo:
	@echo ""
	@echo "==> Sending 6 requests via http://localhost:8080 (nginx -> 3 replicas)"
	@echo ""
	@echo "[1] flow1 alpha-001"; \
	curl -s -X POST http://localhost:8080/trigger \
	  -H "Content-Type: application/json" \
	  -d '{"flow_type":"flow1","input":"alpha-001"}'
	@echo ""
	@echo "[2] flow2 beta-002"; \
	curl -s -X POST http://localhost:8080/trigger \
	  -H "Content-Type: application/json" \
	  -d '{"flow_type":"flow2","input":"beta-002"}'
	@echo ""
	@echo "[3] flow3 gamma-003"; \
	curl -s -X POST http://localhost:8080/trigger \
	  -H "Content-Type: application/json" \
	  -d '{"flow_type":"flow3","input":"gamma-003"}'
	@echo ""
	@echo "[4] flow1 delta-004"; \
	curl -s -X POST http://localhost:8080/trigger \
	  -H "Content-Type: application/json" \
	  -d '{"flow_type":"flow1","input":"delta-004"}'
	@echo ""
	@echo "[5] flow2 epsilon-005"; \
	curl -s -X POST http://localhost:8080/trigger \
	  -H "Content-Type: application/json" \
	  -d '{"flow_type":"flow2","input":"epsilon-005"}'
	@echo ""
	@echo "[6] flow3 zeta-006"; \
	curl -s -X POST http://localhost:8080/trigger \
	  -H "Content-Type: application/json" \
	  -d '{"flow_type":"flow3","input":"zeta-006"}'
	@echo ""

## Show which request currently holds the global distributed lock
lock-status:
	@curl -s http://localhost:8080/lock

## Poll a specific request: make get-request id=<request_id>
get-request:
	@curl -s http://localhost:8080/requests/$(id)
