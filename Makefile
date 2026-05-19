.PHONY: dev test lint build up down

dev:
	cd backend && go run cmd/api/main.go & cd frontend && npm start

test:
	cd backend && go test ./... && cd ../frontend && npm test

lint:
	cd backend && golangci-lint run && cd ../frontend && npx eslint .

build:
	docker compose -f deployments/docker-compose.yml build

up:
	docker compose -f deployments/docker-compose.yml up -d

down:
	docker compose -f deployments/docker-compose.yml down
