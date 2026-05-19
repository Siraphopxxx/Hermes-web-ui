# Hermes Agent Web UI

A full-stack web application for interacting with the Hermes AI Agent.

## Tech Stack

| Layer | Technology |
|---|---|
| **Frontend** | Angular + PrimeNG + TailwindCSS |
| **Backend** | Go + Fiber |
| **AI Engine** | Hermes Agent (OpenAI-compatible API) |

## Architecture

```
Angular (Port 4200) → Go Fiber (Port 3000) → Hermes Agent (Port 8642)
```

## System Guide

- [SYSTEM_WORKFLOW_TH.md](SYSTEM_WORKFLOW_TH.md) - เอกสารภาษาไทยอธิบาย workflow ทั้งระบบแบบละเอียด ตั้งแต่ frontend, backend, DB, Hermes, Direct mode, Team mode, jobs, timeline, chart และ shared workspace

## Quick Start

### Prerequisites
- Go 1.22+
- Node.js 20+
- Hermes Agent running (`hermes gateway`)

### Development

```bash
# Start everything
make dev

# Or start individually
make -C backend run    # Go backend on :3000
make -C frontend serve # Angular on :4200
```

### Production (Docker)

```bash
docker compose -f deployments/docker-compose.yml up -d
```

## Project Structure

- `backend/` — Go + Fiber API Gateway (Clean Architecture)
- `frontend/` — Angular SPA (Feature-First DDD)
- `deployments/` — Docker Compose configurations
- `docs/` — Architecture documentation
