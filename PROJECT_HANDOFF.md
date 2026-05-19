# Hermes Agent Web UI — Project Handoff Document

> เอกสารนี้สรุปทุกอย่างเกี่ยวกับโปรเจกต์ Hermes Web UI ตั้งแต่สถาปัตยกรรม, การตัดสินใจทางเทคนิค, สถานะปัจจุบัน, ข้อจำกัด และงานที่ต้องทำต่อ เพื่อให้ AI หรือนักพัฒนาคนใหม่สามารถอ่านแล้วทำงานต่อได้ทันทีโดยไม่ต้องถามซ้ำ

---

## 1. ภาพรวมโปรเจกต์ (Project Overview)

**เป้าหมาย:** สร้าง Web UI แบบแชท (คล้าย ChatGPT) เพื่อโต้ตอบกับ **Hermes AI Agent** ผ่าน OpenAI-compatible Responses API (`/v1/responses`) พร้อม SSE Streaming แบบเรียลไทม์

**สถานะปัจจุบัน:** ✅ MVP สมบูรณ์ — แชทได้, Stream ทีละคำ, โชว์กระบวนการคิด (Reasoning), แสดงสถานะ Tool, สถิติ Token, ปุ่ม Copy, ปุ่ม Stop

---

## 2. Tech Stack

| Layer        | Technology                       | Version  |
|-------------|----------------------------------|----------|
| **Backend**  | Go + Fiber                       | Go 1.26, Fiber v2 |
| **Frontend** | Angular + PrimeNG                | Angular 19, PrimeNG (Aura Dark Theme) |
| **Styling**  | SCSS                             | -        |
| **Markdown** | marked + marked-highlight + highlight.js | marked 18, highlight.js 11 |
| **Security** | DOMPurify                        | Latest   |
| **AI API**   | Hermes Agent (OpenAI-compatible) | Responses API v1 |
| **Deploy**   | Docker + Docker Compose + Nginx  | -        |

---

## 3. สถาปัตยกรรม (Architecture)

### 3.1 Communication Flow

```
Angular (4200) → Proxy (proxy.conf.json) → Go Backend (3000) → Hermes Gateway (8642)
```

- **Development:** Angular dev server proxy `/api/*` ไปยัง Go backend ที่ port 3000
- **Production:** Nginx reverse proxy ทำหน้าที่เดียวกัน

### 3.2 Backend — Clean Architecture (Go)

```
backend/
├── cmd/api/main.go              # Entry point — wiring ทุก layer เข้าด้วยกัน
├── internal/
│   ├── domain/                   # Layer 1: Domain (Entity + Interface)
│   │   ├── entity/message.go     # Message, Conversation structs
│   │   ├── errors/errors.go      # Domain-level errors
│   │   └── service/ai_service.go # AIService interface (SendMessage, StreamMessage)
│   ├── usecase/                  # Layer 2: Business Logic
│   │   ├── chat_usecase.go       # Chat use case (ส่งต่อ messages ไป AIService)
│   │   └── health_usecase.go     # Health check use case
│   ├── adapter/                  # Layer 3: Adapters (HTTP handlers + Repositories)
│   │   ├── handler/
│   │   │   ├── chat_handler.go   # HTTP handler: POST /api/chat, POST /api/chat/stream
│   │   │   ├── health_handler.go
│   │   │   └── dto/chat_dto.go   # Request/Response DTOs
│   │   └── repository/
│   │       └── hermes_repository.go  # ⭐ เชื่อมต่อ Hermes API (/v1/responses)
│   ├── middleware/               # CORS, Logger, Recovery, RequestID
│   └── platform/                 # Config, Logger, Server setup
├── pkg/response/                 # Shared response helper
├── .env                          # Environment variables
└── go.mod
```

### 3.3 Frontend — Feature-First DDD (Angular)

```
frontend/src/app/
├── core/                         # App-wide singletons
│   └── constants/api.constants.ts  # API endpoint URLs
├── features/
│   └── chat/                     # ⭐ Chat feature module
│       ├── pages/
│       │   └── chat-page/        # Main chat page component
│       ├── services/
│       │   └── chat.service.ts   # ⭐ SSE streaming + event parsing logic
│       ├── state/
│       │   └── chat.store.ts     # ⭐ Angular Signals state management
│       └── chat.routes.ts        # Lazy-loaded routes
├── shared/
│   ├── components/
│   │   └── message-bubble/       # ⭐ Message rendering (Markdown, Reasoning, Stats)
│   ├── models/
│   │   └── chat-message.model.ts # ⭐ ChatMessage interface
│   ├── pipes/
│   │   └── markdown.pipe.ts      # Markdown → sanitized HTML pipe
│   └── services/
│       └── markdown.service.ts   # marked + highlight.js + DOMPurify
└── app.ts                        # Root component
```

---

## 4. Environment Variables (Backend `.env`)

```env
PORT=3000
HERMES_API_URL=http://127.0.0.1:8642
HERMES_API_KEY=my-secret-hermes-key-12345
HERMES_MODEL=hermes-agent
CORS_ALLOW_ORIGINS=http://localhost:4200
```

- `HERMES_API_KEY` ต้องตรงกับค่าที่ตั้งใน Hermes Gateway (`~/.hermes/.env` → `GATEWAY_API_KEY`)
- `HERMES_MODEL` คือชื่อ model ที่ส่งไปใน request body

---

## 5. API Endpoints

**Swagger UI:** สามารถดูเอกสาร API ทั้งหมดแบบ Interactive ได้โดยการรัน Backend แล้วเปิดเบราว์เซอร์ไปที่ `http://localhost:3000/swagger/`

### 5.1 Backend → Frontend

| Method | Path              | Description                  |
|--------|-------------------|------------------------------|
| POST   | `/api/chat`       | Non-streaming chat (ไม่ค่อยใช้) |
| POST   | `/api/chat/stream` | ⭐ SSE streaming chat         |
| GET    | `/api/health`     | Health check                 |
| GET    | `/api/health/hermes` | Check Hermes connectivity |

### 5.2 Backend → Hermes (Responses API)

**Endpoint:** `POST http://127.0.0.1:8642/v1/responses`

**Request Body:**
```json
{
  "model": "hermes-agent",
  "input": "user: สวัสดี\nassistant: สวัสดีครับ\nuser: เป็นอย่างไร",
  "instructions": "You are a helpful AI assistant.",
  "stream": true
}
```

> ⚠️ **สำคัญ:** ตัว `input` จะถูก format เป็น string เดียว โดยรวม history ทั้งหมดในรูปแบบ `role: content\n` (ดูที่ `hermes_repository.go` บรรทัด 54-57, 105-108)

---

## 6. SSE Event Types ที่ระบบรองรับ

Frontend (`chat.service.ts`) parse event เหล่านี้จาก Hermes:

| Event Type                     | ใช้ทำอะไร                                  | JSON Path ที่ดึง |
|--------------------------------|--------------------------------------------|-------------------|
| `response.output_text.delta`   | ⭐ ข้อความคำตอบหลัก (stream ทีละคำ)        | `parsed.delta`    |
| `response.reasoning.delta`     | กระบวนการคิดวิเคราะห์ก่อนตอบ              | `parsed.delta`    |
| `hermes.tool.progress`         | Badge แสดงสถานะการใช้เครื่องมือ            | `parsed.emoji`, `parsed.label` |
| `response.completed`           | สถิติ Token Usage (input/output/total)     | `parsed.response.usage` |
| `response.created`             | ❌ ไม่ใช้ — สัญญาณเตรียมตัว               | -                 |
| `response.output_item.added`   | ❌ ไม่ใช้ — แจ้งว่าเริ่มสร้าง output item  | -                 |
| `response.output_text.done`    | ❌ ไม่ใช้ — แจ้งว่าข้อความเสร็จ            | -                 |
| `response.output_item.done`    | ❌ ไม่ใช้ — แจ้งว่า output item เสร็จ       | -                 |

---

## 7. ChatMessage Data Model

```typescript
// frontend/src/app/shared/models/chat-message.model.ts
export interface ChatMessage {
  id: string;
  role: 'user' | 'assistant' | 'system';
  content: string;                                            // ข้อความหลัก
  timestamp: Date;
  isStreaming?: boolean;                                      // true = ยังพิมพ์ไม่เสร็จ (โชว์ cursor █)
  reasoning?: string;                                         // กระบวนการคิด (Thinking Process)
  toolProgress?: { emoji: string; label: string }[];          // Badge เครื่องมือ
  latencyMs?: number;                                         // เวลาประมวลผลทั้งหมด (ms)
  tokenUsage?: { input: number; output: number; total: number }; // สถิติ Token
}
```

---

## 8. State Management (Angular Signals)

`ChatStore` (`chat.store.ts`) ใช้ Angular Signals ไม่ใช้ NgRx/Redux:

| Method                          | หน้าที่                                      |
|---------------------------------|----------------------------------------------|
| `addMessage(msg)`               | เพิ่มข้อความใหม่ (user หรือ assistant เปล่า) |
| `updateLastAssistantMessage(content)` | อัปเดตเนื้อหาข้อความ AI (stream สะสม)  |
| `updateLastAssistantReasoning(chunk)`  | ต่อข้อความ reasoning ทีละ chunk         |
| `updateLastAssistantTool(tool)` | เพิ่ม tool badge เข้า array                 |
| `updateLastAssistantStats(latencyMs, tokenUsage)` | ใส่สถิติหลังตอบเสร็จ  |
| `finalizeLastAssistantMessage()`| ปิด `isStreaming = false` (cursor หายไป)     |
| `setLoading(bool)`              | สถานะกำลังรอ AI                              |
| `clearMessages()`               | ล้างข้อความทั้งหมด                          |

---

## 9. Streaming Implementation Details

### 9.1 Backend (`chat_handler.go`)
- ใช้ `fasthttp.StreamWriter` กับ `bufio.Scanner` อ่านจาก Hermes response body แล้ว flush ทุกบรรทัดทันที
- **สำคัญ:** `reader.Close()` ต้องอยู่ใน `defer` ข้างใน callback ของ `SetBodyStreamWriter` ไม่ใช่ข้างนอก (เคยเป็นบั๊กที่ทำให้ stream พัง)

### 9.2 Frontend (`chat.service.ts`)
- ใช้ `fetch` + `ReadableStream` + `TextDecoder` (ไม่ใช้ EventSource เพราะต้อง POST)
- **Buffer Pattern:** สะสม chunks ใน buffer แล้ว split ด้วย `\n\n` เพื่อแยก SSE event ที่สมบูรณ์ออกจาก partial data
- **AbortController:** ใช้สำหรับปุ่ม Stop Generating — เรียก `abort()` แล้วจะเข้า catch block ที่เรียก `finalizeLastAssistantMessage()` เพื่อหยุด cursor

---

## 10. UI Features ที่ทำเสร็จแล้ว

| Feature                    | Component/File ที่เกี่ยวข้อง           |
|----------------------------|---------------------------------------|
| ✅ SSE Streaming (ทีละคำ)  | `chat.service.ts`                     |
| ✅ Blinking Cursor (█)     | `message-bubble.component.scss`       |
| ✅ Thinking Process        | `message-bubble.component.html` (`<details>`) |
| ✅ Tool Progress Badges    | `message-bubble.component.html` (`.tool-badge`) |
| ✅ Markdown Rendering      | `markdown.service.ts` + `markdown.pipe.ts` |
| ✅ Syntax Highlighting     | `highlight.js` (GitHub Dark theme)    |
| ✅ Copy to Clipboard       | `message-bubble.component.ts` (`copyToClipboard()`) |
| ✅ Stop Generating         | `chat-page.component.html` + `cancelStream()` |
| ✅ Token Usage Stats       | `message-bubble.component.html` (`.message-stats`) |
| ✅ Latency Display         | `message-bubble.component.html`       |
| ✅ Suggestion Chips        | `chat-page.component.html`           |
| ✅ Auto-scroll             | `chat-page.component.ts`             |
| ✅ Dark Theme              | PrimeNG Aura Dark + custom SCSS      |
| ✅ Responsive Layout       | CSS max-width: 900px centered        |

---

## 11. Known Issues & Gotchas

1. **`ViewEncapsulation.None`** ถูกใช้ใน `MessageBubbleComponent` เพื่อให้ Markdown styles (เช่น `<pre><code>`) ทำงานได้ ระวังอย่าเพิ่ม styles ที่ชื่อซ้ำกับ global styles
2. **HistoryFormat:** Backend จัดรูปแบบ history เป็น plain text (`"role: content\n"`) ไม่ใช่ JSON array ของ messages — นี่คือรูปแบบที่ Responses API (`/v1/responses`) ต้องการ
3. **Non-streaming response parsing (`SendMessage`)** ยังใช้โครงสร้างเดิม `openAIResponse` (choices array) ซึ่งอาจไม่ตรงกับ Responses API format — ยังไม่ได้แก้เพราะไม่ได้ใช้งาน route นี้จริง (ใช้แค่ stream)
4. **ไม่มี Database** — ข้อความทั้งหมดอยู่ใน memory (Angular Signals) รีเฟรชหน้าเว็บข้อมูลจะหายหมด

---

## 12. งานที่ต้องทำต่อ (TODO / Next Phase)

### 12.1 ระบบฐานข้อมูลประวัติแชท (Chat History)
- **เทคโนโลยีที่แนะนำ:** GORM + SQLite (หรือ PostgreSQL สำหรับ production)
- **Backend:**
  - สร้าง `sqlite_conversation_repository.go` 
  - เพิ่ม endpoints: `GET /api/conversations`, `GET /api/conversations/:id`
  - บันทึกข้อความลง DB ทั้งตอน user ถาม และ AI ตอบเสร็จ
- **Frontend:**
  - สร้าง Sidebar component แสดงรายชื่อแชท
  - เพิ่ม `currentConversationId` ใน Store
  - ปุ่ม "New Chat" สำหรับเริ่มแชทใหม่

### 12.2 ปรับปรุงเพิ่มเติม (Optional)
- ปุ่ม Copy เฉพาะ Code Block (ไอคอนมุมขวาบนของ `<pre>`)
- แก้ `SendMessage` (non-streaming) ให้รองรับ Responses API format แบบสมบูรณ์
- เพิ่ม unit tests ทั้ง Go และ Angular
- เพิ่มระบบ Authentication (ถ้าจะ deploy ให้คนอื่นใช้)

---

## 13. วิธีรันโปรเจกต์

### Prerequisites
- Go 1.26+
- Node.js 20+
- Hermes Gateway running at `http://127.0.0.1:8642`

### Backend
```bash
cd backend
cp .env.example .env   # แก้ค่า HERMES_API_KEY ให้ตรงกับ Hermes Gateway
go run cmd/api/main.go
# → ทำงานที่ port 3000
```

### Frontend
```bash
cd frontend
npm install
npm start
# → ทำงานที่ port 4200 (proxy /api → localhost:3000)
```

### Docker (Production)
```bash
cd deployments
docker-compose up --build
# → Nginx proxy ที่ port 80
```

---

## 14. Hermes Gateway Setup

Hermes Gateway ต้องเปิดให้ทำงานก่อนที่ Backend จะเชื่อมต่อได้:

```bash
# ตั้งค่า API key ใน ~/.hermes/.env
GATEWAY_API_KEY=my-secret-hermes-key-12345
GATEWAY_ALLOW_ALL_USERS=true

# เปิด Gateway
hermes gateway run
# → ทำงานที่ port 8642
```

---

## 15. แหล่งอ้างอิงและการจัดการ API (API Documentation)
- **Swagger:** `swaggo/swag` ถูกติดตั้งและใช้งานใน Backend
- **คำสั่ง Generate Swagger:** `swag init -g cmd/api/main.go --parseDependency --parseInternal` (ต้องรันทุกครั้งที่มีการแก้ Comment ใน `handler`)
- **การเข้าถึง Swagger UI:** `http://localhost:3000/swagger/`

---

*สร้างโดย Antigravity AI — อัปเดตล่าสุด: 7 พฤษภาคม 2026*
