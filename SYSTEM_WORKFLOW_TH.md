# Hermes Web UI System Workflow

เอกสารนี้เขียนเพื่ออธิบายระบบ Hermes Web UI แบบภาษาคนอ่าน ไม่ใช่ภาษาโค้ดล้วน ๆ เป้าหมายคือให้เข้าใจว่าโปรแกรมนี้ทำงานอย่างไร ตั้งแต่ผู้ใช้กดส่งข้อความ ไปจนถึง frontend, backend, database, Hermes agent, ระบบกระจายงาน, timeline, chart, workspace และ jobs

> หมายเหตุสำคัญ: ในโปรเจกต์มีไฟล์สำรองหลายไฟล์ เช่น `orchestration.go.458334351864468722` หรือไฟล์ที่ลงท้ายด้วยเลขยาว ๆ ไฟล์พวกนั้นไม่ใช่ไฟล์หลักที่ระบบรันจริง ไฟล์หลักคือไฟล์ชื่อปกติ เช่น `backend/internal/usecase/orchestration.go`

## 1. ระบบนี้คืออะไร

ระบบนี้คือหน้าเว็บสำหรับคุยกับ Hermes agent หลายตัว และสามารถให้ agent ตัวหนึ่งเป็นตัวแม่คอยแจกงานให้ agent ตัวอื่นได้

พูดแบบง่าย:

ผู้ใช้พิมพ์คำสั่งในหน้าเว็บ  
Frontend ส่งคำสั่งไป Backend  
Backend คุยกับ Hermes agent  
ถ้าเป็น Direct mode ก็คุยกับ agent ตัวเดียว  
ถ้าเป็น Team mode ระบบจะให้ agent ตัวที่เลือกเป็นตัวแม่ แล้วแตกงานไปหา agent ตัวอื่น  
ผลลัพธ์ทุกอย่างถูกเก็บลง SQLite database  
หน้าเว็บเอาข้อมูลนั้นมาแสดงเป็นแชท, timeline, chart, workspace และ jobs

## 2. ส่วนประกอบใหญ่ของระบบ

```mermaid
flowchart LR
  User[User] --> FE[Frontend Angular]
  FE --> BE[Backend Go Fiber API]
  BE --> DB[(SQLite DB)]
  BE --> Hermes[Hermes Agent /v1/responses]
  BE --> AgentA[Registered Agent A]
  BE --> AgentB[Registered Agent B]
  BE --> AgentC[Registered Agent C]
```

ระบบมี 4 ส่วนหลัก:

1. Frontend
   - อยู่ใน `frontend/src/app`
   - ทำหน้าเว็บ chat, agent list, monitor panel
   - ใช้ Angular, PrimeNG, Signals store

2. Backend
   - อยู่ใน `backend`
   - เขียนด้วย Go Fiber
   - รับ API จาก frontend
   - คุยกับ Hermes agent
   - จัดการ orchestration, jobs, DB

3. Database
   - SQLite
   - default file คือ `backend/hermes.db`
   - เก็บ agent, conversation, message, task, job, usage

4. Hermes Agent
   - เป็น service ภายนอกที่ backend ยิงไปหา
   - ใช้ endpoint แบบ OpenAI-compatible:
     - `POST {agent_url}/v1/responses`
   - รองรับทั้ง normal response และ streaming response

## 3. คำศัพท์สำคัญ

### Agent

Agent คือ Hermes server หนึ่งตัวที่เราลงทะเบียนไว้ในระบบ เช่น Coder, Researcher, Reviewer

ข้อมูล agent เก็บที่ `backend/internal/domain/entity/agent.go`

agent มีข้อมูลหลัก ๆ:

- `name`: ชื่อ agent
- `url`: URL ของ Hermes agent เช่น `http://127.0.0.1:8642`
- `model`: model ที่จะส่งไป Hermes
- `role`: หน้าที่ เช่น coder, researcher, reviewer หรือชื่อ custom
- `capabilities`: ความถนัด เช่น code, research, review
- `allowed_agent_ids`: agent ตัวนี้เรียกใครต่อได้บ้าง
- `delegation_policy`: ให้เรียกต่อได้ไหม
- `max_depth`: เรียกต่อกันได้ลึกแค่ไหน
- `max_child_calls`: agent ตัวนี้แตกงานต่อได้กี่ตัว
- `max_parallel_calls`: agent ตัวนี้เรียกพร้อมกันได้กี่ตัว
- `timeout_seconds`: timeout ต่อการเรียก agent
- `max_calls_per_minute`, `max_calls_per_day`, `max_tokens_per_day`: budget กันใช้งานเกิน

### Direct Mode

Direct mode คือคุยกับ agent ตัวเดียวตรง ๆ

ตัวอย่าง:

User -> Coder -> User

ไม่มีการแตกงาน ไม่มี Team Monitor แบบเต็ม

### Team Mode

Team mode คือให้ agent ที่เลือกอยู่เป็นตัวแม่ แล้วกระจายงานให้ agent อื่น

ตัวอย่าง:

User -> Coder ที่เป็นตัวแม่  
Coder -> Researcher  
Coder -> Reviewer  
Researcher/Reviewer ส่งผลกลับ  
Coder รวมคำตอบสุดท้ายให้ User

ตอนนี้ไม่ต้องติ๊กว่าใครเป็น hub แล้ว เพราะทุก agent ที่เลือกสามารถเป็นตัวแม่ได้

### Parent / ตัวแม่

ตัวแม่คือ agent ที่รับคำสั่งจาก user ก่อน แล้วมีสิทธิ์แจกงานต่อ

ในระบบตอนนี้:

- ถ้าเลือก Coder แล้วเปิด Team mode Coder จะเป็นตัวแม่
- ถ้าเลือก Researcher แล้วเปิด Team mode Researcher จะเป็นตัวแม่
- ถ้าเลือก Reviewer แล้วเปิด Team mode Reviewer จะเป็นตัวแม่

### Delegate / ลูกทีม

Delegate คือ agent ตัวอื่นที่ตัวแม่เรียกไปช่วยทำงาน

เช่น Coder เป็นตัวแม่ แล้วเรียก Researcher กับ Reviewer

### Blackboard / Shared Workspace

Blackboard คือพื้นที่กลางที่ agent ทุกตัวเอาผลงานมาแปะไว้

ตัวอย่าง:

Researcher เขียนผล research ลง workspace  
Coder อ่านผลนั้นแล้วเขียน implementation plan  
Reviewer อ่านทั้งสองอันแล้ววิจารณ์  
Hub อ่านทุกอย่างแล้วสรุปคำตอบสุดท้าย

ใน database ตอนนี้ blackboard เก็บเป็น `Task` ที่ `kind = "blackboard"` ไม่ได้แยก table ใหม่

### Timeline

Timeline คือประวัติว่าเกิดอะไรขึ้นในงานนั้น เช่น:

- ตัวแม่เริ่ม planning
- ตัวแม่เรียก Researcher
- Researcher ทำงานเสร็จ
- Coder เรียก Reviewer ต่อ
- Hub รวมผลลัพธ์

ใน database timeline เก็บเป็น `Task` เช่นกัน

### Job

Job คือก้อนงาน Team mode ที่ backend เอาไปเข้าคิวให้ worker ทำ

ถ้าคุณเปิด Team mode แล้วส่งข้อความ frontend จะไม่ได้รอ request เดียวจนจบ แต่จะสร้าง job แล้วค่อย poll ผลลัพธ์

Job มี status เช่น:

- `queued`: รอทำ
- `running`: กำลังทำ
- `completed`: เสร็จแล้ว
- `failed`: ล้มเหลว
- `paused`: หยุดไว้
- `cancelled`: ยกเลิกแล้ว
- `pausing`, `cancelling`: กำลังเปลี่ยนสถานะ

## 4. โครงสร้างโฟลเดอร์แบบอ่านง่าย

```text
backend/
  cmd/api/main.go                         จุดเริ่ม backend และ register routes
  internal/adapter/handler/               รับ HTTP request
  internal/adapter/repository/            คุย DB และ Hermes API
  internal/domain/entity/                 model/table หลัก
  internal/domain/repository/             interface repository
  internal/domain/service/                interface AI service
  internal/middleware/                    auth, cors, logger, recovery
  internal/platform/config/               env config
  internal/platform/database/             SQLite connect + automigrate
  internal/usecase/                       business logic
    chat_usecase.go                       chat, job queue, metrics
    orchestration.go                      logic กระจายงาน multi-agent
    agent_usecase.go                      เพิ่ม/แก้/ลบ agent
    conversation_usecase.go               ห้องแชท

frontend/src/app/
  core/constants/api.constants.ts         path API
  core/interceptors/hermes-auth...        แนบ admin token
  features/chat/pages/chat-page/          หน้า chat หลัก
  features/chat/services/                 service เรียก API
  features/chat/state/chat.store.ts       state กลางของหน้า chat
  shared/models/                          type/interface ฝั่ง frontend
  shared/components/message-bubble/       bubble ข้อความ
```

## 5. API หลักที่ backend เปิดให้ frontend

Routes อยู่ที่ `backend/cmd/api/main.go`

### Health

```text
GET /api/health
GET /api/health/hermes
```

ใช้ตรวจว่า backend และ Hermes หลักยังตอบอยู่ไหม

### Chat

```text
POST /api/chat
POST /api/chat/stream
POST /api/chat/jobs
GET  /api/chat/jobs?conversation_id=...
GET  /api/chat/jobs/:id
POST /api/chat/jobs/:id/retry
POST /api/chat/jobs/:id/cancel
POST /api/chat/jobs/:id/pause
POST /api/chat/jobs/:id/resume
```

ใช้ส่งข้อความ, stream response, สร้าง job, ดู job, คุม job

### Conversation

```text
GET    /api/conversations
GET    /api/conversations?agent_id=...
GET    /api/conversations/:id
GET    /api/conversations/:id/replay
PATCH  /api/conversations/:id
DELETE /api/conversations/:id
```

ใช้ดูห้องแชท, โหลดข้อความเก่า, โหลด replay monitor, เปลี่ยนชื่อห้อง, ลบห้อง

### Agents

```text
POST   /api/agents
GET    /api/agents
GET    /api/agents/:id
PUT    /api/agents/:id
DELETE /api/agents/:id
POST   /api/agents/:id/health
```

ใช้เพิ่ม/แก้/ลบ/เช็ก agent

### Metrics

```text
GET /api/metrics
```

ใช้ดูสถิติ jobs, usage, success rate, queue depth

## 6. Frontend ทำงานอย่างไร

หน้า chat หลักคือ:

```text
frontend/src/app/features/chat/pages/chat-page/chat-page.component.ts
frontend/src/app/features/chat/pages/chat-page/chat-page.component.html
frontend/src/app/features/chat/pages/chat-page/chat-page.component.scss
```

State กลางอยู่ที่:

```text
frontend/src/app/features/chat/state/chat.store.ts
```

Service เรียก backend อยู่ที่:

```text
frontend/src/app/features/chat/services/chat.service.ts
frontend/src/app/features/chat/services/agent.service.ts
```

### 6.1 ตอนเปิดหน้าเว็บ

ลำดับคร่าว ๆ:

1. `ChatPageComponent.ngOnInit()`
2. restore ค่า UI จาก `localStorage`
   - ความสูงกล่อง agent
   - sidebar collapsed หรือไม่
   - ความกว้าง sidebar
   - ความกว้าง monitor
   - admin token
3. load agents จาก backend
4. เลือก agent ตัวแรกถ้ายังไม่มี selected agent
5. load conversations ของ agent ที่เลือก
6. load metrics

### 6.2 State ที่ frontend เก็บ

ใน `ChatStore` มี signal หลัก ๆ:

- `messages`: ข้อความในห้องปัจจุบัน
- `conversations`: list ห้องแชท
- `activeConversationId`: ห้องที่เปิดอยู่
- `agents`: list agent
- `selectedAgentId`: agent ที่เลือก
- `orchestrationEnabled`: เปิด Team mode หรือไม่
- `orchestrationMode`: auto, parallel, pipeline, debate, voting
- `orchestrationEvents`: timeline
- `blackboardEntries`: workspace
- `orchestrationJobs`: jobs
- `orchestrationMetrics`: metrics
- `monitorLoading`, `monitorError`: สถานะ monitor

### 6.3 แถบซ้าย

แถบซ้ายมี:

- ปุ่มเปิด/ปิด sidebar
- list agents
- ปุ่ม Team/Direct
- dropdown policy
- ปุ่ม Add Agent
- drag handle จัดลำดับ agent
- ปุ่ม New Chat
- Recent Chats
- ปุ่ม rename chat
- ปุ่ม delete chat

### 6.4 แถบขวา

แถบขวาขึ้นเมื่อเปิด Team mode

มี 4 หน้า:

1. Time
   - แสดง timeline
   - มีปุ่มลูกศรลงถ้าผู้ใช้เลื่อนขึ้นไปอ่านด้านบน

2. Chart
   - แสดง spider chart ของ active call
   - node คือ agent
   - edge คือการเรียกงานที่ยังไม่เสร็จ
   - ถ้างานเสร็จ node/edge ของ call นั้นจะหาย
   - กด node เพื่อดู popup รายละเอียดได้
   - zoom เข้า/ออกได้

3. Work
   - แสดง blackboard/shared workspace
   - ดูผลที่ agent แต่ละตัวเขียนไว้

4. Jobs
   - แสดง job ในห้องนี้
   - ดู status/result/error
   - กด pause/resume/cancel/retry ได้
   - แสดง metrics บางส่วน

## 7. Direct Mode ทำงานอย่างไร

Direct mode คือ flow ที่ง่ายที่สุด

```mermaid
sequenceDiagram
  participant U as User
  participant FE as Frontend
  participant BE as Backend
  participant DB as SQLite
  participant H as Hermes Agent

  U->>FE: พิมพ์ข้อความแล้วกดส่ง
  FE->>FE: เพิ่ม user message และ assistant placeholder
  FE->>BE: POST /api/chat/stream
  BE->>DB: สร้าง/หา conversation
  BE->>DB: save user message
  BE->>H: POST /v1/responses stream=true
  H-->>BE: SSE delta
  BE-->>FE: ส่ง SSE delta ต่อ
  FE->>FE: อัปเดตข้อความ assistant ทีละชิ้น
  BE->>DB: save assistant message ตอน stream จบ
  FE->>BE: refresh conversations/jobs
```

### Payload ที่ frontend ส่งไป backend

Direct mode ส่งไปที่:

```text
POST /api/chat/stream
```

ตัวอย่าง body:

```json
{
  "message": "ช่วยอธิบาย Docker",
  "history": [
    { "role": "user", "content": "..." },
    { "role": "assistant", "content": "..." }
  ],
  "conversation_id": "uuid หรือ null",
  "agent_id": "agent uuid",
  "orchestrate": false,
  "orchestration_mode": "auto"
}
```

### Backend ส่งอะไรไป Hermes

Backend ส่งไปที่:

```text
POST {agent.URL}/v1/responses
```

ตัวอย่าง:

```json
{
  "model": "hermes-agent",
  "input": [
    { "role": "user", "content": "ช่วยอธิบาย Docker" }
  ],
  "instructions": "You are a helpful AI assistant.",
  "stream": true
}
```

### Hermes ส่งอะไรกลับมา

ถ้า stream:

Hermes ส่ง SSE event เช่น:

```text
event: response.output_text.delta
data: {"delta":"ข้อความบางส่วน"}

event: response.completed
data: {"response":{"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}
```

Backend จะส่ง SSE นี้ต่อไปให้ frontend

Frontend จะอ่าน `response.output_text.delta` แล้วเอาไปต่อท้ายข้อความ assistant

## 8. Team Mode ทำงานอย่างไร

Team mode คือ flow หลักของระบบ multi-agent

ใน frontend ตอนเปิด Team mode แล้วกดส่งข้อความ จะไม่ได้ยิง `/api/chat/stream` แต่จะยิง:

```text
POST /api/chat/jobs
```

เพราะ Team mode อาจทำงานนาน มีหลาย agent หลายรอบ จึงใช้ job queue

```mermaid
sequenceDiagram
  participant U as User
  participant FE as Frontend
  participant BE as Backend
  participant DB as SQLite
  participant W as Worker
  participant A as Parent Agent
  participant B as Child Agents

  U->>FE: กดส่งใน Team mode
  FE->>FE: เพิ่ม user message และ assistant placeholder
  FE->>BE: POST /api/chat/jobs
  BE->>DB: ensure conversation
  BE->>DB: save user message
  BE->>DB: create orchestration job status=queued
  BE-->>FE: job_id + conversation_id
  FE->>BE: poll GET /api/chat/jobs/:id
  FE->>BE: poll GET /api/conversations/:id/replay
  W->>DB: claim queued job -> running
  W->>A: ให้ parent agent วางแผน
  A-->>W: plan JSON
  W->>B: เรียก child agents ตาม plan
  B-->>W: ส่งผลกลับ
  W->>DB: save timeline + blackboard
  W->>A: ให้ parent สรุปผลสุดท้าย
  A-->>W: final answer
  W->>DB: save assistant message + job completed
  FE->>BE: poll เห็น completed
  FE->>FE: แสดง final answer
```

### Team mode สร้าง job อย่างไร

ใน `ChatService.sendMessageStream()` ถ้า `store.orchestrationEnabled()` เป็น true จะเรียก `sendMessageJob()`

`sendMessageJob()` ส่ง:

```json
{
  "message": "คำสั่งผู้ใช้",
  "history": [],
  "conversation_id": "uuid หรือ null",
  "agent_id": "agent ที่เลือก",
  "orchestrate": true,
  "orchestration_mode": "auto"
}
```

Backend ที่ `ChatHandler.EnqueueMessage()` จะ:

1. parse request
2. สร้างหรือหา conversation
3. save user message
4. สร้าง `OrchestrationJob`
5. status เริ่มต้นคือ `queued`
6. return `job_id` กลับ frontend

### Worker ทำงานอย่างไร

Worker เริ่มที่:

```text
ChatUseCase.StartOrchestrationWorkers()
```

ตอน backend start จะเริ่ม worker ตาม env:

```text
ORCHESTRATION_WORKERS
```

default คือ 2

worker จะ:

1. ดึง job จาก queue
2. claim job เป็น `running`
3. decode request snapshot
4. เรียก `orchestrateMessageWithJob()`
5. ถ้าสำเร็จ save assistant message และ mark job `completed`
6. ถ้าพัง retry ถ้ายังไม่เกิน `MaxAttempts`
7. ถ้า retry หมด mark `failed`
8. ถ้าผู้ใช้กด cancel mark `cancelled`
9. ถ้าผู้ใช้กด pause mark `paused`

### Poller ทำอะไร

มี poller ทุก 2 วินาทีคอยมองหา job ที่ยัง `queued`

ข้อดีคือถ้า queue พลาด หรือ backend restart แล้วมี job ค้าง ระบบยังหยิบมาทำต่อได้

## 9. Workflow modes

Team mode มี 5 policy

### Auto

ให้ parent agent เลือก workflow ที่เหมาะเอง

เหมาะกับงานทั่วไป เช่น:

```text
ช่วยวิเคราะห์ requirements นี้ แล้วให้ coder ทำ implementation plan และ reviewer ตรวจความเสี่ยง
```

Auto อาจแตก parallel หรือ nested call ตามที่ planner เห็นว่าเหมาะ

### Parallel

แตกงานหลาย agent พร้อมกัน แล้วเอาผลกลับมารวม

ตัวอย่าง:

```text
ให้ Researcher หาแนวทาง, Coder ออกแบบ implementation, Reviewer หา risk พร้อมกัน แล้วรวมเป็นคำตอบเดียว
```

ในระบบใช้ `runDAGAgentTasks()` และ limit parallel ฝั่ง hub ด้วย `maxParallelHubCalls`

### Pipeline

ทำทีละลำดับ ตัวหลังอ่านผลจากตัวก่อนผ่าน blackboard

ตัวอย่าง:

```text
Researcher วิเคราะห์ก่อน จากนั้น Coder ใช้ผล Researcher เขียนแผน จากนั้น Reviewer ตรวจ
```

ใน backend ถ้า mode เป็น pipeline จะส่ง limit parallel เป็น 1 ทำให้ทำทีละ wave

### Debate

เป็นวงจรถกเถียง/ตรวจทาน

flow:

1. agent หลัก draft คำตอบ
2. critic/reviewer วิจารณ์
3. agent หลัก revise
4. reviewer ตรวจรอบสุดท้าย
5. parent รวมคำตอบ

เหมาะกับงานที่ต้องการคุณภาพ เช่น design decision, architecture review, code review

### Voting

ให้หลาย agent ตอบคำถามเดียวกันแบบอิสระ แล้ว parent ให้คะแนน/เลือกคำตอบดีที่สุด

เหมาะกับคำถามที่มีหลายแนวทาง เช่น:

```text
ควรออกแบบ architecture แบบไหนดี ให้หลาย agent เสนอคนละแนว แล้วเลือกแนวที่ดีที่สุด
```

## 10. Nested calls คืออะไร

Nested calls คือ agent ที่ถูกเรียก สามารถเรียก agent อื่นต่อได้

ตัวอย่าง:

```mermaid
flowchart TD
  User --> Hub[Coder เป็นตัวแม่]
  Hub --> Researcher
  Hub --> Frontend
  Frontend --> Reviewer
  Reviewer --> Frontend
  Researcher --> Hub
  Frontend --> Hub
  Hub --> User
```

อธิบาย:

1. User เลือก Coder และเปิด Team mode
2. Coder เป็น parent
3. Coder เรียก Researcher และ Frontend
4. Frontend ระหว่างทำงาน เรียก Reviewer ต่อ
5. Reviewer ส่งผลให้ Frontend
6. Frontend ส่งผลให้ Coder
7. Coder รวมคำตอบส่ง user

### ระบบกันแตกงานหลุดโลก

ใน `orchestration.go` มี limit:

```text
default depth = 3
max depth = 8
default child calls per agent = 2
max child calls per agent = 8
default parallel calls per agent = 2
max parallel calls per agent = 8
max total agent calls per job = 12
max DAG waves = 6
agent call timeout = 90 seconds
agent call retries = 1
```

ถ้า agent form แสดงเลข default เช่น depth 3 หมายความว่า frontend ส่งค่า 3 ไป backend แล้ว

ถ้าใน database เป็น 0 แปลว่า "ใช้ system default" ไม่ใช่แปลว่าไม่มี limit

## 11. Dynamic DAG ทำงานอย่างไร

ระบบ plan task มี field:

```json
{
  "id": "research",
  "agent_id": "...",
  "purpose": "Research options",
  "prompt": "...",
  "depends_on": []
}
```

และ task อื่นอาจเป็น:

```json
{
  "id": "implement",
  "agent_id": "...",
  "purpose": "Implementation plan",
  "prompt": "...",
  "depends_on": ["research"]
}
```

ความหมาย:

- `research` ทำได้เลย
- `implement` ต้องรอ `research` เสร็จก่อน

Backend จะจัดเป็น wave:

Wave 1: task ที่ไม่มี dependency  
Wave 2: task ที่ dependency เสร็จแล้ว  
Wave 3: task ต่อไป

ถ้า mode เป็น parallel หลาย task ใน wave เดียวกันทำพร้อมกันได้  
ถ้า mode เป็น pipeline จะทำทีละ task

## 12. Blackboard / Shared Workspace ละเอียด

ทุกครั้งที่ agent ทำงานเสร็จ backend จะบันทึกผลลง blackboard

ข้อมูล blackboard มีประมาณนี้:

```json
{
  "id": "uuid",
  "call_id": "uuid",
  "round": 1,
  "agent_name": "Researcher",
  "role": "researcher",
  "category": "agent_result",
  "key": "research_options_xxxxxxxx",
  "label": "Research options",
  "content": "ผลลัพธ์ที่ agent ตอบกลับมา",
  "status": "done",
  "timestamp": "..."
}
```

Backend ใช้ blackboard ในหลายจุด:

1. ส่ง snapshot ให้ agent ตัวถัดไปอ่าน
2. ส่งให้ child agent ใช้ประกอบการเรียกต่อ
3. ส่งให้ parent ใช้ตอนสรุป final answer
4. ส่งให้ frontend แสดงใน Work tab

ใน DB เก็บเป็น row ใน `tasks` โดย:

```text
kind = blackboard
detail = content
metadata = ข้อมูล category/key
```

## 13. Timeline / Monitor events ละเอียด

Backend จะ emit/persist monitor event ตอนเกิดเหตุการณ์สำคัญ

ชนิด event ที่พบบ่อย:

- `policy`: เลือก policy แล้ว
- `planning`: parent กำลังวางแผน
- `plan`: วางแผนเสร็จ
- `handoff`: เรียก agent อื่น
- `result`: agent ส่งผลกลับ
- `synthesis`: parent รวมผล
- `fallback`: ไม่มี agent ให้เรียก หรือ planner พังแล้วตอบตรง
- `blackboard`: ผลงานที่เขียนลง workspace

Frontend เอา event ไปแสดง:

- Time tab: แสดงเป็น timeline
- Chart tab: ใช้ handoff/result เพื่อวาด active node/edge
- Work tab: ใช้ blackboard

## 14. Chart ทำงานอย่างไร

Chart ไม่ได้โชว์ทุกอย่างตลอดเวลา แต่โชว์ "active calls"

หลักการ:

1. ถ้าเจอ event `handoff` ที่ยังไม่ terminal จะสร้าง node/edge
2. ถ้าเจอ event `result` หรือ status terminal จะลบ edge/call นั้นออก
3. ถ้า node ไม่มี active call แล้ว ก็หายจาก chart

เพราะฉะนั้น chart คือภาพสถานะ "ตอนนี้ใครกำลังเรียกใครอยู่" ไม่ใช่ history ทั้งหมด

ถ้าอยากดู history ให้ดู Time tab

## 15. Database เก็บอะไรบ้าง

AutoMigrate อยู่ที่:

```text
backend/internal/platform/database/sqlite.go
```

Tables หลัก:

### conversations

เก็บห้องแชท

field หลัก:

- `id`
- `agent_id`
- `title`
- `created_at`
- `updated_at`

### messages

เก็บข้อความในห้อง

field หลัก:

- `id`
- `conversation_id`
- `role`: user, assistant, system
- `content`
- `created_at`

### agents

เก็บ agent registry

field หลัก:

- `id`
- `name`
- `url`
- `api_key`
- `model`
- `role`
- `description`
- `capabilities`
- `allowed_agent_ids`
- `delegation_policy`
- limit ต่าง ๆ
- `status`

### tasks

เก็บ timeline และ blackboard

field หลัก:

- `id`
- `conversation_id`
- `call_id`
- `parent_call_id`
- `round`
- `kind`
- `status`
- `from_agent`
- `to_agent`
- `to_role`
- `label`
- `detail`
- `metadata`
- timestamps

### orchestration_jobs

เก็บ job Team mode

field หลัก:

- `id`
- `conversation_id`
- `agent_id`
- `mode`
- `status`
- `attempts`
- `max_attempts`
- `request_json`
- `result`
- `last_error`
- `started_at`
- `completed_at`

### agent_usages

เก็บ usage/budget แบบหยาบ ๆ

field หลัก:

- `agent_id`
- `day`
- `minute_window`
- `calls_day`
- `calls_minute`
- `input_tokens_day`
- `output_tokens_day`

## 16. Backend architecture

Backend แยกชั้นแบบนี้:

```mermaid
flowchart TD
  Handler[Handler: HTTP]
  Usecase[Usecase: business logic]
  Repo[Repository: DB/Hermes]
  Entity[Entity: domain models]
  DB[(SQLite)]
  Hermes[Hermes API]

  Handler --> Usecase
  Usecase --> Repo
  Repo --> DB
  Repo --> Hermes
  Usecase --> Entity
```

### Handler

รับ HTTP request จาก frontend

ตัวอย่าง:

- `chat_handler.go`
- `agent_handler.go`
- `conversation_handler.go`
- `health_handler.go`

### Usecase

เป็น business logic

ตัวอย่าง:

- `chat_usecase.go`: chat, jobs, metrics
- `orchestration.go`: multi-agent orchestration
- `agent_usecase.go`: agent registry
- `conversation_usecase.go`: conversation

### Repository

คุยกับของภายนอก:

- SQLite repositories
- Hermes repository

### Entity

struct ที่แทนข้อมูลหลักในระบบ:

- Agent
- Conversation
- Message
- Task
- OrchestrationJob
- AgentUsage

## 17. Backend คุยกับ Hermes อย่างไร

ไฟล์หลัก:

```text
backend/internal/adapter/repository/hermes_repository.go
```

Backend ส่ง request ไป:

```text
POST {baseURL}/v1/responses
```

แบบ non-stream:

```json
{
  "model": "hermes-agent",
  "input": [
    { "role": "user", "content": "..." }
  ],
  "instructions": "You are a helpful AI assistant. Answer accurately and clearly.",
  "stream": false
}
```

แบบ stream:

```json
{
  "model": "hermes-agent",
  "input": [
    { "role": "user", "content": "..." }
  ],
  "instructions": "You are a helpful AI assistant.",
  "stream": true
}
```

ถ้าเป็น agent ที่มี API key:

```text
Authorization: Bearer {api_key}
```

ถ้าไม่มี API key ก็ไม่ใส่ Authorization

## 18. Add Agent ทำงานอย่างไร

```mermaid
sequenceDiagram
  participant U as User
  participant FE as Frontend
  participant BE as Backend
  participant DB as SQLite

  U->>FE: กด Add Agent แล้วกรอกข้อมูล
  FE->>BE: POST /api/agents
  BE->>DB: insert agents
  DB-->>BE: agent row
  BE-->>FE: agent response
  FE->>FE: เพิ่ม agent เข้า list และเลือก agent นั้น
```

สิ่งที่ frontend ส่ง:

```json
{
  "name": "Coder",
  "url": "http://127.0.0.1:8642",
  "api_key": "",
  "model": "hermes-agent",
  "role": "coder",
  "description": "เขียนโค้ด",
  "capabilities": "code, review",
  "allowed_agent_ids": "",
  "delegation_policy": "auto",
  "max_depth": 3,
  "max_child_calls": 2,
  "max_parallel_calls": 2,
  "timeout_seconds": 90,
  "max_calls_per_minute": 12,
  "max_calls_per_day": 240,
  "max_tokens_per_day": 200000
}
```

ถ้า `allowed_agent_ids` เป็นค่าว่าง หมายถึงเรียกได้ทุก agent ที่เป็นตัวเลือก

ถ้า frontend ส่ง `__none__` หมายถึงไม่อนุญาตให้เรียกใคร

## 19. เปลี่ยนชื่อห้องแชททำงานอย่างไร

ใน Recent Chats:

1. กดไอคอนดินสอ หรือดับเบิลคลิกชื่อห้อง
2. frontend เปลี่ยนเป็น input
3. กด Enter หรือคลิกออก
4. frontend update ชื่อแบบ optimistic ก่อน
5. frontend ยิง:

```text
PATCH /api/conversations/:id
```

body:

```json
{
  "title": "ชื่อใหม่"
}
```

6. backend trim ชื่อ ถ้ายาวเกิน 120 ตัวอักษรจะตัด
7. backend update `conversations.title` และ `updated_at`
8. frontend รับ conversation ใหม่แล้ว update list
9. ถ้า PATCH fail frontend rollback กลับชื่อเดิม

## 20. Admin token / Security ตอนนี้

ระบบมี optional admin token

Frontend เก็บ token ใน localStorage key:

```text
hermes.adminToken
```

แล้วแนบ header:

```text
X-Hermes-Admin-Token: ...
```

Backend middleware:

```text
middleware.OptionalBearerAuth(cfg.AdminToken)
```

ถ้าไม่ได้ตั้ง `ADMIN_TOKEN` ระบบจะไม่บังคับ token

สรุป: ตอนนี้เป็น security แบบ internal/local tool ยังไม่ใช่ระบบ permission หลาย user แบบ production

## 21. Config สำคัญ

อยู่ที่:

```text
backend/internal/platform/config/config.go
```

env หลัก:

```text
PORT=3000
HERMES_API_URL=http://127.0.0.1:8642
HERMES_API_KEY=
HERMES_MODEL=hermes-agent
CORS_ALLOW_ORIGINS=http://localhost:4200
ADMIN_TOKEN=
ORCHESTRATION_WORKERS=2
DB_PATH=hermes.db
```

## 22. ระบบเต็มแค่ไหน

ตอนนี้ระบบเต็มในระดับ:

```text
Local/Internal multi-agent workspace ที่ใช้งานจริงได้
```

เพราะมีครบ:

- chat
- streaming
- conversation history
- rename/delete conversation
- agent registry
- agent health
- direct/team mode
- auto/parallel/pipeline/debate/voting
- nested agent calls
- DAG dependency พื้นฐาน
- blackboard/shared workspace
- timeline
- spider chart
- jobs
- pause/resume/cancel/retry
- metrics
- SQLite persistence
- Swagger
- CORS/auth middleware

แต่ยังไม่ใช่ production เต็มร้อย เพราะยังควรมี:

- migration version จริงจัง แทนพึ่ง AutoMigrate อย่างเดียว
- E2E test กด flow จริงทั้ง browser
- toast/error UI ให้ผู้ใช้เห็นชัด
- permission แยก user/role
- trace id ต่อ agent call แบบละเอียด
- cleanup backup/temp files
- centralized logs
- deployment hardening

## 23. ถ้าเกิดปัญหา ควรไล่ดูตรงไหน

### ส่งข้อความแล้วไม่ตอบ

เช็ก:

1. backend รันอยู่ไหม
2. Hermes agent URL ถูกไหม
3. agent health online ไหม
4. browser console มี CORS ไหม
5. backend log มี error จาก `/v1/responses` ไหม

### Team mode แล้ว job ค้าง

เช็ก:

1. Jobs tab status คืออะไร
2. `/api/chat/jobs/:id` มี `last_error` ไหม
3. backend worker รันไหม
4. `ORCHESTRATION_WORKERS` มากกว่า 0 ไหม
5. agent ที่ถูกเรียก offline หรือ timeout ไหม

### Chart ไม่ขึ้น

สาเหตุที่เป็นไปได้:

1. ยังไม่มี active handoff
2. งานเสร็จเร็ว node เลยหายไปแล้ว
3. ต้องดู Time tab ถ้าต้องการ history
4. monitor replay ยังไม่ sync

### Rename ห้องแล้วเด้งกลับชื่อเดิม

แปลว่า PATCH fail แล้ว frontend rollback

เช็ก:

1. backend restart หลังแก้ CORS แล้วหรือยัง
2. CORS allow methods มี PATCH แล้วไหม
3. `/api/conversations/:id` มี route PATCH ไหม
4. browser console มี error ไหม

### Port 3000 ใช้ไม่ได้

แปลว่ามี backend ตัวเก่ารันอยู่

ให้หา process ที่ใช้ port 3000 แล้วปิดก่อน หรือเปลี่ยน `PORT`

## 24. สรุปสุดท้ายแบบสั้นมาก

โปรแกรมนี้ทำงานแบบนี้:

```text
User
  -> Angular Chat UI
  -> Go Backend API
  -> SQLite เก็บข้อมูล
  -> Hermes Agent ตอบ/วางแผน/แตกงาน
  -> Backend บันทึก timeline + workspace + job
  -> Frontend แสดง chat + monitor
```

ถ้า Direct mode:

```text
User -> Agent เดียว -> User
```

ถ้า Team mode:

```text
User -> Parent Agent -> Child Agents -> Blackboard -> Parent สรุป -> User
```

ถ้า nested:

```text
User -> Parent -> Child -> Grandchild -> Child -> Parent -> User
```

จุดที่ทำให้ระบบนี้ไม่ใช่ chat app ธรรมดาคือ:

- agent เรียก agent ต่อได้
- มี workflow หลายแบบ
- มี shared workspace
- มี job queue
- มี monitor เห็นการทำงาน
- เก็บ replay ย้อนหลังได้

