# Hermes Web UI

Hermes Web UI คือเว็บแชทสำหรับคุยกับ Hermes Agent ผ่าน backend ของเราเอง ระบบนี้รองรับการคุยแบบ agent เดี่ยว, hub แจกงานให้ specialist หลายตัว, artifact/file output, timeline/workspace/jobs, scheduled jobs และส่งผลลัพธ์เข้าอีเมลผ่าน SMTP

เอกสารนี้เขียนให้คนที่ clone โปรเจกต์มาใหม่สามารถตั้งค่า รัน และใช้งานระบบได้ทันที

## สิ่งที่ระบบทำได้

- Chat กับ Hermes Agent ผ่าน OpenAI-compatible Responses API
- เลือก agent และ policy ได้ เช่น `auto`, `parallel`
- ให้ hub แตกงานไปหา researcher/coder แล้วรวมผลลัพธ์กลับมา
- สร้างและดาวน์โหลดไฟล์จาก agent เช่น `.html`, `.css`, `.js`, `.json`, `.md`, `.zip`
- เก็บ artifact ใน backend artifact store และโหลดผ่าน `/api/artifacts/:id/download`
- ดู timeline, workspace, chart, jobs และ raw trace ของแต่ละงาน
- ตั้ง Scheduled Jobs เช่น daily/cron/interval
- ส่งผลลัพธ์ของ scheduled job เข้า email ผ่าน SMTP

## โครงสร้างโปรเจกต์

```text
hermes-web-ui/
  backend/       Go + Fiber API, SQLite, orchestration, artifacts, email, scheduler
  frontend/      Angular UI
  deployments/   Docker Compose และไฟล์ deploy
  README.md      คู่มือหลักของโปรเจกต์
```

## Requirements

- Go 1.26+
- Node.js 22 LTS หรือใหม่กว่า
- npm 11+
- Hermes Agent/Gateway ที่มี endpoint แบบ OpenAI-compatible `/v1/responses`
- ถ้าจะส่ง email: SMTP account เช่น Gmail App Password

## Quick Start

### 1. Clone โปรเจกต์

```bash
git clone https://github.com/Siraphopxxx/Hermes-web-ui.git
cd Hermes-web-ui
```

### 2. ตั้งค่า backend env

```powershell
Copy-Item backend\.env.example backend\.env
```

เปิดไฟล์ `backend/.env` แล้วแก้ค่าหลัก ๆ:

```env
PORT=3000
HERMES_API_URL=http://127.0.0.1:8642
HERMES_API_KEY=your-hermes-api-key
HERMES_MODEL=hermes-agent
CORS_ALLOW_ORIGINS=http://localhost:4200
PUBLIC_BASE_URL=http://localhost:3000
```

ถ้าใช้ Cloudflare Tunnel ให้ตั้ง `PUBLIC_BASE_URL` เป็น URL tunnel ปัจจุบัน เช่น:

```env
PUBLIC_BASE_URL=https://your-current-tunnel.trycloudflare.com
```

ค่านี้สำคัญมาก เพราะใช้สร้างลิงก์ download artifact และลิงก์ใน email

### 3. รัน Hermes Agent/Gateway

ระบบ backend จะยิงไปที่:

```text
HERMES_API_URL=http://127.0.0.1:8642
```

ดังนั้นต้องเปิด Hermes Agent/Gateway ให้พร้อมก่อน หรือแก้ `HERMES_API_URL` ให้ชี้ไป server ที่ใช้งานจริง

สิ่งที่ต้องมีจากฝั่ง Hermes:

- URL ของ Hermes Gateway/Agent ที่รับ request ได้
- endpoint แบบ OpenAI-compatible `/v1/responses`
- API key ถ้า server นั้นเปิด auth
- model name ที่ต้องการใช้ เช่น `hermes-agent`

ตัวอย่างการตั้งค่า local:

```env
HERMES_API_URL=http://127.0.0.1:8642
HERMES_API_KEY=your-hermes-api-key
HERMES_MODEL=hermes-agent
```

ถ้า Hermes Gateway อยู่บน server อื่น:

```env
HERMES_API_URL=https://your-hermes-gateway.example.com
HERMES_API_KEY=server-api-key
HERMES_MODEL=hermes-agent
```

เช็คว่า backend มองเห็น Hermes ได้ด้วย:

```bash
curl http://localhost:3000/api/health/hermes
```

ถ้า health ของ Hermes ไม่ผ่าน ให้เช็คว่า Hermes Gateway รันอยู่จริง, port ถูกต้อง, firewall ไม่บล็อก, และ API key ถูกต้อง

### 4. รัน backend

เปิด terminal ที่ 1:

```bash
cd backend
go mod download
go run cmd/api/main.go
```

เช็ค backend:

```bash
curl http://localhost:3000/api/health
```

ถ้าปกติควรได้ response ประมาณ:

```json
{"success":true,"data":{"service":"hermes-web-ui-api","status":"ok"}}
```

### 5. รัน frontend

เปิด terminal ที่ 2:

```bash
cd frontend
npm install
npm start
```

เปิดเว็บ:

```text
http://localhost:4200
```

Frontend จะ proxy `/api/*` ไปที่ backend `http://localhost:3000`

## การเปิด Cloudflare Tunnel

ถ้าต้องการให้ agent หรือคนอื่นโหลด artifact ผ่าน internet:

```bash
cloudflared tunnel --url http://localhost:3000
```

หลังได้ URL ใหม่ เช่น:

```text
https://example.trycloudflare.com
```

ให้แก้ `backend/.env`:

```env
PUBLIC_BASE_URL=https://example.trycloudflare.com
```

แล้ว restart backend

ถ้าไม่อัปเดต `PUBLIC_BASE_URL` ลิงก์ download ใน chat/email อาจยังชี้ไป tunnel เก่าหรือ localhost

## การตั้งค่า Email SMTP

ถ้าจะให้ Scheduled Jobs ส่งผลลัพธ์เข้า email ให้ตั้งค่าใน `backend/.env`

ตัวอย่าง Gmail SMTP:

```env
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=your@gmail.com
SMTP_PASSWORD=your-google-app-password
SMTP_FROM=your@gmail.com
SMTP_FROM_NAME=Hermes
SMTP_USE_TLS=false
SMTP_STARTTLS=true
SMTP_TIMEOUT_MS=10000
```

ความหมายของแต่ละค่า:

- `SMTP_HOST`: server สำหรับส่ง email เช่น Gmail ใช้ `smtp.gmail.com`
- `SMTP_PORT`: port ของ SMTP server, Gmail แบบ STARTTLS ใช้ `587`
- `SMTP_USERNAME`: email account ที่ backend ใช้ login SMTP
- `SMTP_PASSWORD`: password สำหรับ SMTP; ถ้าใช้ Gmail ให้ใช้ Google App Password
- `SMTP_FROM`: email ผู้ส่ง ปกติใช้ตัวเดียวกับ `SMTP_USERNAME`
- `SMTP_FROM_NAME`: ชื่อผู้ส่งที่จะแสดงใน inbox
- `SMTP_USE_TLS`: ใช้ TLS ตั้งแต่เริ่ม connection, ปกติใช้ `true` กับ port `465`
- `SMTP_STARTTLS`: เริ่มแบบ plain แล้ว upgrade เป็น TLS, ปกติใช้ `true` กับ port `587`
- `SMTP_TIMEOUT_MS`: timeout ของการส่ง email หน่วย milliseconds

สำหรับ Gmail ห้ามใช้รหัสผ่าน Gmail ปกติ ให้ใช้ Google App Password แทน

ขั้นตอนสร้าง Gmail App Password:

1. เข้า Google Account ของ email ที่จะใช้ส่ง
2. ไปที่ Security
3. เปิด 2-Step Verification ถ้ายังไม่ได้เปิด
4. เข้า App passwords หรือเปิดลิงก์ `https://myaccount.google.com/apppasswords`
5. สร้าง app password ใหม่ เช่นตั้งชื่อ `Hermes SMTP`
6. Copy password 16 ตัวที่ Google สร้างให้
7. เอา password นั้นมาใส่ใน `SMTP_PASSWORD`

เอกสารทางการของ Google: https://support.google.com/mail/answer/185833

ตัวอย่างที่ถูกต้อง:

```env
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=your@gmail.com
SMTP_PASSWORD=xxxx xxxx xxxx xxxx
SMTP_FROM=your@gmail.com
SMTP_FROM_NAME=Hermes
SMTP_USE_TLS=false
SMTP_STARTTLS=true
```

อย่า commit `backend/.env` ขึ้น GitHub เพราะในนั้นมี secret เช่น SMTP password และ API key

หลังตั้งค่าแล้ว restart backend แล้วลองส่ง test email จากหน้าเว็บ หรือยิง API:

```bash
curl -X POST http://localhost:3000/api/email/test ^
  -H "Content-Type: application/json" ^
  -d "{\"to\":[\"your@gmail.com\"],\"subject\":\"Hermes test\",\"text_body\":\"hello from Hermes\"}"
```

## การใช้ Scheduled Jobs

เข้าเมนู `Scheduled Jobs` ในหน้าเว็บ แล้วสร้างงานใหม่ได้ เช่น:

```text
ทุกเช้า 8 โมง หาข่าว Cybersecurity ล่าสุด 5 ข่าว
สรุปภาษาไทยแบบกระชับ พร้อม source URL และส่งเข้า email
```

เลือก schedule ได้ 3 แบบ:

- `Daily`: รันทุกวันตามเวลาที่ตั้ง
- `Cron`: ใช้ cron expression เช่น `0 8 * * *`
- `Interval`: รันทุก ๆ จำนวนวินาทีที่กำหนด

ถ้าต้องการส่ง email ต้องใส่ `Email To` ด้วย เพราะ backend ต้องรู้ว่าจะส่งไปหาใคร

ผลลัพธ์ของ scheduled job จะอยู่ใน:

- หน้า Scheduled Jobs/Runs
- Conversation ที่ระบบสร้างให้
- Email ถ้าเลือก delivery เป็น email

## Artifact และ File Output

Agent สามารถส่งไฟล์กลับมาได้หลายรูปแบบ:

- inline content เช่น `hello.html`, `report.md`, `scientists.json`
- base64 content เช่น binary หรือ zip
- uploaded artifact ผ่าน `/api/artifacts`
- project zip เช่นเว็บ HTML/CSS/JS หรือ Go/Angular project

ตัวอย่าง prompt:

```text
สร้างเว็บ hello world แบบแยก index.html, styles.css, script.js ให้หน่อย
```

```text
หาข้อมูลนักวิทยาศาสตร์ 5 คน จาก https://en.wikipedia.org/wiki/Scientist แล้วทำเป็น scientists.json ให้หน่อย
```

```text
หาข้อมูลนักวิทยาศาสตร์ 5 คน แล้วทำเป็น landing page html css js แล้ว zip project กลับมาให้หน่อย
```

ถ้ามีไฟล์ ระบบจะแสดงใน Files/Workspace และสามารถกด open/download ได้

## API สำคัญ

```text
GET    /api/health
POST   /api/chat
POST   /api/chat/jobs
GET    /api/chat/jobs/:id
POST   /api/artifacts
GET    /api/artifacts/:id/download
GET    /api/conversations
GET    /api/conversations/:id/artifacts
GET    /api/agents
POST   /api/scheduled-jobs
GET    /api/scheduled-jobs
POST   /api/scheduled-jobs/:id/run
GET    /api/scheduled-jobs/:id/runs
POST   /api/email/test
```

Swagger:

```text
http://localhost:3000/swagger/
```

## คำสั่งที่ใช้บ่อย

Backend:

```bash
cd backend
go run cmd/api/main.go
go test ./...
```

Frontend:

```bash
cd frontend
npm install
npm start
npm run build
```

Docker:

```bash
docker compose -f deployments/docker-compose.yml up -d --build
docker compose -f deployments/docker-compose.yml down
```

## Troubleshooting

### กด download file ไม่ได้

เช็คว่า backend ยังรันอยู่ และ `PUBLIC_BASE_URL` ใน `backend/.env` ตรงกับ tunnel ปัจจุบันหรือไม่

ถ้าใช้ local อย่างเดียว ให้ใช้:

```env
PUBLIC_BASE_URL=http://localhost:3000
```

ถ้าใช้ tunnel ให้ใช้ URL tunnel ล่าสุด แล้ว restart backend

### Scheduled job ส่ง email ไม่ออก

เช็คค่า SMTP:

- `SMTP_HOST`
- `SMTP_PORT`
- `SMTP_USERNAME`
- `SMTP_PASSWORD`
- `SMTP_FROM`
- `SMTP_STARTTLS`
- `SMTP_USE_TLS`

สำหรับ Gmail ต้องเปิด 2-Step Verification แล้วสร้าง App Password

### Agent timeout

งาน research/web/news อาจใช้เวลานาน ให้เช็ค:

- agent server ยังทำงานอยู่หรือไม่
- agent มี internet/tool access หรือไม่
- timeout ของ agent และ backend เพียงพอหรือไม่
- prompt กว้างเกินไปหรือไม่

ถ้าต้องการลด timeout ให้แบ่งงานเป็นหัวข้อย่อย หรือใช้ policy `parallel`

### เปิด Scheduled Jobs แล้วว่าง

ลองกด refresh ในหน้านั้นก่อน ถ้ายังไม่มาให้เช็ค backend log และ endpoint:

```bash
curl http://localhost:3000/api/scheduled-jobs
```

### Go test พังเพราะไฟล์ artifact

runtime artifact ใหม่จะถูกเก็บใน `backend/.artifacts` และถูก ignore จาก git แล้ว  
ถ้ามี artifact เก่าใน `backend/artifacts` repo นี้มี sentinel `go.mod` เพื่อกันไม่ให้ `go test ./...` เอาไฟล์ output ของ agent ไป compile เป็น source code

## หมายเหตุสำหรับคนพัฒนาต่อ

- อย่า commit `backend/.env`, database, logs, artifact runtime files, `node_modules`, `dist`
- ถ้าเปิด tunnel ใหม่ อย่าลืมอัปเดต `PUBLIC_BASE_URL`
- ถ้าเพิ่ม output file format ใหม่ ให้เช็คทั้ง backend artifact parser และ frontend download/open fallback
- ถ้าเพิ่ม scheduled delivery channel ใหม่ เช่น Telegram ให้ต่อที่ backend usecase ก่อน แล้วค่อยเพิ่ม UI
