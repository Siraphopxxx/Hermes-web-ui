# Stage 1: Build
FROM golang:1.26-alpine AS builder
WORKDIR /app
RUN apk --no-cache add gcc musl-dev
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 GOOS=linux go build -o /api cmd/api/main.go

# Stage 2: Runtime
FROM alpine:3.19
RUN apk --no-cache add ca-certificates
WORKDIR /app
COPY --from=builder /api .
EXPOSE 3000
CMD ["./api"]
