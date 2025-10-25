# syntax=docker/dockerfile:1

FROM golang:1.24 as builder
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/orchestrator ./cmd/orchestrator
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/worker ./cmd/worker

FROM alpine:3.20
RUN adduser -D -H app
USER app
WORKDIR /home/app
COPY --from=builder /out/orchestrator /usr/local/bin/orchestrator
COPY --from=builder /out/worker /usr/local/bin/worker
ENV DB_DSN=postgres://edw:edwpass@postgres:5432/edw?sslmode=disable
ENV RABBITMQ_URL=amqp://edw:edwpass@rabbitmq:5672/
ENV HTTP_ADDR=:8080
ENTRYPOINT ["/usr/local/bin/orchestrator"]
