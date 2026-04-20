FROM golang:1.21-alpine AS builder

WORKDIR /app

# Copy module files first for better layer caching.
# go mod tidy generates go.sum if not present and prunes unused deps.
COPY go.mod ./
RUN go mod tidy 2>/dev/null || true

COPY . .
RUN go mod tidy && \
    CGO_ENABLED=0 GOOS=linux go build -o server ./cmd/server

# ── Runtime image ─────────────────────────────────────────────────────────────
FROM alpine:3.19

RUN apk add --no-cache ca-certificates tzdata curl

WORKDIR /app
COPY --from=builder /app/server .

EXPOSE 8080
CMD ["./server"]
