# Multi-stage build: compile in Go, ship in a minimal image.
FROM golang:1.26-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /enviro-ingest .

# Runtime stage.
FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /enviro-ingest /usr/local/bin/enviro-ingest

EXPOSE 8080 9090
ENTRYPOINT ["/usr/local/bin/enviro-ingest"]
