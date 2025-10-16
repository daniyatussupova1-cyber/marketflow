# Build stage
FROM golang:1.23-bullseye AS builder

WORKDIR /build

COPY go.mod go.sum ./
RUN go mod download

COPY . .
# Указываем корректный путь к main.go
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o marketflow ./cmd/marketflow

# Final stage
FROM gcr.io/distroless/static-debian11

WORKDIR /app
COPY --from=builder /build/marketflow /app/

USER nonroot:nonroot

HEALTHCHECK --interval=30s --timeout=3s \
    CMD ["/app/marketflow", "health"] || exit 1

CMD ["/app/marketflow"]