# Build stage: static binary, no cgo.
FROM golang:1.22-alpine AS build
WORKDIR /src

ENV CGO_ENABLED=0 \
    GOFLAGS=-mod=mod

# Dependencies first for layer caching.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/broker ./cmd/main.go

# Runtime stage.
FROM alpine:3.20

RUN apk add --no-cache curl ca-certificates tzdata \
    && addgroup -S app \
    && adduser -S -G app app

WORKDIR /app
COPY --from=build /out/broker /app/broker
COPY config/config.yml /app/config/config.yml

USER app
EXPOSE 8080

ENTRYPOINT ["/app/broker"]
