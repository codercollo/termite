# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder
WORKDIR /src

RUN apk add --no-cache git ca-certificates

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/termite ./cmd/termite

FROM alpine:3.21
RUN addgroup -S termite && adduser -S -G termite termite \
    && mkdir -p /var/lib/termite \
    && chown -R termite:termite /var/lib/termite \
    && chmod 0700 /var/lib/termite

COPY --from=builder /out/termite /usr/local/bin/termite

USER termite
WORKDIR /var/lib/termite

EXPOSE 8080 9090
ENTRYPOINT ["/usr/local/bin/termite"]