FROM golang:1.24-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/termite ./cmd/termite

FROM alpine:3.21
WORKDIR /app
COPY --from=builder /out/termite /usr/local/bin/termite
RUN mkdir -p /app/data
EXPOSE 7000
ENTRYPOINT ["termite"]
