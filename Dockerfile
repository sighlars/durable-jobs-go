# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -o /out/jobs-server ./cmd/server

FROM alpine:3.21
RUN adduser -D -H -u 10001 appuser
USER appuser
COPY --from=builder /out/jobs-server /usr/local/bin/jobs-server
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/jobs-server"]
