FROM golang:1.22-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /scheduler ./cmd/scheduler
RUN CGO_ENABLED=0 GOOS=linux go build -o /worker ./cmd/worker

FROM alpine:3.19
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /scheduler /usr/local/bin/scheduler
COPY --from=builder /worker /usr/local/bin/worker

EXPOSE 8080 9090
ENTRYPOINT ["scheduler"]
