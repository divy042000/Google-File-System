FROM golang:1.22 AS builder
WORKDIR /app
COPY . .
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -o authserver .

FROM alpine:latest
WORKDIR /app
RUN apk --no-cache add ca-certificates
COPY --from=builder /app/authserver .
RUN chmod +x authserver
EXPOSE 8081
CMD ["./authserver"]
