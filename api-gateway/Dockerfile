FROM golang:1.22 AS builder
WORKDIR /app
COPY . .
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -o gateway .

FROM alpine:latest
WORKDIR /app
RUN apk --no-cache add ca-certificates
COPY --from=builder /app/gateway .
RUN chmod +x gateway
EXPOSE 8080
CMD ["./gateway"]
