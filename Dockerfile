FROM golang:1.27.4-alpine AS builder
RUN apk add --no-cache gcc musl-dev
WORKDIR /src
COPY go.mod go.sum ./
COPY third_party/reticulum-go ./third_party/reticulum-go
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /muninn .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /muninn /muninn
EXPOSE 8080
ENTRYPOINT ["/muninn"]
