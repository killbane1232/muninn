FROM golang:1.27.4-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY third_party/reticulum-go ./third_party/reticulum-go
RUN go mod download
COPY . .
RUN mkdir /out && CGO_ENABLED=0 go build -trimpath -o /out/muninn-rns .
FROM debian:bookworm-slim AS runtime
RUN useradd --uid 10001 --create-home rns && mkdir -p /data/rns && chown -R rns:rns /data
COPY --from=build /out/muninn-rns /usr/local/bin/muninn-rns
USER rns
WORKDIR /data
VOLUME ["/data"]
ENV MUNINN_TRANSPORT=rns MUNINN_RNS_CONFIG=/data/rns/config MUNINN_STORE_DSN=/data/muninn.db
ENTRYPOINT ["muninn-rns"]
