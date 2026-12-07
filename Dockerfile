# Builds both binaries into one small image.
FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/...

FROM alpine:3.21
COPY --from=build /out/raftkv /out/kvctl /usr/local/bin/
COPY deploy/cluster.docker.json /etc/raftkv/cluster.json
VOLUME /data
EXPOSE 7000
ENTRYPOINT ["raftkv", "-config", "/etc/raftkv/cluster.json", "-data", "/data", "-v"]
