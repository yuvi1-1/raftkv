FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/raftkv ./cmd/raftkv-cli ./cmd/chaos

FROM alpine:3.20
RUN adduser -D -u 10001 raft && mkdir /data && chown raft /data
COPY --from=build /out/ /usr/local/bin/
USER raft
VOLUME /data
EXPOSE 7000
ENTRYPOINT ["raftkv"]
