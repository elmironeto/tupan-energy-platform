# syntax=docker/dockerfile:1
FROM golang:1.22.8-alpine3.20 AS builder

ARG MC_RELEASE=RELEASE.2024-01-16T16-06-34Z
ENV CGO_ENABLED=0 \
    GOTOOLCHAIN=auto

RUN apk add --no-cache git
WORKDIR /src
RUN git clone --depth 1 --branch "${MC_RELEASE}" https://github.com/minio/mc.git . \
    && go build -trimpath -ldflags="-s -w" -o /out/mc .

FROM alpine:3.20.3
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/mc /usr/local/bin/mc
ENTRYPOINT ["/usr/local/bin/mc"]
