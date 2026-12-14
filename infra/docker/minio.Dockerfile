# syntax=docker/dockerfile:1
FROM golang:1.22.8-alpine3.20 AS builder

ARG MINIO_RELEASE=RELEASE.2024-01-16T16-07-38Z
ENV CGO_ENABLED=0 \
    GOTOOLCHAIN=auto

RUN apk add --no-cache git
WORKDIR /src
RUN git clone --depth 1 --branch "${MINIO_RELEASE}" https://github.com/minio/minio.git . \
    && go build -trimpath -ldflags="-s -w" -o /out/minio .

FROM alpine:3.20.3
RUN apk add --no-cache ca-certificates curl tzdata
COPY --from=builder /out/minio /usr/local/bin/minio
EXPOSE 9000 9001
ENTRYPOINT ["/usr/local/bin/minio"]

