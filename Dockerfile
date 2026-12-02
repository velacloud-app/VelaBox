# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder

ARG TARGETOS=linux
ARG TARGETARCH=amd64

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/velabox ./cmd/velabox

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata su-exec wget ffmpeg \
    && mkdir -p /config /downloads /media

COPY --from=builder /out/velabox /usr/local/bin/velabox

RUN printf '%s\n' \
    '#!/bin/sh' \
    'set -eu' \
    '' \
    'PUID="${PUID:-0}"' \
    'PGID="${PGID:-0}"' \
    'UMASK="${UMASK:-022}"' \
    'DATA_DIR="${VELABOX_DATA_DIR:-${NASTOOL_DATA_DIR:-/config}}"' \
    '' \
    'umask "${UMASK}"' \
    'mkdir -p "${DATA_DIR}"' \
    '' \
    'if [ "${PUID}" != "0" ] || [ "${PGID}" != "0" ]; then' \
    '    chown -R "${PUID}:${PGID}" "${DATA_DIR}" || true' \
    '    exec su-exec "${PUID}:${PGID}" "$@"' \
    'fi' \
    '' \
    'exec "$@"' \
    > /usr/local/bin/entrypoint.sh \
    && chmod +x /usr/local/bin/entrypoint.sh

ENV TZ=Asia/Shanghai \
    VELABOX_CONFIG=/config/config.yaml \
    VELABOX_DATA_DIR=/config \
    PUID=0 \
    PGID=0 \
    UMASK=022

EXPOSE 3000

VOLUME ["/config", "/downloads", "/media"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -qO- http://127.0.0.1:3000/healthz >/dev/null 2>&1 || exit 1

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["/usr/local/bin/velabox"]
