FROM python:3.12-slim-bookworm

ARG TARGETARCH
ARG BILIUP_VERSION=1.5.1
ARG BILIUP_SHA256_AMD64=5cad797ee91593753c80c2357834defe60840bc42fb12ccbda74444ea81bac38
ARG BILIUP_SHA256_ARM64=c4ecc70b138d47ac03838d25b8f8e0d32a64c203b088d463aab7c61cebcc2559

ENV DEBIAN_FRONTEND=noninteractive \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    TZ=Asia/Shanghai \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      tini \
      tzdata \
      xz-utils \
  && ln -snf "/usr/share/zoneinfo/${TZ}" /etc/localtime \
  && echo "${TZ}" > /etc/timezone \
  && ARCH="${TARGETARCH:-amd64}" \
  && case "${ARCH}" in \
       amd64|x86_64) \
         BILIUP_ASSET="biliupR-v${BILIUP_VERSION}-x86_64-linux-musl.tar.xz"; \
         BILIUP_SHA256="${BILIUP_SHA256_AMD64}" ;; \
       arm64|aarch64) \
         BILIUP_ASSET="biliupR-v${BILIUP_VERSION}-aarch64-linux.tar.xz"; \
         BILIUP_SHA256="${BILIUP_SHA256_ARM64}" ;; \
       *) echo "Unsupported TARGETARCH=${ARCH}" >&2; exit 1 ;; \
     esac \
  && mkdir -p /tmp/biliup-dl \
  && curl -fsSL "https://github.com/biliup/biliup/releases/download/v${BILIUP_VERSION}/${BILIUP_ASSET}" -o /tmp/biliup-dl/biliup.tar.xz \
  && echo "${BILIUP_SHA256}  /tmp/biliup-dl/biliup.tar.xz" | sha256sum -c - \
  && tar -xJf /tmp/biliup-dl/biliup.tar.xz -C /tmp/biliup-dl \
  && BILIUP_BIN="$(find /tmp/biliup-dl -type f -name biliup | head -n 1)" \
  && test -n "${BILIUP_BIN}" \
  && install -m 0755 "${BILIUP_BIN}" /usr/local/bin/biliup \
  && /usr/local/bin/biliup --version \
  && rm -rf /tmp/biliup-dl \
  && apt-get purge -y --auto-remove xz-utils \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY deploy/container-entrypoint.sh /usr/local/bin/bili-entrypoint.sh

RUN pip install --no-cache-dir --no-deps . \
  && chmod +x /usr/local/bin/bili-entrypoint.sh \
  && mkdir -p /var/lib/bilibili-steward/cookies /var/lib/bilibili-steward/accounts /etc/opl/accounts /tmp/bili-stage

ENV BILI_OPS_STATE_DIR=/var/lib/bilibili-steward \
    BILI_OPS_STAGE_DIR=/tmp/bili-stage \
    BILI_OPS_COOKIES_DIR=/var/lib/bilibili-steward/cookies \
    BILI_OPS_BILIUP_BIN=/usr/local/bin/biliup \
    BILI_ACCOUNTS=auto \
    BILI_ACCOUNTS_ROOT=/etc/opl/accounts \
    BILI_NODE_MODE=daemon \
    BILI_WORKER_NODE=pub-bili-docker \
    BILI_ALLOWED_HOURS_CST=9-22 \
    BILI_MIN_INTERVAL_MIN=25 \
    BILI_POLL_INTERVAL_SEC=60

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD sh -c '/usr/local/bin/biliup --version >/dev/null && bili-ops --help >/dev/null'

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["/usr/local/bin/bili-entrypoint.sh"]
