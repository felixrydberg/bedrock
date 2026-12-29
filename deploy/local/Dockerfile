# Every Bedrock service in one image, for local testing only:
#   docker compose -f deploy/local/compose.yml up --build
FROM rust:1.92-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends libclang-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    CARGO_BUILD_JOBS=4 cargo build --release --locked \
      -p bedrock-api -p bedrock-relay -p bedrock-quicksilver -p bedrock-kv \
      -p bedrock-cdn -p bedrock-volume -p bedrock-gateway -p bedrock-compute \
      -p bedrock-cli \
    && mkdir /out && find target/release -maxdepth 1 -name 'bedrock-*' -type f -executable -exec cp {} /out/ \;

# The version CI tests against (.github/workflows/ci.yml).
FROM node:22-bookworm-slim AS workerd
RUN npm install --global workerd@1.20261210.1

FROM ghcr.io/openbao/openbao:2.2 AS openbao

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl openssl && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY --from=workerd /usr/local/lib/node_modules/workerd/node_modules/@cloudflare/workerd-linux-64/bin/workerd /usr/local/bin/workerd
COPY --from=openbao /usr/bin/bao /usr/local/bin/bao
COPY deploy/local/start.sh /usr/local/bin/bedrock-local
COPY deploy/local/smoke.sh /usr/local/bin/bedrock-smoke
# A Windows checkout may have CRLF line endings.
RUN sed -i 's/\r$//' /usr/local/bin/bedrock-local /usr/local/bin/bedrock-smoke \
    && chmod +x /usr/local/bin/bedrock-local /usr/local/bin/bedrock-smoke
# For `docker compose exec` and bedrock-cli.cmd, which mounts /data: start.sh writes it, and gives every service its own.
ENV BEDROCK_CONFIG=/data/cli.toml
VOLUME /data
ENTRYPOINT ["/usr/local/bin/bedrock-local"]
# Healthy means start.sh has written its records, every process answers /ready (admin ports), and the Gateway has proven
# its API keys current: it refuses every key before that, a few seconds after a cold start.
HEALTHCHECK --interval=5s --timeout=20s --start-period=60s --retries=12 CMD \
  test -s /tmp/bedrock/seeded || exit 1; for p in 7001 7101 7201 7301 7311 7321 7401 7501 7511 7521 7601 7701; do curl -fsS -m 2 http://127.0.0.1:$p/ready >/dev/null || exit 1; done; \
  curl -fsS -m 2 http://127.0.0.1:7601/metrics | grep -q '^bedrock_gateway_fresh 1$' || exit 1
