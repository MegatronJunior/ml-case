ARG XRAY_IMAGE=ghcr.io/xtls/xray-core:26.11.9
ARG PROBE_IMAGE=python:3.11.14-slim-bookworm
FROM ${XRAY_IMAGE} AS upstream
FROM ${PROBE_IMAGE}
COPY --from=upstream /usr/local/bin/xray /usr/local/bin/xray
COPY server/probe.py server/gate.sh /app/
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/python3", "-B", "/app/probe.py"]
