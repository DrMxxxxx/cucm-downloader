FROM golang:1.26.12-alpine@sha256:d8fb4fff81351d1107e8cf6e1e542e556dcb78bb55e70631c65813e4a4e685dd AS build

ENV CGO_ENABLED=0
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Created here because the final image has no shell. New named volumes inherit the owner.
RUN go build -trimpath -ldflags="-s -w" -o /out/cucm-downloader ./cmd/cucm-downloader \
    && mkdir -p /out/data /out/state /out/archive

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5

# The buffer contract this image writes (docs/design/buffer-contract.md), visible with docker inspect.
# A change of the contract raises the number in the downloader and in the integration package `cucm`.
LABEL buffer-contract="6"
LABEL org.opencontainers.image.title="cucm-downloader"
LABEL org.opencontainers.image.description="Copies log files from Cisco Unified Communications Manager clusters to a local buffer for an Elastic Agent"
LABEL org.opencontainers.image.source="https://github.com/DrMxxxxx/cucm-downloader"
LABEL org.opencontainers.image.url="https://github.com/DrMxxxxx/cucm-downloader"
LABEL org.opencontainers.image.documentation="https://github.com/DrMxxxxx/cucm-downloader/blob/main/download/README.md"
LABEL org.opencontainers.image.licenses="Apache-2.0"

COPY THIRD_PARTY_NOTICES.txt /usr/share/doc/cucm-downloader/THIRD_PARTY_NOTICES.txt
COPY --from=build /out/cucm-downloader /usr/local/bin/cucm-downloader
COPY --from=build --chown=65532:65532 --chmod=0770 /out/data /data
COPY --from=build --chown=65532:65532 --chmod=0750 /out/state /state
COPY --from=build --chown=65532:65532 --chmod=0750 /out/archive /archive

USER 65532:65532

HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD ["/usr/local/bin/cucm-downloader", "health", "--config", "/etc/cucm-downloader/config.yaml"]

ENTRYPOINT ["/usr/local/bin/cucm-downloader"]
CMD ["run", "--config", "/etc/cucm-downloader/config.yaml"]
