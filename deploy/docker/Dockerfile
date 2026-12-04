ARG BASE_IMAGE=alpine:3.22
FROM ${BASE_IMAGE}
ARG APK_MIRROR=https://dl-cdn.alpinelinux.org/alpine
RUN branch=v$(cut -d. -f1,2 /etc/alpine-release) && \
    apk add --no-cache --repositories-file /dev/null \
      --repository "$APK_MIRROR/$branch/main" --repository "$APK_MIRROR/$branch/community" \
      ca-certificates tzdata procps-ng && \
    addgroup -g 10001 tibridge && adduser -D -H -u 10001 -G tibridge tibridge && \
    mkdir -p /var/lib/tibridge && chown tibridge:tibridge /var/lib/tibridge
COPY bin/ /opt/tibridge/bin/
COPY ui/ /opt/tibridge/ui/
COPY licenses/ /opt/tibridge/licenses/
COPY BUILD /opt/tibridge/BUILD
ENV DBNGINX_WEB_TICDC_BINARY=/opt/tibridge/bin/cdc \
    DBNGINX_WEB_TICDC_DATA_DIR=/var/lib/tibridge/engine \
    DBNGINX_WEB_DB_DRIVER=sqlite \
    DBNGINX_WEB_DB_DSN=/var/lib/tibridge/metadata.db
WORKDIR /var/lib/tibridge
USER 10001:10001
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=5s --start-period=15s CMD wget -q -O /dev/null http://127.0.0.1:8080/api/health || exit 1
ENTRYPOINT ["/opt/tibridge/bin/tibridge-web"]
CMD ["-addr", ":8080", "-ui-dir", "/opt/tibridge/ui"]
