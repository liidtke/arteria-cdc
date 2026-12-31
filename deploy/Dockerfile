# syntax=docker/dockerfile:1
# arteria-cdc engine image, built from source with the pinned Blood toolchain.
#
#   docker build -f deploy/Dockerfile -t arteria-cdc .
#   docker run --rm -v "$PWD/deploy/arteria-cdc.toml:/etc/arteria-cdc/arteria-cdc.toml" \
#     -e ARTERIA_CDC_ARTERIA_TOKEN=change-me arteria-cdc check
ARG BLOOD_VERSION=0.0.28
ARG VERSION=0.1.0

FROM registry.opensuse.org/opensuse/tumbleweed:latest AS build
ARG BLOOD_VERSION
RUN zypper --non-interactive install --no-recommends clang findutils gawk git \
  && zypper clean --all
RUN curl -fsSL https://raw.githubusercontent.com/anomalyco/blood/HEAD/tools/install/install.sh -o /tmp/install.sh \
  && sh /tmp/install.sh --version "$BLOOD_VERSION" --root /opt/blood \
  && rm /tmp/install.sh
ENV PATH="/opt/blood/bin:${PATH}"
WORKDIR /src
COPY workspace.blood package.lock ./
COPY core/package.blood core/package.blood
COPY kv/package.blood kv/package.blood
COPY plugins/sqlserver/package.blood plugins/sqlserver/package.blood
COPY plugins/mongodb/package.blood plugins/mongodb/package.blood
COPY plugins/postgres/package.blood plugins/postgres/package.blood
COPY plugins/mariadb/package.blood plugins/mariadb/package.blood
COPY hydrate/blood/package.blood hydrate/blood/package.blood
COPY engine/package.blood engine/package.blood
RUN blood pkg fetch
COPY core ./core
COPY kv ./kv
COPY plugins ./plugins
COPY hydrate/blood ./hydrate/blood
COPY engine ./engine
RUN blood build arteria.cdc.main.main -o /out/arteria-cdc

FROM registry.opensuse.org/opensuse/tumbleweed:latest AS runtime
ARG VERSION
LABEL org.opencontainers.image.title="arteria-cdc" \
      org.opencontainers.image.description="CDC engine with Arteria and KV offload" \
      org.opencontainers.image.version="${VERSION}"
RUN zypper --non-interactive install --no-recommends unixODBC libtdsodbc0 libmongoc2 libbson2 ca-certificates \
  && zypper clean --all \
  && mkdir -p /etc/unixODBC \
  && printf '[ODBC Drivers]\nFreeTDS=Installed\n\n[FreeTDS]\nDescription=FreeTDS\nDriver=/usr/lib64/libtdsodbc.so.0\nUsageCount=1\n' > /etc/unixODBC/odbcinst.ini \
  && cp /etc/unixODBC/odbcinst.ini /etc/odbcinst.ini \
  && useradd --system --no-create-home --home-dir /var/lib/arteria-cdc --shell /sbin/nologin cdc \
  && mkdir -p /var/lib/arteria-cdc /etc/arteria-cdc \
  && chown cdc /var/lib/arteria-cdc
COPY --from=build /out/arteria-cdc /usr/local/bin/arteria-cdc
COPY deploy/arteria-cdc.toml /etc/arteria-cdc/arteria-cdc.toml
USER cdc
WORKDIR /etc/arteria-cdc
VOLUME /var/lib/arteria-cdc
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/arteria-cdc"]
CMD ["run", "--config", "/etc/arteria-cdc/arteria-cdc.toml"]
