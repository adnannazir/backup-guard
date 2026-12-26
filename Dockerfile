# backup-guard image: PostgreSQL programs + Python, no compilers, no apt.
#
# Dumps work with servers of this major version and older ones. Restore tests of physical
# backups start the copied cluster, so for those the version has to be the same:
#   docker build --build-arg PG_MAJOR=16 -t backup-guard:16 .
# Ready images: ghcr.io/adnannazir/backup-guard, made from docker-bake.hcl
ARG PG_MAJOR=19
ARG PYTHON_VERSION=3.12

FROM python:${PYTHON_VERSION}-slim-bookworm AS python

FROM postgres:${PG_MAJOR}-bookworm
LABEL org.opencontainers.image.source="https://github.com/adnannazir/backup-guard" \
      org.opencontainers.image.licenses="MIT"
# Take a ready-built Python from the official image (same Debian release, same libraries).
COPY --from=python /usr/local/bin/ /usr/local/bin/
COPY --from=python /usr/local/lib/ /usr/local/lib/
RUN ldconfig && python3 -m venv /opt/backup-guard

COPY pyproject.toml README.md LICENSE /build/
COPY src /build/src
RUN /opt/backup-guard/bin/pip install --no-cache-dir '/build[all]' && rm -rf /build

RUN mkdir -p /var/lib/backup-guard/backups /var/lib/backup-guard/report /etc/backup-guard \
 && chown -R postgres:postgres /var/lib/backup-guard \
 && chmod 700 /var/lib/backup-guard/backups

ENV PATH=/opt/backup-guard/bin:$PATH \
    BACKUP_GUARD_CONFIG=/etc/backup-guard/backup-guard.yml \
    PYTHONUNBUFFERED=1

USER postgres
WORKDIR /var/lib/backup-guard
ENTRYPOINT ["backup-guard"]
CMD ["schedule", "--now"]
