# pgbackup-guard image: PostgreSQL programs + Python, no compilers, no apt.
#
# Dumps work with servers of this major version and older ones. Restore tests of physical
# backups start the copied cluster, so for those the version has to be the same:
#   docker build --build-arg PG_MAJOR=16 -t pgbackup-guard:16 .
ARG PG_MAJOR=18
ARG PYTHON_VERSION=3.12

FROM python:${PYTHON_VERSION}-slim-bookworm AS python

FROM postgres:${PG_MAJOR}-bookworm
LABEL org.opencontainers.image.source="https://github.com/adnannazir/pgbackup-guard" \
      org.opencontainers.image.licenses="MIT"
# Take a ready-built Python from the official image (same Debian release, same libraries).
COPY --from=python /usr/local/bin/ /usr/local/bin/
COPY --from=python /usr/local/lib/ /usr/local/lib/
RUN ldconfig && python3 -m venv /opt/pgguard

COPY pyproject.toml README.md /build/
COPY src /build/src
RUN /opt/pgguard/bin/pip install --no-cache-dir '/build[all]' && rm -rf /build

RUN mkdir -p /var/lib/pgguard/backups /var/lib/pgguard/report /etc/pgguard \
 && chown -R postgres:postgres /var/lib/pgguard \
 && chmod 700 /var/lib/pgguard/backups

ENV PATH=/opt/pgguard/bin:$PATH \
    PGGUARD_CONFIG=/etc/pgguard/pgguard.yml \
    PYTHONUNBUFFERED=1

USER postgres
WORKDIR /var/lib/pgguard
ENTRYPOINT ["pgguard"]
CMD ["schedule", "--now"]
