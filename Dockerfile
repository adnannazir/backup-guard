# pgbackup-guard image: PostgreSQL client tools + Python, no compilers, no apt.
#
# Client tools must be the same major version as your servers, or newer:
#   docker build --build-arg PG_MAJOR=16 -t pgbackup-guard .
ARG PG_MAJOR=17
ARG PYTHON_VERSION=3.12

FROM python:${PYTHON_VERSION}-slim-bookworm AS python

FROM postgres:${PG_MAJOR}-bookworm
# Take a ready-built Python from the official image (same Debian release, same libraries).
COPY --from=python /usr/local/bin/ /usr/local/bin/
COPY --from=python /usr/local/lib/ /usr/local/lib/
COPY --from=python /usr/local/include/ /usr/local/include/
RUN ldconfig && python3 -m venv /opt/pgguard

COPY pyproject.toml README.md /build/
COPY src /build/src
RUN /opt/pgguard/bin/pip install --no-cache-dir /build && rm -rf /build

RUN mkdir -p /var/lib/pgguard/backups /var/lib/pgguard/report /etc/pgguard \
 && chown -R postgres:postgres /var/lib/pgguard

ENV PATH=/opt/pgguard/bin:$PATH \
    PGGUARD_CONFIG=/etc/pgguard/pgguard.yml \
    PYTHONUNBUFFERED=1

USER postgres
WORKDIR /var/lib/pgguard
ENTRYPOINT ["pgguard"]
CMD ["schedule", "--now"]
