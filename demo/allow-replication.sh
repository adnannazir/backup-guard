#!/bin/sh
# pg_basebackup connects as a replication client, which pg_hba.conf allows separately.
echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"
