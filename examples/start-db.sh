#!/bin/sh
set -eu

# The persistent Compose service runs as the postgres OS user.
bindir=$(pg_config --bindir)
if [ ! -f "$PGDATA/PG_VERSION" ]; then
    "$bindir/initdb" -D "$PGDATA" -U postgres --locale=C --encoding=UTF8 \
        --auth-local=peer --auth-host=reject
fi

exec "$bindir/postgres" -D "$PGDATA" -k "$PGHOST" \
    -c listen_addresses= -c unix_socket_permissions=0700
