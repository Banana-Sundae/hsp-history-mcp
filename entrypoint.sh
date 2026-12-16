#!/bin/sh
# Give the cache folder to Unraid's usual user (nobody:users), then run as that user, not root.
set -e
chown "$PUID:$PGID" /config
for f in /config/hsp_cache.sqlite* /config/mcp_token.txt; do
  if [ -f "$f" ] && [ ! -L "$f" ]; then chown "$PUID:$PGID" "$f"; fi
done
exec setpriv --reuid="$PUID" --regid="$PGID" --clear-groups python /app/server.py
