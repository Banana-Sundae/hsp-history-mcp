FROM python:3.13-slim

LABEL org.opencontainers.image.title="hsp-history" \
      org.opencontainers.image.description="MCP server for past GB train punctuality, from National Rail HSP data"

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py entrypoint.sh ./
RUN chmod +x entrypoint.sh

ENV DATA_DIR=/config PORT=8765 PUID=99 PGID=100 PYTHONUNBUFFERED=1
EXPOSE 8765
VOLUME ["/config"]
HEALTHCHECK --interval=60s --timeout=5s --start-period=10s CMD python -c "import os,urllib.request as u; u.urlopen('http://127.0.0.1:'+os.environ['PORT']+'/health', timeout=4)"
ENTRYPOINT ["/app/entrypoint.sh"]
