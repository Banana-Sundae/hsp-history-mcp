# HSP History for Unraid

Gives Claude past train punctuality since 1 June 2026 (up to a year back), from National Rail's HSP data.

## 1. Install on Unraid

GitHub builds the image on every push to `main`: `ghcr.io/banana-sundae/hsp-history-mcp:latest`.

Docker tab, Add Container, then set:

| Field | Value |
|---|---|
| Name | `hsp-history` |
| Repository | `ghcr.io/banana-sundae/hsp-history-mcp:latest` |
| Network Type | Bridge |
| Path | container `/config`, host `/mnt/user/appdata/hsp-history` |
| Port | container `8765`, host `8765` or any free port |
| Variable | `HSP_API_KEY`, blank until your subscription is approved |

Or use the template in `unraid/hsp-history.xml`, saved to `/boot/config/plugins/dockerMan/templates-user`.

Press Apply. The container's log shows a line like `Connector address: https://YOUR-DOMAIN/<secret>/mcp`.
Check: `http://UNRAID-IP:8765/health` should say `ok`.

## 2. Add a proxy host in Nginx Proxy Manager

A new subdomain, scheme `http`, your Unraid IP, port `8765`, with an SSL certificate and Force SSL, as for the Garmin one.

## 3. Add it to Claude

Settings, Connectors, add a custom connector. Use the address from the log with your own domain. No sign-in details are needed.

Treat the whole address like a password: anyone who has it can use your HSP allowance. To change it, delete
`mcp_token.txt` and restart the container.

## 4. When the HSP key arrives

Edit the container, paste the key into `HSP_API_KEY`, press Apply. If the HSP page on raildata.org.uk shows a different
address from the one at the top of `server.py`, add a variable `HSP_BASE_URL` with that address, leaving off `/serviceMetrics` or `/serviceDetails`.

## How it treats the API

- Nothing runs on a schedule. It calls HSP only for journeys it has not saved.
- One call at a time, with a pause between them, and longer waits when HSP is busy.
- A year of one weekday train is about 265 calls the first time, then none except for new days.
- It stops itself at 1,500 calls a day (`HSP_DAILY_LIMIT`).
- The cache is `hsp_cache.sqlite`. Keep it: HSP can drop old days (it deleted everything before June 2026), but saved ones stay.
