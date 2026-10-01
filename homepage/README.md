# Homepage

## Access
| Item | Value                    |
|------|--------------------------|
| URL  | http://YOUR_SERVER_IP:80 |
| Auth | None                     |
| Port | 80                       |

## What It Does
Service dashboard and link aggregator. Displays all running stack services as clickable tiles, reads service metadata via Docker socket, and shows health status. The homepage auto-discovers services via Docker labels — no manual config needed when adding new stacks.

## The Docker socket mount here is required, not incidental
`compose.yaml` mounts `/var/run/docker.sock`, and audit C3 (t_e059c85d) proposed
removing it. **It was kept.** The mount is what backs the label auto-discovery
above, not just the `my-docker` widget in `config/docker.yaml` (that widget is
indeed unreferenced — only `my-docker:` itself is defined, no layout asks for it).
Verified live on CT106 2026-10-01: `GET /api/services` returns every tile with
`"server":"my-docker"`, so homepage asks the daemon for each service. Without the
socket the dashboard renders nothing. See `docs/accepted-docker-sockets.md`.

## Key Config Files
- `_conf/homepage/` — all config YAML files (seeded from `stacks/homepage/` by `init.sh`)
  - `services.yaml` — service group definitions
  - `bookmarks.yaml` — quick links
  - `settings.yaml` — layout and appearance

## Usage Notes
- Service tiles show the URL, description, and icon from `homepage.*` Docker labels on each service
- Descriptions include default credentials for quick reference
- To add a new service: add `homepage.*` labels to its `compose.yaml` (no homepage restart needed)
- If a tile is missing, check that the service's `compose.yaml` has all required homepage labels
