# CobaltDB Docker Setup

This directory contains Docker configuration for running CobaltDB in containerized environments.

## Prerequisites

- Docker Desktop 20.10+ (Windows 11 recommended)
- Docker Compose v2.0+
- At least 4GB RAM allocated to Docker

## Quick Start

```bash
# Choose an admin password before first start.
export COBALTDB_ADMIN_PASSWORD='change-this-before-production'
export GRAFANA_ADMIN_PASSWORD='change-this-too'

# Build and start database plus monitoring
docker compose up -d

# View logs
docker compose logs -f cobaltdb

# Stop all services
docker compose down

# Stop and remove volumes (WARNING: deletes data)
docker compose down -v
```

## Services

| Service | Port | Description |
|---------|------|-------------|
| cobaltdb | 4200 | Wire protocol server |
| cobaltdb | 3307 | MySQL protocol server (connect with any MySQL client) |
| cobaltdb | 8420 | Health check / metrics API |
| prometheus | 9090 | Metrics collection |
| grafana | 3000 | Metrics visualization |

## Connecting with MySQL Clients

Once the container is running, connect with any MySQL client:

```bash
# MySQL CLI
mysql -h 127.0.0.1 -P 3307 -u admin -p

# Python
import mysql.connector
conn = mysql.connector.connect(host='127.0.0.1', port=3307, user='admin', password='...')

# Node.js
const mysql = require('mysql2');
const conn = mysql.createConnection({ host: '127.0.0.1', port: 3307, user: 'admin', password: '...' });
```

## Windows-Specific Notes

### File Sharing
Ensure Docker Desktop has file sharing enabled for:
- Your project directory
- The drive containing your project

### TLS/SSL Certificates
To enable TLS, create a `certs` directory and add your certificate files:
```bash
mkdir certs
cp server.crt certs/
cp server.key certs/
```

Then update `docker-compose.yml` to mount the certs:
```yaml
volumes:
  - ./certs:/etc/cobaltdb/certs:ro
```

### Line Endings
If you get "exec format" errors, the scripts may have Windows line endings. Convert them:
```bash
docker run --rm -v "${PWD}:/code" alpine sh -c "cd /code && sed -i 's/\\r$//' Dockerfile"
```

### WSL2 Backend (Recommended)
For best performance on Windows 11:
1. Open Docker Desktop Settings
2. General → Use the WSL 2 based engine
3. Resources → WSL Integration → Enable integration with your distro

## Volumes

| Volume | Location | Purpose |
|--------|----------|---------|
| cobaltdb_data | /data/cobaltdb | Database files |
| prometheus_data | /prometheus | Metrics data |
| grafana_data | /var/lib/grafana | Dashboards & settings |
| cobaltdb_backups | /backups | Scheduled backups |

## Backups

The server takes scheduled **hot backups** itself: `COBALTDB_BACKUP_DIR`
(`-backup-dir`) enables them, every `COBALTDB_BACKUP_INTERVAL` (default
`24h`), keeping the newest `COBALTDB_BACKUP_KEEP` (default 7). Each backup
is taken through the hot-backup protocol (checkpoint, flushes paused while
the file is copied), so it is consistent and restorable. Both compose files
write them to the `cobaltdb_backups` volume.

Do not copy the live data volume instead (with `tar`, `cp` or a sidecar):
the data file, its WAL and its rollback journal change independently, so a
copy taken while the server runs is not consistent. The former
`Dockerfile.backup` sidecar did exactly that and has been removed.

```bash
# List backups (backup_<id>.db files plus metadata.json)
docker compose exec cobaltdb ls -la /backups

# Copy them off the host volume
docker run --rm -v cobaltdb_backups:/backups -v "$PWD:/out" alpine \
  tar czf /out/cobaltdb-backups.tgz -C /backups .
```

## Image user and volumes

The image runs as UID/GID 1000 (`cobaltdb`) from the start; there is no root
entrypoint, so it works under `cap_drop: ALL` and `read_only: true`. A named
volume inherits the ownership of `/data/cobaltdb` on first mount. A bind-mounted
data directory must be owned by 1000:1000, and TLS files must be readable by
that user (they may be mounted read-only).

## Monitoring

- **Prometheus**: http://localhost:9090
- **Grafana**: http://localhost:3000 (`admin` / `$GRAFANA_ADMIN_PASSWORD`)
- **CobaltDB Metrics**: http://localhost:8420/metrics/prometheus (requires
  `Authorization: Bearer $COBALTDB_ADMIN_TOKEN` from non-loopback clients)

Prometheus authenticates with the same admin token, read from a file that is
not committed:

```bash
export COBALTDB_ADMIN_TOKEN="$(openssl rand -hex 32)"
printf '%s' "$COBALTDB_ADMIN_TOKEN" > monitoring/cobaltdb-admin-token
chmod 600 monitoring/cobaltdb-admin-token
docker compose up -d
```

## Troubleshooting

### Port already in use
Change ports in `docker-compose.yml`:
```yaml
ports:
  - "4201:4200"  # Use 4201 instead of 4200
```

### Permission denied on volumes
On Windows, Docker handles permissions automatically. On Linux/Mac:
```bash
sudo chown -R 1000:1000 <host directory you bind-mount>
```

### Build fails on Windows
Try building with no cache:
```bash
docker compose build --no-cache
docker compose up -d
```

## Production Deployment

For production environments:

Use the production compose file instead of the development compose file:

```bash
export COBALTDB_ADMIN_PASSWORD='use-a-long-random-secret'
export COBALTDB_CERTS_DIR="$PWD/certs"
docker compose -f docker-compose.prod.yml up -d --build
```

`docker-compose.prod.yml` enables TLS, disables cleartext authentication, disables the MySQL listener, binds health checks to localhost, and applies container hardening options (`read_only`, `cap_drop`, `no-new-privileges`, and resource limits). The default `docker-compose.yml` is intended for local development and demos.

1. **Set explicit credentials**:
   ```bash
   export COBALTDB_ADMIN_PASSWORD='use-a-long-random-secret'
   export GRAFANA_ADMIN_PASSWORD='use-another-long-random-secret'
   export COBALTDB_CERTS_DIR="$PWD/certs"
   ```

2. **Enable TLS**:
   ```yaml
   environment:
     - COBALTDB_TLS_ENABLED=true
     - COBALTDB_TLS_CERT_FILE=/etc/cobaltdb/certs/server.crt
     - COBALTDB_TLS_KEY_FILE=/etc/cobaltdb/certs/server.key
     - COBALTDB_ALLOW_CLEARTEXT_AUTH=false
     - COBALTDB_MYSQL_ENABLED=false
   volumes:
     - ./certs:/etc/cobaltdb/certs
   ```

   The default compose file sets `COBALTDB_ALLOW_CLEARTEXT_AUTH=true` for local development because it exposes both wire and MySQL ports without TLS; it publishes those ports on the host's loopback interface only. Do not use that development override for production. With TLS enabled the MySQL listener uses the same certificate and requires TLS from every MySQL client (`--ssl-mode=REQUIRED` / `tls=true` in drivers); a plaintext client is refused unless `COBALTDB_ALLOW_CLEARTEXT_AUTH=true`. To expose MySQL in production, set `COBALTDB_MYSQL_ENABLED=true` with TLS enabled and publish port 3307. Without TLS enabled the MySQL listener still offers optional TLS with a self-signed certificate kept in the data directory (`-mysql-auto-tls`, on by default).

3. **Use external volumes**:
   ```yaml
   volumes:
     cobaltdb_data:
       driver: local
       driver_opts:
         type: none
         o: bind
         device: /mnt/cobaltdb_data
   ```

4. **Resource limits**:
   ```yaml
   deploy:
     resources:
       limits:
         cpus: '2'
         memory: 4G
   ```

   Under a cgroup memory limit the server sets its Go soft memory limit to 90% of that limit unless `-memory-limit` (or `[server] memory_limit`, or `GOMEMLIMIT`) sets one.

## Environment Variables

### CobaltDB
| Variable | Default | Description |
|----------|---------|-------------|
| COBALTDB_DATA_DIR | /data/cobaltdb | Database storage path |
| COBALTDB_ADDR | :4200 | Wire protocol listen address |
| COBALTDB_MYSQL_ADDR | :3307 | MySQL protocol listen address |
| COBALTDB_MYSQL_ENABLED | true | Enable MySQL protocol listener |
| COBALTDB_HEALTH_ADDR | :8420 | Health and metrics listen address |
| COBALTDB_ADMIN_USER | admin | Initial admin username |
| COBALTDB_ADMIN_PASSWORD | required by compose | Initial admin password |
| COBALTDB_AUTH_ENABLED | true | Enable wire and MySQL authentication |
| COBALTDB_TLS_ENABLED | false | Enable TLS on the wire and MySQL protocols |
| COBALTDB_TLS_CERT_FILE | - | TLS certificate path |
| COBALTDB_TLS_KEY_FILE | - | TLS private key path |
| COBALTDB_TLS_GEN_CERT | false | Generate a self-signed TLS certificate |
| COBALTDB_ALLOW_CLEARTEXT_AUTH | false | Explicitly allow authenticated non-loopback listeners without encrypted transport |
| COBALTDB_CACHE_SIZE | 1024 (set by the image's `-cache 1024`; the server's own default is 32768) | Buffer pool size in 4 KiB pages, not bytes. Tables and indexes are disk-paged, so this bounds the memory their pages take; raise it for real workloads (32768 = 128 MiB) |
| COBALTDB_REMOTE_METRICS_ENABLED | false | Allow Prometheus metrics scraping from non-loopback clients |

### Grafana
| Variable | Default | Description |
|----------|---------|-------------|
| GRAFANA_ADMIN_PASSWORD | required by compose | Grafana `admin` password |

### Backup
| Variable | Default | Description |
|----------|---------|-------------|
| COBALTDB_BACKUP_DIR | unset (no scheduled backups) | Directory for scheduled hot backups |
| COBALTDB_BACKUP_INTERVAL | 24h | Interval between backups (Go duration, at least 1m) |
| COBALTDB_BACKUP_KEEP | 7 | Number of backups to keep |

## Building Individual Images

```bash
# Main server
docker build -t cobaltdb:latest .

# Run development server
docker run -d -p 4200:4200 -v cobaltdb_data:/data/cobaltdb \
  -e COBALTDB_ADMIN_PASSWORD='change-this-before-production' \
  -e COBALTDB_ALLOW_CLEARTEXT_AUTH=true \
  cobaltdb:latest
```
