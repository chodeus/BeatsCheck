# Installation

## Docker Compose (recommended)

A complete [`compose.yaml`](../compose.yaml) is included in the repository:

```bash
# Copy the compose file into its own folder
mkdir -p /path/to/beatscheck
cp compose.yaml /path/to/beatscheck/
cd /path/to/beatscheck
# Edit paths and settings in compose.yaml, then:
docker compose up -d
```

## Docker run

```bash
# Scan once in report mode; the container then stays idle (Ctrl+C stops and removes it)
docker run --rm \
  -v /path/to/music:/data:ro \
  -v /path/to/config:/config \
  -e MODE=report \
  -e WORKERS=6 \
  --cpus=2 \
  ghcr.io/chodeus/beatscheck:latest

# Daemon mode (weekly scans, stays running)
docker run -d --restart unless-stopped \
  --name beatscheck \
  -v /path/to/music:/data:ro \
  -v /path/to/config:/config \
  -e MODE=report \
  -e RUN_INTERVAL=168 \
  -e WORKERS=6 \
  ghcr.io/chodeus/beatscheck:latest

# Interactive delete needs the music mounted read-write: recreate the
# daemon above with -v /path/to/music:/data (no :ro), then run
docker exec -it beatscheck delete

# Trigger a rescan
docker exec beatscheck rescan
```

## Unraid

### Install the template

```bash
docker pull ghcr.io/chodeus/beatscheck:latest

wget -O /boot/config/plugins/dockerMan/templates-user/my-BeatsCheck.xml \
  https://raw.githubusercontent.com/chodeus/BeatsCheck/main/beats-check.xml
```

### Add the container

1. Go to **Docker** tab in Unraid web UI
2. Click **Add Container**
3. Select **BeatsCheck** from the template dropdown
4. Verify paths match your setup:
   - **Data**: `/mnt/user/data` (or your music directory)
   - **Config**: `/mnt/user/appdata/beatscheck`
5. Check the paths, and PUID, PGID, UMASK and timezone under the advanced view. Set workers, Lidarr and the other options in `/config/beatscheck.conf` or the WebUI after the first start
6. Click **Apply** — the container starts idle in setup mode
7. Open the container console and type `rescan report` to start scanning

On Unraid the container is named `BeatsCheck`, so host commands use that name: `docker exec -it BeatsCheck delete`.

### Notifications (optional)

Use a **User Scripts** wrapper to get notified after scans:

```bash
#!/bin/bash
LOG_DIR="/mnt/user/appdata/beatscheck"

if [ -f "$LOG_DIR/summary.json" ]; then
    CHECKED=$(jq -r '.files_checked' "$LOG_DIR/summary.json")
    CORRUPT=$(jq -r '.corrupted' "$LOG_DIR/summary.json")
    DURATION=$(jq -r '.duration' "$LOG_DIR/summary.json")
    SIZE=$(jq -r '.library_size_human' "$LOG_DIR/summary.json")

    if [ "$CORRUPT" -gt 0 ]; then
        /usr/local/emhttp/webGui/scripts/notify \
            -i warning -s "BeatsCheck" \
            -d "Scan complete: $CHECKED files ($SIZE), $CORRUPT corrupt found ($DURATION)"
    else
        /usr/local/emhttp/webGui/scripts/notify \
            -i normal -s "BeatsCheck" \
            -d "Scan complete: $CHECKED files ($SIZE), no corruption ($DURATION)"
    fi
fi
```

## Without Docker

Requires Python 3.9+ and ffmpeg installed. The Docker image bundles a fully static FFmpeg from [chodeus/ffmpeg-static](https://github.com/chodeus/ffmpeg-static) (kept current via Renovate); outside Docker you provide your own ffmpeg.

```bash
MODE=report WORKERS=6 python3 app/main.py /path/to/music /path/to/quarantine /path/to/config/beats_check.log
```

The third argument is the log file path. All state files (`processed.txt`, `corrupt.txt`, etc.) are written to the same directory as the log file. Unix-only (requires `fcntl`).

## Image tags

| Tag | What you get |
|-----|--------------|
| `latest` | The `main` branch: the newest release, built again with the same BeatsCheck version when its base image or its system packages have updates. A security fix can reach it between releases. Everything else comes from `nightly` when a release is made: the changes first, then the new version number. |
| `X.Y.Z`, such as `1.5.9` | That release only. It gets no automatic updates: what `latest` gets after the release does not reach it. |
| `X.Y`, such as `1.5` | The newest release of that minor version. Like `X.Y.Z`, it gets no automatic updates between releases. |
| `main` | The same image as `latest`. |
| `nightly` | Every change merged to the `nightly` branch, as soon as it is merged and before it is released. For testing what the next release brings. It shows the version number of the release that it is built on. |

## Updating

Pull the new image, then recreate the container. A plain restart keeps running the old image.

```bash
# Docker Compose, from the folder that holds your compose.yaml
docker compose pull
docker compose up -d

# docker run: pull, remove the container, then start it again with the same options
docker pull ghcr.io/chodeus/beatscheck:latest
docker rm -f beatscheck
```

On Unraid, click **Check for Updates** on the Docker tab, then **apply update** on the BeatsCheck container.
