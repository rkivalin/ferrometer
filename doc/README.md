# ferrometer documentation

ferrometer is a lightweight telemetry collector for a Linux host. It reads
the metrics of the host itself, from CPU and memory to disks, software RAID
and sensors, scrapes Prometheus endpoints, and sends the metrics to a
receiver over OTLP. It ships the systemd journal to Grafana Loki. It runs as
a sandboxed systemd service, in about 12 MB of memory.

- [Installing ferrometer](install.md): what it needs, getting it, a first
  configuration, seeing data arrive and building from source.
- [Configuration](configuration.md): every setting, the placeholders and
  the command line.
- [Metrics](metrics.md): the system collector and its metrics, scraping
  Prometheus endpoints, the metrics of ferrometer itself and sending over
  OTLP.
- [Logs](logs.md): the journal, labels and structured metadata, what Loki
  refuses, and the cursor.
- [Running in production](production.md): authentication, TLS, secrets,
  the sandboxed unit, memory, outages and ferrometer's own log.
- [Upgrading](upgrading.md): versions, upgrading a host and what each
  upgrade asks.
