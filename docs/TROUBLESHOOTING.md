# Troubleshooting

## Grafana does not open

```bash
cd /opt/victron-ecoflow-grafana
sudo docker compose ps
curl -fsS http://127.0.0.1:9000/api/health
```

If Docker containers are not healthy:

```bash
sudo docker compose logs --tail=100 grafana influxdb
```

## Victron data is stale or missing

```bash
sudo systemctl status victron-solar-collector --no-pager
sudo journalctl -u victron-solar-collector -n 100 --no-pager
rfkill list bluetooth
```

Confirm the local environment file has the right MAC/key pairs, but never paste that output into a public issue.

## EcoFlow service will not start

The service intentionally waits until `/etc/ecoflow/delta3max.env` exists:

```bash
sudo ls -l /etc/ecoflow/delta3max.env
sudo journalctl -u ecoflow-cloud-collector -n 100 --no-pager
```

## Forecast has no useful estimate

Check `LATITUDE`, `LONGITUDE`, panel rating, and `PANEL_INSTALLED`. Production scoring remains suppressed when `PANEL_INSTALLED=false`.

## Generic verification

```bash
sudo /opt/victron-ecoflow-grafana/scripts/verify.sh
```
