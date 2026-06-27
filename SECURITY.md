# Security and privacy

## Do not publish

Never commit or attach any of the following:

- `.env`, `/etc/victron-solar-collector.env`, or `/etc/ecoflow/delta3max.env`
- Victron Bluetooth MAC addresses or Instant Readout keys
- EcoFlow API access keys, secret keys, MQTT certificates, or device serials
- InfluxDB tokens, Grafana passwords, database volumes, or runtime state files
- Exact home/site coordinates, Wi-Fi information, public IP addresses, or screenshots that expose them

## Reporting a vulnerability

Do not open a public issue for a security vulnerability. Use GitHub private reporting when available, or contact the maintainer through the repository profile with a minimal reproduction and no live credentials.

## Safety note

This is a monitoring and visualization stack. It does not replace a BMS, fuse, charge controller limits, manufacturer safety guidance, or human supervision of electrical equipment.
