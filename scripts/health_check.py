#!/usr/bin/env python3
"""Hourly health check for the Safa bots Worker. Stdlib only, free."""
import json, sys, urllib.request
URL = "https://safaqatk-radar.safa-radar.workers.dev/health"
with urllib.request.urlopen(URL, timeout=30) as r:
    data = json.load(r)
print(json.dumps(data, ensure_ascii=False, indent=1))
ok = data.get("ok") and data.get("radarWebhookConfigured") and data.get("trackerWebhookConfigured")
sys.exit(0 if ok else 1)
