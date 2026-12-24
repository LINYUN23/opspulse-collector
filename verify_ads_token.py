#!/usr/bin/env python3
# 广告链路验证 1/2：refresh_token 换 advertising access_token（不带 scope）
import json, requests
env = {}
for line in open("/opt/opspulse/collector/.env"):
    if "=" in line and not line.startswith("#"):
        k, v = line.strip().split("=", 1); env[k] = v.strip().strip('"').strip("'")
r = requests.post("https://api.amazon.com/auth/o2/token",
    data={"grant_type": "refresh_token", "refresh_token": env["AD_REFRESH_TOKEN"],
          "client_id": env["AD_CLIENT_ID"], "client_secret": env["AD_CLIENT_SECRET"]}, timeout=30)
print("TOKEN status:", r.status_code)
t = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
print("access_token prefix:", (t.get("access_token") or "")[:12], "expires_in:", t.get("expires_in"))
if r.status_code != 200:
    print("body:", r.text[:300])
