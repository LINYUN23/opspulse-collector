#!/usr/bin/env python3
# 广告链路验证 2/2：GET /v2/profiles（不带 Scope 头），预期 401 = consent 未完成
import requests
env = {}
for line in open("/opt/opspulse/collector/.env"):
    if "=" in line and not line.startswith("#"):
        k, v = line.strip().split("=", 1); env[k] = v.strip().strip('"').strip("'")
tr = requests.post("https://api.amazon.com/auth/o2/token",
    data={"grant_type": "refresh_token", "refresh_token": env["AD_REFRESH_TOKEN"],
          "client_id": env["AD_CLIENT_ID"], "client_secret": env["AD_CLIENT_SECRET"]}, timeout=30)
print("TOKEN status:", tr.status_code)
tok = tr.json().get("access_token", "")
print("access_token prefix:", tok[:12])
p = requests.get("https://advertising-api.amazon.com/v2/profiles",
    headers={"Authorization": "Bearer " + tok,
             "Amazon-Advertising-API-ClientId": env["AD_CLIENT_ID"]}, timeout=30)
print("PROFILES status:", p.status_code)
print("PROFILES response headers:")
for h in ("x-amzn-errortype", "x-amzn-RequestId", "content-type"):
    if p.headers.get(h):
        print("  %s: %s" % (h, p.headers[h]))
print("PROFILES body:", p.text[:600])
