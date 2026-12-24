#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# 从 /root/verify_spapi.py 提取凭证写入 /opt/opspulse/collector/.env（不打印值）
import os
import re

src = open("/root/verify_spapi.py", encoding="utf-8").read()


def grab(name):
    m = re.search(r"^%s\s*=\s*\"([^\"]*)\"" % name, src, re.M)
    if not m:
        raise SystemExit("missing " + name)
    return m.group(1)


pairs = {
    "SP_REFRESH_TOKEN": grab("REFRESH_TOKEN"),
    "SP_CLIENT_ID": grab("LWA_CLIENT_ID"),
    "SP_CLIENT_SECRET": grab("LWA_SECRET"),
    "SP_AWS_ACCESS_KEY": grab("AWS_ACCESS_KEY"),
    "SP_AWS_SECRET_KEY": grab("AWS_SECRET_KEY"),
    "SP_ROLE_ARN": grab("ROLE_ARN"),
    "SP_AWS_REGION": "us-east-1",
}

env_path = "/opt/opspulse/collector/.env"
with open(env_path, "w", encoding="utf-8") as f:
    for k, v in pairs.items():
        f.write("%s=%s\n" % (k, v))
os.chmod(env_path, 0o600)
print("env written:", ", ".join(sorted(pairs)))
