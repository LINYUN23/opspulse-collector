#!/usr/bin/env python3
import psycopg2

env = {}
for line in open("/opt/opspulse/collector/.env"):
    line = line.strip()
    if line and "=" in line and not line.startswith("#"):
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip().strip(chr(39) + chr(34))

conn = psycopg2.connect(host=env["RDS_HOST"], port=env["RDS_PORT"],
                        dbname=env["RDS_DB"], user=env["RDS_USER"],
                        password=env["RDS_PASSWORD"], connect_timeout=15)
cur = conn.cursor()
cur.execute("SELECT count(*), max(date_value), max(updated_at) FROM ops_ads_stream_hourly")
print("ops_ads_stream_hourly:", cur.fetchone())
cur.execute("""SELECT date_value, count(*) FROM ops_ads_stream_hourly
               GROUP BY date_value ORDER BY date_value DESC LIMIT 10""")
for r in cur.fetchall():
    print(r)
conn.close()
