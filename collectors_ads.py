#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 广告表现采集器（Advertising API，SP/SD/SB 全广告类型）

认证：
- refresh_token 换 advertising access_token（grant_type=refresh_token，不带 scope），缓存 55 分钟
- 请求头：Authorization: Bearer、Amazon-Advertising-API-ClientId；
  profiles 之外的请求再带 Amazon-Advertising-API-Scope=<profileId>

刷新节奏：
- auto 模式：每次拉 UTC 当天 + 最近 3 天（共 4 个 UTC 报告日），覆盖延迟归因与数据微调
- backfill 模式：python3 collectors_ads.py backfill <YYYY-MM-DD> <YYYY-MM-DD>

按 ad_channels.REPORT_SPECS 遍历 SP/SD/SB 全部报表，落盘记录带 ad_channel。
profile 列表从 STREAM_PROFILE_ID 读取，支持逗号分隔。

401（profiles）= 应用未完成 LwA consent：打印 CONSENT_REQUIRED 并退出 0，不中断 crontab。
"""
import datetime
import gzip
import json
import os
import re
import sys
import time

import requests
from requests.adapters import HTTPAdapter

try:
    from urllib3.util.retry import Retry
except ImportError:  # 老版本 urllib3 兜底
    from requests.packages.urllib3.util.retry import Retry

import ad_channels

BASE = "https://advertising-api.amazon.com"
TOKEN_URL = "https://api.amazon.com/auth/o2/token"
DATA_ROOT = "/opt/opspulse/data"
ENV_PATH = "/opt/opspulse/collector/.env"

ROLLING_DAYS = 3
_CREATE_CT = "application/vnd.createasyncreportrequest.v3+json"


# ---------------------------------------------------------------- Session / 环境

def _build_session():
    s = requests.Session()
    retry = Retry(connect=3, read=2, backoff_factor=1,
                  status_forcelist=(), allowed_methods=frozenset())
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.mount("http://", HTTPAdapter(max_retries=retry))
    return s


SESSION = _build_session()
_TOKEN = {"value": None, "expires_at": 0}
_ENV = {}


def load_env():
    env = {}
    with open(ENV_PATH, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def get_token():
    """缓存 55 分钟；过期前用 refresh_token 重换（不带 scope）"""
    now = time.time()
    if _TOKEN["value"] and now < _TOKEN["expires_at"] - 60:
        return _TOKEN["value"]
    r = SESSION.post(
        TOKEN_URL,
        data={
            "grant_type": "refresh_token",
            "refresh_token": _ENV["OPS_LWA_REFRESH_TOKEN"],
            "client_id": _ENV["OPS_LWA_CLIENT_ID"],
            "client_secret": _ENV["OPS_LWA_CLIENT_SECRET"],
        },
        timeout=30,
    )
    if r.status_code != 200:
        raise RuntimeError("LWA token HTTP %s: %s" % (r.status_code, r.text[:300]))
    data = r.json()
    _TOKEN["value"] = data["access_token"]
    _TOKEN["expires_at"] = now + int(data.get("expires_in", 3600))
    return _TOKEN["value"]


# ---------------------------------------------------------------- 请求封装

def ads_request(method, path, body=None, profile_id=None, content_type=None, accept=None):
    """带退避重试；429/5xx 按 Retry-After 指数退避，最多 5 次"""
    token = get_token()
    headers = {
        "Authorization": "Bearer " + token,
        "Amazon-Advertising-API-ClientId": _ENV["OPS_LWA_CLIENT_ID"],
    }
    if content_type:
        headers["Content-Type"] = content_type
    if accept:
        headers["Accept"] = accept
    if profile_id is not None:
        headers["Amazon-Advertising-API-Scope"] = str(profile_id)

    url = path if path.startswith("http") else BASE + path
    attempt = 0
    while True:
        resp = SESSION.request(method, url, headers=headers,
                               json=body if body is not None else None, timeout=60)
        if resp.status_code in (429, 500, 502, 503, 504) and attempt < 5:
            ra = resp.headers.get("Retry-After")
            if ra and ra.strip().isdigit():
                wait = float(ra)
            else:
                wait = min(2 ** attempt * 2, 60)
            attempt += 1
            time.sleep(wait)
            continue
        return resp


# ---------------------------------------------------------------- 落盘 / 数值

def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(api, records):
    if not records:
        return None, 0
    d = os.path.join(DATA_ROOT, api, _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return path, len(records)


def _f(v):
    try:
        if v in (None, "", "None"):
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def _i(v):
    n = _f(v)
    return int(n) if n is not None else None


def _ratio(num, den):
    n, d = _f(num), _f(den)
    if n is None or d is None or d == 0:
        return None
    return round(n / d, 6)


# ---------------------------------------------------------------- profiles / SP 实体

def pull_profiles():
    r = ads_request("GET", "/v2/profiles")
    if r.status_code == 401:
        raise ConsentRequired(r.text[:300])
    if r.status_code != 200:
        raise RuntimeError("profiles HTTP %s: %s" % (r.status_code, r.text[:300]))
    data = r.json()
    return data if isinstance(data, list) else (data.get("profiles") or [])


def pull_campaigns(profile_id):
    """SP POST /sp/campaigns/list（v3，nextToken 翻页）；entities 采集器复用"""
    out, next_token = [], None
    while True:
        body = {"maxResults": 100}
        if next_token:
            body["nextToken"] = next_token
        r = ads_request("POST", "/sp/campaigns/list", body=body,
                        profile_id=profile_id,
                        content_type="application/vnd.spcampaign.v3+json",
                        accept="application/vnd.spcampaign.v3+json")
        if r.status_code != 200:
            raise RuntimeError("campaigns/list HTTP %s: %s" % (r.status_code, r.text[:300]))
        d = r.json()
        out.extend(d.get("campaigns") or [])
        next_token = d.get("nextToken")
        if not next_token:
            break
        time.sleep(1)
    return out


class ConsentRequired(Exception):
    """GET /v2/profiles 返回 401：广告应用尚未获得账户授权"""


# ---------------------------------------------------------------- 报表创建 / 轮询

def create_report_rid(channel, spec, date_str, profile_id):
    """创建报表；425 幂等冲突时复用已存在 reportId。返回 (rid, reused)"""
    run_ts = time.strftime("%Y%m%d%H%M%S", time.gmtime())
    payload = {
        "name": "opspulse-%s-%s-%s-%s" % (channel, spec["report_type_id"],
                                          date_str.replace("-", ""), run_ts),
        "startDate": date_str,
        "endDate": date_str,
        "configuration": {
            "adProduct": ad_channels.AD_PRODUCT[channel],
            "groupBy": [spec["group_by"]],
            "columns": spec["columns"],
            "reportTypeId": spec["report_type_id"],
            "timeUnit": "DAILY",
            "format": "GZIP_JSON",
        },
    }
    r = ads_request("POST", "/reporting/reports", body=payload, profile_id=profile_id,
                    content_type=_CREATE_CT, accept=_CREATE_CT)
    if r.status_code == 425:
        m = re.search(r"duplicate of\s*:?\s*([0-9a-fA-F-]{36})", r.text)
        if m:
            return m.group(1), True
        raise RuntimeError("425 但无法解析重复报表 ID: %s" % r.text[:300])
    if r.status_code not in (200, 202):
        raise RuntimeError("create report HTTP %s: %s" % (r.status_code, r.text[:300]))
    rid = r.json().get("reportId")
    if not rid:
        raise RuntimeError("create report 未返回 reportId: %s" % r.text[:300])
    return rid, False


def fetch_report_rows(rid, profile_id):
    """状态查询；COMPLETED 下载返回行列表，PENDING 返回 None，失败返回状态字符串"""
    pr = ads_request("GET", "/reporting/reports/%s" % rid, profile_id=profile_id)
    if pr.status_code != 200:
        return None
    d = pr.json()
    status = d.get("status") or d.get("processingStatus")
    if status in ("FAILED", "CANCELLED"):
        return status
    if status != "COMPLETED":
        return None
    url = d.get("location") or d.get("fileLocation") or d.get("downloadUrl") or d.get("url")
    if not url:
        return "NO_URL"
    dr = SESSION.get(url, timeout=120)
    if dr.status_code != 200:
        return "DOWNLOAD_HTTP_%s" % dr.status_code
    raw = dr.content
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    obj = json.loads(raw.decode("utf-8"))
    if isinstance(obj, dict):
        return obj.get("reportData") or obj.get("rows") or []
    return obj


# ---------------------------------------------------------------- 行组装

def _pick(row, *keys):
    """返回第一个非空（None/''）字段值。"""
    for k in keys:
        v = row.get(k)
        if v not in (None, ""):
            return v
    return None


def build_row(channel, spec, row, profile_id):
    """通用行组装：跨广告类型用候选键提取字段，带 ad_channel。"""
    cost = _f(row.get("cost"))
    impressions, clicks = _i(row.get("impressions")), _i(row.get("clicks"))
    orders = _i(_pick(row, "purchases14d", "purchases7d", "purchases1d", "purchases"))
    sales = _f(_pick(row, "sales14d", "sales7d", "sales1d", "sales"))
    units = _i(_pick(row, "unitsSoldClicks14d", "unitsSoldClicks7d",
                     "unitsSoldClicks1d", "unitsSold"))
    target_id = _pick(row, "targetId", "targetingId", "keywordId")
    return {
        "ad_channel": channel,
        "report_date": row.get("date"),
        "profile_id": profile_id,
        "campaign_id": str(row.get("campaignId") or ""),
        "campaign_name": row.get("campaignName"),
        "campaign_state": _pick(row, "campaignStatus", "adStatus"),
        "ad_group_id": str(row.get("adGroupId") or "") or None,
        "ad_group_name": row.get("adGroupName"),
        "target_id": str(target_id) if target_id not in (None, "") else None,
        "keyword": _pick(row, "keyword", "keywordText", "targetingText"),
        "match_type": row.get("matchType"),
        "sku": _pick(row, "advertisedSku", "promotedSku"),
        "asin": _pick(row, "advertisedAsin", "promotedAsin"),
        "search_term": row.get("searchTerm"),
        "placement": _pick(row, "placementClassification", "placement"),
        "impressions": impressions,
        "clicks": clicks,
        "spend": cost,
        "orders": orders,
        "sales": sales,
        "units": units,
        "ctr": _ratio(clicks, impressions),
        "cpc": _ratio(cost, clicks),
        "raw": row,
    }


# ---------------------------------------------------------------- 单 channel 报表

def run_channel_reports(channel, date_strs, profile_id):
    """批量创建该 channel 全部日期×报表 → 统一轮询 → 按 api 落盘"""
    specs = ad_channels.REPORT_SPECS[channel]
    jobs = {}
    for ds in date_strs:
        for spec in specs:
            try:
                rid, reused = create_report_rid(channel, spec, ds, profile_id)
                jobs[rid] = {"ds": ds, "spec": spec}
                print("[%s] %s %s %s" % ("REUSE" if reused else "CREATE",
                                         channel, spec["api"], ds))
            except Exception as e:
                print("[WARN] 创建失败 %s %s %s: %s"
                      % (channel, spec["report_type_id"], ds, e))
            time.sleep(0.5)

    raw_bucket, failed = {}, []
    pending = set(jobs)
    for round_no in range(1, 361):
        if not pending:
            break
        time.sleep(15)
        for rid in list(pending):
            res = fetch_report_rows(rid, profile_id)
            if res is None:
                continue
            job = jobs[rid]
            if isinstance(res, list):
                raw_bucket.setdefault((job["ds"], job["spec"]["api"]), []).extend(res)
                pending.remove(rid)
                print("[DONE] %s %s rows=%d round=%d"
                      % (channel, job["spec"]["api"], len(res), round_no))
            else:
                failed.append((rid, job, res))
                pending.remove(rid)
                print("[FAIL] %s %s" % (rid, res))

    # 按 api 聚合落盘
    api_set = sorted({s["api"] for s in specs})
    for ds in date_strs:
        for api in api_set:
            raws = raw_bucket.get((ds, api), [])
            spec = next(s for s in specs if s["api"] == api)
            recs = [x for x in (build_row(channel, spec, r, profile_id) for r in raws) if x]
            p, n = _append(api, recs)
            print("[OK] %s %s %s rows=%d" % (channel, api, ds, n))

    if pending:
        print("[TIMEOUT] %d 个报表未完成" % len(pending))
    print("[SUMMARY] %s failed=%d timeout=%d" % (channel, len(failed), len(pending)))


# ---------------------------------------------------------------- 日期规划

def plan_dates(mode):
    if mode == "backfill":
        if len(sys.argv) < 4:
            print("[ERROR] backfill 需要起止日期：backfill 2026-11-20 2026-11-25")
            return None
        try:
            start = datetime.date.fromisoformat(sys.argv[2])
            end = datetime.date.fromisoformat(sys.argv[3])
        except ValueError:
            print("[ERROR] 日期格式应为 YYYY-MM-DD")
            return None
        if end < start:
            print("[ERROR] 结束日期早于起始日期")
            return None
        return [start + datetime.timedelta(days=n)
                for n in range((end - start).days + 1)]

    today = datetime.datetime.now(datetime.timezone.utc).date()
    return [today - datetime.timedelta(days=d) for d in range(ROLLING_DAYS + 1)]


# ---------------------------------------------------------------- 主入口

def load_profiles():
    raw = load_env().get("STREAM_PROFILE_ID", "")
    return [x.strip() for x in str(raw).split(",") if x.strip()]


def run():
    global _ENV
    _ENV = load_env()
    for key in ("OPS_LWA_CLIENT_ID", "OPS_LWA_CLIENT_SECRET", "OPS_LWA_REFRESH_TOKEN"):
        if not _ENV.get(key):
            print("[ERROR] .env 缺少 %s" % key)
            return 1

    mode = sys.argv[1] if len(sys.argv) > 1 else "auto"
    if mode not in ("auto", "backfill"):
        print("[ERROR] 未知模式 %s（支持 auto / backfill）" % mode)
        return 1

    dates = plan_dates(mode)
    if not dates:
        return 1
    date_strs = [d.strftime("%Y-%m-%d") for d in dates]
    print("[INFO] mode=%s dates=%s" % (mode, ",".join(date_strs)))

    # profiles：401 = consent 未完成 → 退出 0
    try:
        profiles = pull_profiles()
    except ConsentRequired as e:
        print("CONSENT_REQUIRED: 广告应用尚未授权（401）：%s" % e)
        return 0
    if not profiles:
        print("CONSENT_OK: 已授权但无广告账户，本次不落数据")
        return 0

    p, n = _append("ads_profiles", [{
        "profile_id": x.get("profileId"),
        "country_code": x.get("countryCode"),
        "currency_code": x.get("currencyCode"),
        "timezone": x.get("timezone"),
        "raw": x,
    } for x in profiles])
    print("[OK] profiles: %d -> %s" % (n, p))

    for profile_id in load_profiles():
        for channel in ad_channels.ALL_CHANNELS:
            try:
                print("[INFO] === profile %s channel %s ===" % (profile_id, channel))
                run_channel_reports(channel, date_strs, profile_id)
            except Exception as e:
                print("[WARN] profile %s channel %s 失败跳过: %s"
                      % (profile_id, channel, e))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(run())
    except Exception:
        import traceback
        traceback.print_exc()
        sys.exit(0)  # 采集层异常不中断 crontab
