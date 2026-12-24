#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
RankPulse 广告自动执行器
轮询 amazontracker 库 sp_auto_exec_queue（status=pending），调 Ads API v3 写端点执行，
回写 status/attempt/api_summary/executed_at。复用 collectors_ads 的认证与请求封装。

SP v3 写请求统一为包装体 {<list_key>:[...]}，响应 {<list_key>:{success:[...],error:[...]}}。
action_type 与 payload：
  campaign_budget  {campaignId, amount}                -> PUT /sp/campaigns
  campaign_status  {campaignId, state}                 -> PUT /sp/campaigns
  adgroup_bid      {adGroupId, bid}                    -> PUT /sp/adGroups
  keyword_bid      {keywordId, bid}                    -> PUT /sp/keywords
  target_bid       {targetId, bid}                     -> PUT /sp/targets
  target_status    {targetId, state}                   -> PUT /sp/targets
  theme_bid        {targetId, bid}                     -> POST /adsApi/v1/update/targets
                                     （AUTO 的 THEME 定向，统一 API；不可用旧端点/PUT）
  negate_keyword   {campaignId?, adGroupId?, keywordText, matchType}
                                                       -> POST /sp/negativeKeywords
  negate_target    {campaignId?, adGroupId?, expressionType, expression[]}
                                                       -> POST /sp/negativeTargets
  create_skag      {name, budget, bid, keywordText, asin}
                       POST /sp/campaigns -> /sp/adGroups -> /sp/productAds -> /sp/keywords
  create_auto      {name, budget, bid, asin, sku}
                       POST /sp/campaigns(AUTO) -> /sp/adGroups -> /sp/productAds
SD v2 / SB 老端点仍为裸数组 + responses 响应，走 _api/_check。

EXEC_DRY_RUN=1：只打印不请求（部署验证用）。
"""
import datetime
import json
import os
import sys
import time
import traceback
from zoneinfo import ZoneInfo

import psycopg2
import psycopg2.extras

import collectors_ads as cads

ENV_PATH = "/opt/opspulse/collector/.env"
CT = {
    "campaign": "application/vnd.spcampaign.v3+json",
    "adgroup": "application/vnd.spadGroup.v3+json",
    "target": "application/vnd.sptargetingClause.v3+json",
    "negkw": "application/vnd.spnegativeKeyword.v3+json",
    "negtarget": "application/vnd.spnegativeTargetingClause.v3+json",
    "keyword": "application/vnd.spkeyword.v3+json",
    "productad": "application/vnd.spproductAd.v3+json",
}
CT_SB = {
    "campaign": "application/vnd.sbcampaignresource.v4+json",
    "adgroup": "application/vnd.sbadgroupresource.v4+json",
}
MAX_ATTEMPT = 3
DRY_RUN = os.environ.get("EXEC_DRY_RUN") == "1"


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


# 当前执行记录的广告 profile（main 循环每条记录写入；executor 单线程顺序处理）
_CTX_PROFILE = None


def _api(method, path, body, ct, accept=None):
    """统一走广告 LWA 认证（collectors_ads.ads_request，旧应用 OPS_LWA 通道）：
    Bearer access_token + Amazon-Advertising-API-Scope，主机 advertising-api。
    返回 (status, text)。429/5xx 由 ads_request 内部退避。"""
    r = cads.ads_request(method, path, body=body, profile_id=_CTX_PROFILE,
                         content_type=ct, accept=accept or ct)
    return r.status_code, r.text


def _check(status, text, what):
    """SP-API 写端点：200/202/207 视为成功；207 逐项检查 code"""
    if status not in (200, 202, 207):
        raise RuntimeError("%s HTTP %s: %s" % (what, status, text[:300]))
    try:
        d = json.loads(text)
    except Exception:
        return
    # 批量响应：responses 里每项 code 非 SUCCESS 则失败
    items = d.get("responses")
    if isinstance(items, list):
        bad = [x for x in items if str(x.get("code", "")).upper() not in ("SUCCESS", "")]
        if bad:
            raise RuntimeError("%s 部分失败: %s" % (what, json.dumps(bad, ensure_ascii=False)[:500]))
    else:
        code = str(d.get("code", "SUCCESS")).upper()
        if code not in ("SUCCESS", ""):
            raise RuntimeError("%s code=%s: %s" % (what, code, text[:300]))


# SP v3 资源 -> 请求/响应包装键（与 ad_channels.ENTITY_SPECS 的 list_key 一致）
WRAP_KEY = {
    "campaign": "campaigns",
    "adgroup": "adGroups",
    "keyword": "keywords",
    "target": "targets",
    "productad": "productAds",
    "negkw": "negativeKeywords",
    "negtarget": "negativeTargets",
}


def _v3_write(resource, method, path, items):
    """SP v3 写：请求体 {<wrap>:[items]}，响应 {<wrap>:{success:[...],error:[...]}}。
    返回 success 列表；非 2xx 或 error 非空则抛异常。"""
    key = WRAP_KEY[resource]
    status, text = _api(method, path, {key: items}, CT[resource])
    if status not in (200, 202, 207):
        raise RuntimeError("%s HTTP %s: %s" % (resource, status, text[:300]))
    block = json.loads(text).get(key) or {}
    errors = block.get("error") or []
    if errors:
        raise RuntimeError("%s 部分失败: %s" % (
            resource, json.dumps(errors, ensure_ascii=False)[:400]))
    return block.get("success") or []


def exec_action(profile_id, action_type, payload, cur=None, owner=None, store=None):
    if action_type == "campaign_budget":
        _v3_write("campaign", "PUT", "/sp/campaigns",
                  [{"campaignId": payload["campaignId"],
                    "budget": {"budget": float(payload["amount"]), "budgetType": "DAILY"}}])
        return "campaign %s budget -> %s" % (payload["campaignId"], payload["amount"])

    if action_type == "campaign_status":
        _v3_write("campaign", "PUT", "/sp/campaigns",
                  [{"campaignId": payload["campaignId"], "state": payload["state"]}])
        return "campaign %s state -> %s" % (payload["campaignId"], payload["state"])

    if action_type == "adgroup_bid":
        _v3_write("adgroup", "PUT", "/sp/adGroups",
                  [{"adGroupId": payload["adGroupId"], "defaultBid": float(payload["bid"])}])
        return "adGroup %s bid -> %s" % (payload["adGroupId"], payload["bid"])

    if action_type == "keyword_bid":
        _v3_write("keyword", "PUT", "/sp/keywords",
                  [{"keywordId": payload["keywordId"], "bid": float(payload["bid"])}])
        return "keyword %s bid -> %s" % (payload["keywordId"], payload["bid"])

    if action_type == "target_bid":
        _v3_write("target", "PUT", "/sp/targets",
                  [{"targetId": payload["targetId"], "bid": float(payload["bid"])}])
        return "target %s bid -> %s" % (payload["targetId"], payload["bid"])

    if action_type == "target_status":
        _v3_write("target", "PUT", "/sp/targets",
                  [{"targetId": payload["targetId"], "state": payload["state"]}])
        return "target %s state -> %s" % (payload["targetId"], payload["state"])

    if action_type == "theme_bid":
        # AUTO 的 THEME 定向只能走新一代统一 API（旧 /sp/targets 不支持），且 update 用 POST
        item = {"targetId": str(payload["targetId"]),
                "state": payload.get("state", "ENABLED"),
                "bid": {"bid": float(payload["bid"])}}
        st, txt = _api("POST", "/adsApi/v1/update/targets",
                       {"targets": [item]}, "application/json")
        if st not in (200, 202, 207):
            raise RuntimeError("theme_bid HTTP %s: %s" % (st, txt[:300]))
        d = json.loads(txt)
        errors = d.get("error") or []
        if errors:
            raise RuntimeError("theme_bid 部分失败: %s" % json.dumps(errors, ensure_ascii=False)[:400])
        return "theme target %s bid -> %s" % (payload["targetId"], payload["bid"])

    if action_type == "negate_keyword":
        item = {"state": "ENABLED", "keywordText": payload["keywordText"],
                "matchType": payload.get("matchType", "NEGATIVE_EXACT")}
        campaign_id = payload.get("campaignId")
        if not campaign_id and payload.get("adGroupId") is not None and cur is not None:
            cur.execute("SELECT campaign_id FROM sp_lex_api WHERE ad_group_id::text=%s LIMIT 1",
                        (str(payload["adGroupId"]),))
            _r = cur.fetchone()
            if _r:
                campaign_id = _r[0]
        if campaign_id is not None:
            item["campaignId"] = str(campaign_id)
        if payload.get("adGroupId") is not None:
            item["adGroupId"] = str(payload["adGroupId"])
        _v3_write("negkw", "POST", "/sp/negativeKeywords", [item])
        return "negate keyword '%s' (%s)" % (
            payload["keywordText"], "adGroup" if payload.get("adGroupId") else "campaign")

    if action_type == "negate_target":
        item = {"state": "ENABLED", "expressionType": payload.get("expressionType", "ASIN_SAME_AS"),
                "expression": payload["expression"]}
        if payload.get("adGroupId") is not None:
            item["adGroupId"] = payload["adGroupId"]
        else:
            item["campaignId"] = payload["campaignId"]
        _v3_write("negtarget", "POST", "/sp/negativeTargets", [item])
        return "negate target %s" % json.dumps(payload["expression"], ensure_ascii=False)[:80]

    if action_type == "create_skag":
        return create_skag(profile_id, payload, cur, owner, store)

    if action_type == "create_auto":
        return create_auto(profile_id, payload, cur, owner, store)

    if action_type == "sd_campaign_budget":
        # SD v2：PUT /sd/campaigns，budget 为直接数字（application/json）
        st, tx = _api("PUT", "/sd/campaigns",
                      [{"campaignId": payload["campaignId"],
                        "budget": float(payload["amount"]), "budgetType": "DAILY"}],
                      "application/json")
        _check(st, tx, "sd_campaign_budget")
        return "SD campaign %s budget -> %s" % (
            payload["campaignId"], payload["amount"])

    if action_type == "sd_target_bid":
        # SD v2：PUT /sd/targets，target 用 targetingId（application/json）
        st, tx = _api("PUT", "/sd/targets",
                      [{"targetingId": payload["targetId"], "bid": float(payload["bid"])}],
                      "application/json")
        _check(st, tx, "sd_target_bid")
        return "SD target %s bid -> %s" % (
            payload["targetId"], payload["bid"])

    if action_type == "sb_campaign_budget":
        # SB v4：PUT /sb/v4/campaigns，budget 为直接数字
        st, tx = _api("PUT", "/sb/v4/campaigns",
                      [{"campaignId": payload["campaignId"], "budget": float(payload["amount"])}],
                      CT_SB["campaign"])
        _check(st, tx, "sb_campaign_budget")
        return "SB campaign %s budget -> %s" % (
            payload["campaignId"], payload["amount"])

    if action_type == "sb_keyword_bid":
        # SB 老端点：PUT /sb/keywords，keyword 用 keywordId（application/json）
        st, tx = _api("PUT", "/sb/keywords",
                      [{"keywordId": payload["keywordId"], "bid": float(payload["bid"])}],
                      "application/json")
        _check(st, tx, "sb_keyword_bid")
        return "SB keyword %s bid -> %s" % (
            payload["keywordId"], payload["bid"])

    raise RuntimeError("未知 action_type: %s" % action_type)


def ensure_portfolio(profile_id, sku, currency="USD"):
    """同一 ASIN 的活动归入同一 portfolio：按 SKU 命名，存在即复用，否则创建（无预算上限 NO_CAP）。
    创建走 portfolios 批量包装（207 响应 success/error），与 SP v3 写结构一致。"""
    st, txt = _api("POST", "/portfolios/list", {"maxResults": 100}, "application/json")
    if st == 200:
        for pf in json.loads(txt).get("portfolios", []):
            if pf.get("name") == sku:
                return str(pf["portfolioId"])
    pf_obj = {"name": sku, "state": "ENABLED",
              "budget": {"policy": "NO_CAP", "currencyCode": currency}}
    st, txt = _api("POST", "/portfolios", {"portfolios": [pf_obj]}, "application/json")
    _check(st, txt, "create portfolio")
    d = json.loads(txt)
    node = d.get("portfolios")
    if isinstance(node, dict):
        succ = node.get("success") or []
        if succ:
            return str(succ[0]["portfolioId"])
        raise RuntimeError("create portfolio failed: %s" %
                           json.dumps(node.get("error") or [], ensure_ascii=False)[:300])
    if isinstance(d, list):
        d = d[0]
    return str(d["portfolioId"])


def persist_campaign_mapping(cur, asin, cid, gid=None):
    """新建活动成功后把 campaignId/adGroupId 回写到该 create 队列记录的 payload，
    供工作台在报告关联（sp_campaign_asin，需 db_admin 授权/报告刷新）就绪前建立
    campaign→asin 归属。只 UPDATE 本表，app_writer 有权限、不依赖自增序列。"""
    if cur is None or not asin or not cid:
        return False
    extra = {"campaignId": str(cid)}
    if gid:
        extra["adGroupId"] = str(gid)
    cur.execute(
        """UPDATE sp_auto_exec_queue
           SET payload = payload || %s::jsonb
           WHERE action_type IN ('create_auto', 'create_skag')
             AND payload->>'asin' = %s
             AND payload->>'campaignId' IS NULL""",
        (json.dumps(extra), asin))
    return cur.rowcount > 0


def create_skag(profile_id, p, cur=None, owner=None, store=None):
    """新建 SKAG 活动（MANUAL、EXACT 单关键词、每日预算、初始竞价）。
    同名活动已存在时幂等返回成功，避免重复创建撞名导致建议卡在待处理。"""
    if cur is not None and p.get("name"):
        cur.execute("""SELECT campaign_id, state FROM sp_campaign_entity
                       WHERE campaign_name=%s LIMIT 1""", (p["name"],))
        _existing = cur.fetchone()
        if _existing:
            persist_campaign_mapping(cur, p.get("asin"), _existing[0])
            return "SKAG already exists, idempotent skip: campaignId=%s state=%s" % (
                _existing[0], _existing[1])
    sku = p.get("sku")
    if not sku and cur is not None and p.get("asin"):
        cur.execute("SELECT sku FROM sp_asin_meta WHERE asin=%s LIMIT 1", (p["asin"],))
        _r = cur.fetchone()
        if _r:
            sku = _r[0]
    portfolio_id = ensure_portfolio(profile_id, sku) if sku else None
    created = {}
    camp_item = {"name": p["name"], "targetingType": "MANUAL", "state": "ENABLED",
                 "budget": {"budget": float(p["budget"]), "budgetType": "DAILY"},
                 "dynamicBidding": {"strategy": "MANUAL"},
                 "startDate": datetime.datetime.now(ZoneInfo("America/Los_Angeles")).date().strftime("%Y-%m-%d")}
    if portfolio_id:
        camp_item["portfolioId"] = portfolio_id
    try:
        succ = _v3_write("campaign", "POST", "/sp/campaigns", [camp_item])
    except Exception as _e:
        if "duplicateValueError" in "%s" % _e or "already exists" in "%s" % _e:
            if cur is not None:
                cur.execute("""SELECT campaign_id, state FROM sp_campaign_entity
                               WHERE campaign_name=%s LIMIT 1""", (p["name"],))
                _existing = cur.fetchone()
                if _existing:
                    persist_campaign_mapping(cur, p.get("asin"), _existing[0])
                    return "SKAG already exists (api duplicate), idempotent skip: campaignId=%s state=%s" % (
                        _existing[0], _existing[1])
        raise
    cid = (succ[0] if succ else {}).get("campaignId")
    if not cid:
        raise RuntimeError("create campaign 未返回 campaignId: %s" % json.dumps(succ)[:300])
    created["campaignId"] = cid

    succ2 = _v3_write("adgroup", "POST", "/sp/adGroups",
                      [{"campaignId": cid, "name": p["name"] + " AG",
                        "state": "ENABLED", "defaultBid": float(p["bid"])}])
    gid = (succ2[0] if succ2 else {}).get("adGroupId")
    if not gid:
        raise RuntimeError("create adGroup 未返回 adGroupId: %s" % json.dumps(succ2)[:300])
    created["adGroupId"] = gid

    _v3_write("productad", "POST", "/sp/productAds",
              [{"campaignId": cid, "adGroupId": gid, "asin": p["asin"], "sku": sku, "state": "ENABLED"}])

    _v3_write("keyword", "POST", "/sp/keywords",
              [{"campaignId": cid, "adGroupId": gid,
                "keywordText": p["keywordText"], "matchType": "EXACT",
                "bid": float(p["bid"]), "state": "ENABLED"}])
    persist_campaign_mapping(cur, p["asin"], cid, gid)
    return "SKAG created: %s" % json.dumps(created, ensure_ascii=False)


def create_auto(profile_id, p, cur=None, owner=None, store=None):
    """为新品 ASIN 新建自动广告（AUTO、每日预算、固定竞价 MANUAL），冷启动跑词。
    该 ASIN 已有同名/AUTO 活动时幂等跳过。"""
    name = p["name"]
    sku = p.get("sku")
    if cur is not None and name:
        cur.execute("SELECT campaign_id, state FROM sp_campaign_entity WHERE campaign_name=%s LIMIT 1",
                    (name,))
        _existing = cur.fetchone()
        if _existing:
            persist_campaign_mapping(cur, p.get("asin"), _existing[0])
            return "Auto already exists, idempotent skip: campaignId=%s state=%s" % (
                _existing[0], _existing[1])
    if not sku and cur is not None and p.get("asin"):
        cur.execute("SELECT sku FROM sp_asin_meta WHERE asin=%s LIMIT 1", (p["asin"],))
        _r = cur.fetchone()
        if _r:
            sku = _r[0]
    portfolio_id = ensure_portfolio(profile_id, sku) if sku else None
    created = {}
    camp_item = {"name": name, "targetingType": "AUTO", "state": "ENABLED",
                 "budget": {"budget": float(p["budget"]), "budgetType": "DAILY"},
                 "dynamicBidding": {"strategy": "MANUAL"},
                 "startDate": datetime.datetime.now(ZoneInfo("America/Los_Angeles")).date().strftime("%Y-%m-%d")}
    if portfolio_id:
        camp_item["portfolioId"] = portfolio_id
    try:
        succ = _v3_write("campaign", "POST", "/sp/campaigns", [camp_item])
    except Exception as _e:
        if "duplicateValueError" in "%s" % _e or "already exists" in "%s" % _e:
            if cur is not None:
                cur.execute("SELECT campaign_id, state FROM sp_campaign_entity WHERE campaign_name=%s LIMIT 1",
                            (name,))
                _existing = cur.fetchone()
                if _existing:
                    persist_campaign_mapping(cur, p.get("asin"), _existing[0])
                    return "Auto already exists (api duplicate), idempotent skip: campaignId=%s state=%s" % (
                        _existing[0], _existing[1])
        raise
    cid = (succ[0] if succ else {}).get("campaignId")
    if not cid:
        raise RuntimeError("create auto campaign 未返回 campaignId: %s" % json.dumps(succ)[:300])
    created["campaignId"] = cid

    succ2 = _v3_write("adgroup", "POST", "/sp/adGroups",
                      [{"campaignId": cid, "name": name + " AG",
                        "state": "ENABLED", "defaultBid": float(p["bid"])}])
    gid = (succ2[0] if succ2 else {}).get("adGroupId")
    if not gid:
        raise RuntimeError("create auto adGroup 未返回 adGroupId: %s" % json.dumps(succ2)[:300])
    created["adGroupId"] = gid

    _v3_write("productad", "POST", "/sp/productAds",
              [{"campaignId": cid, "adGroupId": gid, "asin": p["asin"], "sku": sku, "state": "ENABLED"}])
    persist_campaign_mapping(cur, p["asin"], cid, gid)
    return "Auto campaign created: %s" % json.dumps(created, ensure_ascii=False)


def open_conn(env):
    conn = psycopg2.connect(
        host=env["AT_HOST"] if env.get("AT_HOST") else env["RDS_HOST"],
        port=env.get("AT_PORT") or env["RDS_PORT"],
        dbname=env["AT_DB"], user=env["AT_USER"], password=env["AT_PASSWORD"],
        connect_timeout=20,
        keepalives=1, keepalives_idle=60, keepalives_interval=15, keepalives_count=4)
    conn.autocommit = True
    return conn, conn.cursor()


def main():
    global _CTX_PROFILE
    env = load_env()
    cads._ENV = env
    conn, cur = open_conn(env)
    print("[executor] start dry_run=%s" % DRY_RUN)
    while True:
        try:
            cur.execute("""SELECT id, owner_user_id, store_id, advice_id, profile_id, action_type, payload
                           FROM sp_auto_exec_queue WHERE status='pending' ORDER BY id LIMIT 20""")
            rows = cur.fetchall()
            for row in rows:
                qid, owner, store, advice_id, profile_id, action_type, payload = row
                _CTX_PROFILE = profile_id
                cur.execute("UPDATE sp_auto_exec_queue SET status='dispatched', attempt=attempt+1 WHERE id=%s", (qid,))
                try:
                    if DRY_RUN:
                        summary = "[DRY-RUN] %s payload=%s" % (action_type, json.dumps(payload, ensure_ascii=False)[:200])
                    else:
                        summary = exec_action(profile_id, action_type, payload, cur, owner, store)
                    cur.execute("""UPDATE sp_auto_exec_queue SET status='ok', api_summary=%s, executed_at=now()
                                   WHERE id=%s""", (summary, qid))
                    if advice_id:
                        cur.execute("""UPDATE sp_advice_log SET status='executed', executed_at=now()
                                       WHERE id=%s AND status<>'executed'""", (advice_id,))
                    print("[OK] #%d %s: %s" % (qid, action_type, summary))
                except Exception as e:
                    msg = "%s" % e
                    cur.execute("SELECT attempt FROM sp_auto_exec_queue WHERE id=%s", (qid,))
                    att = (cur.fetchone() or [1])[0]
                    if att >= MAX_ATTEMPT:
                        cur.execute("UPDATE sp_auto_exec_queue SET status='failed', api_summary=%s WHERE id=%s", (msg[:800], qid))
                    else:
                        cur.execute("UPDATE sp_auto_exec_queue SET status='pending', api_summary=%s WHERE id=%s", (msg[:800], qid))
                    print("[FAIL] #%d %s (attempt %d): %s" % (qid, action_type, att, msg[:300]))
        except Exception:
            traceback.print_exc()
            try:
                conn.close()
            except Exception:
                pass
            time.sleep(5)
            try:
                conn, cur = open_conn(env)
                print("[executor] reconnect ok")
            except Exception:
                traceback.print_exc()
        time.sleep(30)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
