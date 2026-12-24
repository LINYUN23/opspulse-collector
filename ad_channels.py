#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ad_channels.py — 广告类型（SP/SD/SB）实体端点配置中心 + 通用实体拉取

统一两种交互形态：
- POST list（SP v3、SB v4）：请求体 {maxResults, nextToken}，响应 {<list_key>:[...], nextToken}
- GET 列表（SD、SB 老 keyword）：?startIndex=&count=，响应直接为数组
"""

PAGE_SIZE = 100

# 实体采集规格：channel -> [spec, ...]
# spec: entity_type / method / path / media(POST 用) / list_key(POST 响应键；GET 为 None) / paging
ENTITY_SPECS = {
    "SP": [
        {"entity_type": "campaign", "method": "POST", "path": "/sp/campaigns/list",
         "media": "application/vnd.spcampaign.v3+json", "list_key": "campaigns", "paging": "nextToken"},
        {"entity_type": "adgroup", "method": "POST", "path": "/sp/adGroups/list",
         "media": "application/vnd.spadGroup.v3+json", "list_key": "adGroups", "paging": "nextToken"},
        {"entity_type": "keyword", "method": "POST", "path": "/sp/keywords/list",
         "media": "application/vnd.spkeyword.v3+json", "list_key": "keywords", "paging": "nextToken"},
        {"entity_type": "target", "method": "POST", "path": "/sp/targets/list",
         "media": "application/vnd.sptargetingClause.v3+json", "list_key": "targetingClauses", "paging": "nextToken"},
        {"entity_type": "productad", "method": "POST", "path": "/sp/productAds/list",
         "media": "application/vnd.spproductAd.v3+json", "list_key": "productAds", "paging": "nextToken"},
        {"entity_type": "negkw", "method": "POST", "path": "/sp/negativeKeywords/list",
         "media": "application/vnd.spnegativeKeyword.v3+json", "list_key": "negativeKeywords", "paging": "nextToken"},
        {"entity_type": "negtarget", "method": "POST", "path": "/sp/negativeTargets/list",
         "media": "application/vnd.spnegativeTargetingClause.v3+json", "list_key": "negativeTargetingClauses", "paging": "nextToken"},
    ],
    "SD": [
        {"entity_type": "campaign", "method": "GET", "path": "/sd/campaigns",
         "media": None, "list_key": None, "paging": "startIndex"},
        {"entity_type": "adgroup", "method": "GET", "path": "/sd/adGroups",
         "media": None, "list_key": None, "paging": "startIndex"},
        {"entity_type": "target", "method": "GET", "path": "/sd/targets",
         "media": None, "list_key": None, "paging": "startIndex"},
    ],
    "SB": [
        {"entity_type": "campaign", "method": "POST", "path": "/sb/v4/campaigns/list",
         "media": "application/vnd.sbcampaignresource.v4+json", "list_key": "campaigns", "paging": "nextToken"},
        {"entity_type": "adgroup", "method": "POST", "path": "/sb/v4/adGroups/list",
         "media": "application/vnd.sbadgroupresource.v4+json", "list_key": "adGroups", "paging": "nextToken"},
        {"entity_type": "keyword", "method": "GET", "path": "/sb/keywords",
         "media": None, "list_key": None, "paging": "startIndex"},
    ],
}

ALL_CHANNELS = ["SP", "SD", "SB"]


def pull_entities(ads_request, spec, profile_id):
    """按 spec 拉取全量实体（自动翻页），返回行数组。"""
    out = []
    if spec["paging"] == "nextToken":
        next_token = None
        while True:
            body = {"maxResults": PAGE_SIZE}
            if next_token:
                body["nextToken"] = next_token
            r = ads_request("POST", spec["path"], body=body, profile_id=profile_id,
                            content_type=spec["media"], accept=spec["media"])
            if r.status_code != 200:
                raise RuntimeError("%s HTTP %s: %s" % (spec["path"], r.status_code, r.text[:300]))
            d = r.json()
            out.extend(d.get(spec["list_key"]) or [])
            next_token = d.get("nextToken")
            if not next_token:
                break
    else:  # startIndex
        start = 0
        while True:
            path = "%s?startIndex=%d&count=%d" % (spec["path"], start, PAGE_SIZE)
            r = ads_request("GET", path, profile_id=profile_id)
            if r.status_code != 200:
                raise RuntimeError("%s HTTP %s: %s" % (path, r.status_code, r.text[:300]))
            batch = r.json()
            if not isinstance(batch, list):
                batch = batch.get(spec["list_key"]) or []
            out.extend(batch)
            if len(batch) < PAGE_SIZE:
                break
            start += PAGE_SIZE
    return out


# 新一代统一 Campaign Management API（/adsApi/v1）：拉取全部 SP target
# 旧 /sp/targets/list 仅返回手动 product/category 定向，拉不到 AUTO 广告的 THEME 定向；
# 统一 API 的 query 端点能一次返回 KEYWORD / PRODUCT / THEME 全部 target。
UNIFIED_TARGET_PATH = "/adsApi/v1/query/targets"


def pull_unified_targets(ads_request, profile_id, ad_product="SPONSORED_PRODUCTS"):
    """POST /adsApi/v1/query/targets 翻页拉全量 target，返回行数组。"""
    out = []
    next_token = None
    while True:
        body = {"adProductFilter": {"include": [ad_product]}, "maxResults": PAGE_SIZE}
        if next_token:
            body["nextToken"] = next_token
        r = ads_request("POST", UNIFIED_TARGET_PATH, body=body, profile_id=profile_id,
                        content_type="application/json", accept="application/json")
        if r.status_code != 200:
            raise RuntimeError("%s HTTP %s: %s" % (UNIFIED_TARGET_PATH, r.status_code, r.text[:300]))
        d = r.json()
        out.extend(d.get("targets") or [])
        next_token = d.get("nextToken")
        if not next_token:
            break
    return out


# ---------------------------------------------------------------- 字段提取（跨 channel 候选键）

def first_present(r, *keys):
    for k in keys:
        if r.get(k) is not None:
            return r.get(k)
    return None


def budget_amount(r):
    b = r.get("budget")
    if isinstance(b, dict):
        return first_present(b, "budget", "amount")
    return b


def expr_text(e):
    if not e:
        return ""
    if isinstance(e, list):
        return "|".join("%s=%s" % (x.get("type", ""), x.get("value", "")) for x in e)
    return str(e)


def unified_bid(r):
    """统一 API target 的 bid 为 {'bid':x,'currencyCode':...}，取数值；旧结构 bid 为裸数字。"""
    b = r.get("bid")
    if isinstance(b, dict):
        return first_present(b, "bid")
    return b


def unified_target_expr(r):
    """统一 API 用 targetDetails 描述定向，转成可读 expression 文本；旧结构回退 expression。"""
    td = r.get("targetDetails") or {}
    if td.get("themeTarget"):
        return "theme=%s" % td["themeTarget"].get("matchType")
    if td.get("keywordTarget"):
        kt = td["keywordTarget"]
        return "keyword=%s|%s" % (kt.get("matchType"), kt.get("keyword"))
    if td.get("productTarget"):
        pt = td["productTarget"]
        pid = (pt.get("product") or {}).get("productId")
        return "product=%s|%s|%s" % (pt.get("matchType"), pt.get("productIdType"), pid)
    return expr_text(r.get("expression"))


# ---------------------------------------------------------------- 实体状态指纹
# 每个 entity_type 的唯一 ID 候选键、竞价候选键、是否含预算（campaign 才有）。
# 候选键用于兼容 SP/SD/SB 字段命名差异（如 target 的 targetId/targetingId）。
ENTITY_META = {
    "campaign":  {"id": ["campaignId"], "bid": [], "budget": True},
    "adgroup":   {"id": ["adGroupId"], "bid": ["defaultBid"], "budget": False},
    "keyword":   {"id": ["keywordId"], "bid": ["bid"], "budget": False},
    "target":    {"id": ["targetId", "targetingId"], "bid": ["bid"], "budget": False},
    "productad": {"id": ["adId"], "bid": [], "budget": False},
    "negkw":     {"id": ["keywordId"], "bid": [], "budget": False},
    "negtarget": {"id": ["targetId", "targetingId"], "bid": [], "budget": False},
}

# 指纹字段 -> 变更事件 change_type
FIELD_CHANGE_TYPE = {"state": "STATE", "bid": "BID", "budget": "BUDGET"}


def entity_id_of(entity_type, r):
    v = first_present(r, *ENTITY_META[entity_type]["id"])
    return None if v is None else str(v)


def fingerprint_of(entity_type, r):
    """返回参与变更对比的规范化状态指纹 dict（state/bid/budget）。"""
    meta = ENTITY_META[entity_type]
    fp = {"state": r.get("state")}
    if meta["bid"]:
        fp["bid"] = first_present(r, *meta["bid"])
    if meta["budget"]:
        fp["budget"] = budget_amount(r)
    return fp


def norm_num(v):
    """数值归一化：能转 float 的统一为 float，便于 0.58 与 0.580 比较。"""
    if v is None:
        return None
    try:
        return round(float(v), 6)
    except (TypeError, ValueError):
        return v


def diff_fingerprint(old_fp, new_fp):
    """返回 [(field, old_value, new_value), ...] 发生变化的字段。"""
    out = []
    for field in ("state", "bid", "budget"):
        if field in old_fp or field in new_fp:
            ov, nv = old_fp.get(field), new_fp.get(field)
            if norm_num(ov) != norm_num(nv):
                out.append((field, ov, nv))
    return out


# ==================================================================== 报表配置
# 报表规格：report_type_id / group_by / columns / api(落盘目录) / builder
# 列优先用跨广告类型通用的核心列，保证报表可成功创建；订单/销售扩展列后续按验证补。

# 通用 campaign 列：SP/SD/SB 的 campaign 报表均支持 campaignId/Name/Status
# 末尾三个为 14 天归因列（销售/订单/件数），缺它们会导致报告无 sales/orders
_CAMP_COLS = ["date", "campaignId", "campaignName", "campaignStatus",
              "impressions", "clicks", "cost",
              "sales14d", "purchases14d", "unitsSoldClicks14d"]

# adgroup 列：SD 无 adStatus，SB 有 adStatus（SP 无 adgroup 报表）
_SD_ADGROUP_COLS = ["date", "campaignId", "adGroupId", "adGroupName",
                    "impressions", "clicks", "cost"]
_SB_ADGROUP_COLS = ["date", "campaignId", "adGroupId", "adGroupName", "adStatus",
                    "impressions", "clicks", "cost"]

# target 列：SP 用 keywordId/keyword，SD 用 targetingId/targetingText，SB 两者皆有
_SP_TARGET_COLS = ["date", "campaignId", "adGroupId", "keywordId", "keyword",
                   "keywordType", "matchType", "impressions", "clicks", "cost",
                   "sales14d", "purchases14d", "unitsSoldClicks14d"]
_SD_TARGET_COLS = ["date", "campaignId", "adGroupId", "targetingId", "targetingText",
                   "impressions", "clicks", "cost"]
_SB_TARGET_COLS = ["date", "campaignId", "adGroupId", "keywordId", "keywordText",
                   "targetingId", "targetingText", "matchType",
                   "impressions", "clicks", "cost"]

# advertiser 列：SP 用 advertised*，SD 用 promoted*
_SP_ADVERTISER_COLS = ["date", "campaignId", "adGroupId", "advertisedAsin",
                       "advertisedSku", "impressions", "clicks", "cost",
                       "sales14d", "purchases14d", "unitsSoldClicks14d"]
_SD_ADVERTISER_COLS = ["date", "campaignId", "adGroupId", "promotedAsin",
                       "promotedSku", "impressions", "clicks", "cost"]

# SP 广告位列：spCampaigns 报告 groupBy=campaignPlacement，placementClassification 为广告位标签
# 取值 Top of Search on-Amazon / Other on-Amazon / Detail Page on-Amazon / Off Amazon
_SP_PLACEMENT_COLS = ["date", "campaignId", "campaignName", "campaignStatus",
                      "placementClassification",
                      "impressions", "clicks", "cost",
                      "sales14d", "purchases14d", "unitsSoldClicks14d"]

# SB searchterm 列
_SB_SEARCHTERM_COLS = ["date", "campaignId", "adGroupId", "keywordId", "keywordText",
                       "searchTerm", "matchType", "impressions", "clicks", "cost"]

REPORT_SPECS = {
    "SP": [
        {"report_type_id": "spCampaigns", "group_by": "campaign",
         "columns": _CAMP_COLS, "api": "ads_daily", "builder": "campaign"},
        {"report_type_id": "spTargeting", "group_by": "targeting",
         "columns": _SP_TARGET_COLS, "api": "ads_keywords", "builder": "target"},
        {"report_type_id": "spAdvertisedProduct", "group_by": "advertiser",
         "columns": _SP_ADVERTISER_COLS, "api": "ads_sku_daily", "builder": "advertiser"},
        {"report_type_id": "spCampaigns", "group_by": "campaignPlacement",
         "columns": _SP_PLACEMENT_COLS, "api": "ads_placement_daily", "builder": "placement"},
    ],
    "SD": [
        {"report_type_id": "sdCampaigns", "group_by": "campaign",
         "columns": _CAMP_COLS, "api": "ads_daily", "builder": "campaign"},
        {"report_type_id": "sdAdGroup", "group_by": "adGroup",
         "columns": _SD_ADGROUP_COLS, "api": "ads_keywords", "builder": "adgroup"},
        {"report_type_id": "sdTargeting", "group_by": "targeting",
         "columns": _SD_TARGET_COLS, "api": "ads_keywords", "builder": "target"},
        {"report_type_id": "sdAdvertisedProduct", "group_by": "advertiser",
         "columns": _SD_ADVERTISER_COLS, "api": "ads_sku_daily", "builder": "advertiser"},
    ],
    "SB": [
        {"report_type_id": "sbCampaigns", "group_by": "campaign",
         "columns": _CAMP_COLS, "api": "ads_daily", "builder": "campaign"},
        {"report_type_id": "sbAdGroup", "group_by": "adGroup",
         "columns": _SB_ADGROUP_COLS, "api": "ads_keywords", "builder": "adgroup"},
        {"report_type_id": "sbTargeting", "group_by": "targeting",
         "columns": _SB_TARGET_COLS, "api": "ads_keywords", "builder": "target"},
        {"report_type_id": "sbSearchTerm", "group_by": "searchTerm",
         "columns": _SB_SEARCHTERM_COLS, "api": "ads_searchterm_daily", "builder": "searchterm"},
    ],
}

# adProduct 枚举
AD_PRODUCT = {
    "SP": "SPONSORED_PRODUCTS",
    "SD": "SPONSORED_DISPLAY",
    "SB": "SPONSORED_BRANDS",
}
