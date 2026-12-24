"""PR-1 支持的 SP 单次写请求。"""
import ads_write
import collectors_ads as cads

CT = {
    "campaigns": "application/vnd.spcampaign.v3+json",
    "adGroups": "application/vnd.spadGroup.v3+json",
    "keywords": "application/vnd.spkeyword.v3+json",
    "targets": "application/vnd.sptargetingClause.v3+json",
    "negativeKeywords": "application/vnd.spnegativeKeyword.v3+json",
    "negativeTargets": "application/vnd.spnegativeTargetingClause.v3+json",
}


def build_request(action_type, payload) -> dict:
    method = "PUT"
    if action_type == "campaign_budget":
        key = "campaigns"
        item = {"campaignId": payload["campaignId"],
                "budget": {"budget": float(payload["amount"]), "budgetType": "DAILY"}}
    elif action_type == "campaign_status":
        key = "campaigns"
        item = {"campaignId": payload["campaignId"], "state": payload["state"]}
    elif action_type == "adgroup_bid":
        key = "adGroups"
        item = {"adGroupId": payload["adGroupId"], "defaultBid": float(payload["bid"])}
    elif action_type == "keyword_bid":
        key = "keywords"
        item = {"keywordId": payload["keywordId"], "bid": float(payload["bid"])}
    elif action_type == "target_bid":
        key = "targets"
        item = {"targetId": payload["targetId"], "bid": float(payload["bid"])}
    elif action_type == "target_status":
        key = "targets"
        item = {"targetId": payload["targetId"], "state": payload["state"]}
    elif action_type == "theme_bid":
        item = {"targetId": str(payload["targetId"]), "state": "ENABLED",
                "bid": {"bid": float(payload["bid"])}}
        return {"method": "POST", "path": "/adsApi/v1/update/targets",
                "body": {"targets": [item]}, "content_type": "application/json"}
    elif action_type == "negate_keyword":
        method, key = "POST", "negativeKeywords"
        item = {"state": "ENABLED", "keywordText": payload["keywordText"],
                "matchType": payload.get("matchType", "NEGATIVE_EXACT")}
        for field in ("campaignId", "adGroupId"):
            if payload.get(field) is not None:
                item[field] = str(payload[field])
    elif action_type == "negate_target":
        method, key = "POST", "negativeTargets"
        item = {"state": "ENABLED", "expressionType": payload.get("expressionType", "ASIN_SAME_AS"),
                "expression": payload["expression"]}
        field = "adGroupId" if payload.get("adGroupId") is not None else "campaignId"
        item[field] = payload[field]
    else:
        raise ValueError(f"PR-1 不支持该动作: {action_type}")

    return {"method": method, "path": "/sp/" + key,
            "body": {key: [item]}, "content_type": CT[key]}


def execute_action(*, action_type, payload, access_token, client_id, profile_id):
    req = build_request(action_type, payload)
    headers = ads_write.build_headers(access_token, client_id, profile_id, req["content_type"])
    return ads_write.write_once(method=req["method"], url=cads.BASE + req["path"],
                                headers=headers, body=req["body"])
