import unittest
from unittest.mock import patch

import exec_actions as actions
from exec_models import WriteResult


class ActionTests(unittest.TestCase):
    def check_sp(self, action, payload, key, resource, item, method="PUT"):
        self.assertEqual(actions.build_request(action, payload), {
            "method": method, "path": "/sp/" + key, "body": {key: [item]},
            "content_type": f"application/vnd.sp{resource}.v3+json",
        })

    def test_campaign_budget(self):
        self.check_sp("campaign_budget", {"campaignId": 1, "amount": "5.25", "before": 2},
                      "campaigns", "campaign",
                      {"campaignId": 1, "budget": {"budget": 5.25, "budgetType": "DAILY"}})

    def test_campaign_status(self):
        item = {"campaignId": 1, "state": "PAUSED"}
        self.check_sp("campaign_status", item, "campaigns", "campaign", item.copy())

    def test_adgroup_bid(self):
        self.check_sp("adgroup_bid", {"adGroupId": 2, "bid": "1.25"}, "adGroups",
                      "adGroup", {"adGroupId": 2, "defaultBid": 1.25})

    def test_keyword_bid(self):
        self.check_sp("keyword_bid", {"keywordId": 3, "bid": "1.25"}, "keywords",
                      "keyword", {"keywordId": 3, "bid": 1.25})

    def test_target_bid(self):
        self.check_sp("target_bid", {"targetId": 4, "bid": "1.25"}, "targets",
                      "targetingClause", {"targetId": 4, "bid": 1.25})

    def test_target_status(self):
        item = {"targetId": 4, "state": "PAUSED"}
        self.check_sp("target_status", item, "targets", "targetingClause", item.copy())

    def test_theme_bid(self):
        req = actions.build_request("theme_bid", {"targetId": 4, "bid": "1.25", "state": "PAUSED"})
        self.assertEqual(req, {
            "method": "POST", "path": "/adsApi/v1/update/targets", "content_type": "application/json",
            "body": {"targets": [{"targetId": "4", "state": "ENABLED", "bid": {"bid": 1.25}}]},
        })

    def test_negate_keyword(self):
        self.check_sp("negate_keyword", {"campaignId": 1, "adGroupId": 2, "keywordText": "abc"},
                      "negativeKeywords", "negativeKeyword",
                      {"campaignId": "1", "adGroupId": "2", "keywordText": "abc",
                       "state": "ENABLED", "matchType": "NEGATIVE_EXACT"}, "POST")
        payload = {"adGroupId": "2", "keywordText": "abc", "matchType": "NEGATIVE_PHRASE"}
        self.check_sp("negate_keyword", payload, "negativeKeywords", "negativeKeyword",
                      dict(payload, state="ENABLED"), "POST")

    def test_negate_target(self):
        expr = [{"type": "ASIN_SAME_AS", "value": "abc"}]
        for scope in ({"campaignId": 1}, {"adGroupId": 2}):
            self.check_sp("negate_target", {"expression": expr, **scope}, "negativeTargets",
                          "negativeTargetingClause", {"state": "ENABLED", "expression": expr,
                                                      "expressionType": "ASIN_SAME_AS", **scope}, "POST")

    def test_unsupported(self):
        for action in ("create_skag", "create_auto", "sd_campaign_budget", "sd_target_bid",
                       "sb_campaign_budget", "sb_keyword_bid"):
            with self.subTest(action=action), self.assertRaisesRegex(
                    ValueError, f"^PR-1 不支持该动作: {action}$"):
                actions.build_request(action, {})

    @patch("ads_write.write_once")
    @patch("ads_write.build_headers")
    def test_execute_action(self, headers, write):
        write.return_value = WriteResult(207, "/sp/keywords", [{"keywordId": 3}])
        result = actions.execute_action(action_type="keyword_bid", payload={"keywordId": 3, "bid": "2.5"},
                                        access_token="token", client_id="client", profile_id=42)
        headers.assert_called_once_with("token", "client", 42, "application/vnd.spkeyword.v3+json")
        write.assert_called_once_with(method="PUT", url="https://advertising-api.amazon.com/sp/keywords",
                                      headers=headers.return_value, body={"keywords": [{"keywordId": 3, "bid": 2.5}]})
        self.assertIs(result, write.return_value)
