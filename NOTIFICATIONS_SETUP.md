# OpsPulse 事件订阅（Notifications API + SQS）配置手册

> 对应契约 §7。当前状态：**代码骨架 + 空表 `ops_notifications` 已就绪，未接真实 SQS**。
> 本手册面向运维/运营，按步骤照做即可完成订阅联调。SP-API 侧**没有主动拉取事件的端点**，
> 事件只能由 Amazon 投递到你自己的 SQS 队列，本地通过 `ReceiveMessage` 拉取消费。

---

## 1. 前置条件

- SP-API 应用已完成 LWA 授权（现有 `auth.py` 链路可用）。
- 你拥有一个可创建 SQS 队列的 AWS 账号（NA 区 `us-east-1`，与 SP-API NA 主机对应）。
- 队列**必须是标准队列（Standard Queue）**，SP-API Notifications **不支持 FIFO 队列**。

## 2. 创建 SQS 标准队列（AWS 控制台或 CLI）

1. 进入 SQS 控制台，区域选 **US East (N. Virginia) / us-east-1**。
2. Create queue → 类型 **Standard** → 命名建议 `opspulse-notifications`。
3. 保持默认（未启用 FIFO、未启用消息去重）。
4. 记下队列的 **URL** 和 **ARN**（后续两步都要用）。

### 2.1 队列策略（必须配置，否则 Amazon 无法投递消息）

队列 → **Access policy / 队列策略**，允许 SP-API 事件发布账号向本队列发消息。
发布方主体（Principal）为 Amazon SP-API 事件账号：

```
arn:aws:iam::437568002678:root
```

策略 JSON（把 `<QUEUE-ARN>` 替换为你的队列 ARN）：

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::437568002678:root"
      },
      "Action": [
        "sqs:SendMessage",
        "sqs:GetQueueAttributes"
      ],
      "Resource": "<QUEUE-ARN>"
    }
  ]
}
```

### 2.2 若队列启用了 KMS 加密（可选但推荐）

在上述策略（或 KMS 密钥策略）中，为同一 Principal 追加加密相关权限：

```json
"Action": [
  "sqs:SendMessage",
  "sqs:GetQueueAttributes",
  "kms:GenerateDataKey",
  "kms:Decrypt"
],
"Resource": ["<QUEUE-ARN>", "<KMS-KEY-ARN>"]
```

> 未授权 `kms:GenerateDataKey / Decrypt` 时，加密队列会导致 Amazon 投递失败。

## 3. 注册 Destination（SP-API Notifications）

队列就绪后，调用骨架函数把队列登记到 Notifications 服务：

```python
import notifications_skeleton as n

# 真实联调前：n.LIVE_CALLS = True
dest = n.create_destination("arn:aws:sqs:us-east-1:<account-id>:opspulse-notifications")
# 返回体中取 destinationId（下一步订阅需要）
destination_id = dest["destinationId"]
```

对应真实请求（骨架已封装 `auth.py` 签名）：

```
POST https://sellingpartnerapi-na.amazon.com/notifications/v1/destinations
{
  "name": "opspulse-sqs",
  "resourceSpecification": {
    "sqs": { "arn": "arn:aws:sqs:us-east-1:<account-id>:opspulse-notifications" }
  }
}
```

## 4. 订阅通知类型

```python
n.create_subscription("ORDER_CHANGE", destination_id)
```

对应真实请求：

```
POST https://sellingpartnerapi-na.amazon.com/notifications/v1/subscriptions/ORDER_CHANGE
{
  "payloadVersion": "1.0",
  "destinationId": "<上一步返回的 destinationId>"
}
```

> 缺 `destinationId` 会返回 **400**。可用 `n.list_subscriptions()` 核对已订阅列表。

### 4.1 常用通知类型（SQS 工作流）

| notificationType | 说明 |
|---|---|
| `ORDER_CHANGE` | 订单状态/内容变更（最常用） |
| `FBA_INVENTORY_AVAILABILITY_CHANGES` | FBA 库存可用量变更 |
| `ITEM_SALES_EVENT_CHANGE` | 商品销售事件变更 |
| `PRICING_HEALTH` | 价格健康度告警 |
| `REPORT_PROCESSING_FINISHED` | 报表处理完成 |
| `FEE_PROMOTION` | 费用/促销变更 |
| `ACCOUNT_STATUS_CHANGED` | 账户状态变更 |
| `FBA_OUTBOUND_SHIPMENT_STATUS` | FBA 出库货件状态（仅巴西站） |

> 注意：**不存在 `MFN_ORDER_STATUS_CHANGE`**；卖家自配送订单状态变更请用 `ORDER_CHANGE`。

## 5. 消息信封结构（消费时按此解析）

Amazon 投递到 SQS 的消息 `Body` 是 NotificationVersion 1.0 信封：

```json
{
  "NotificationVersion": "1.0",
  "NotificationType": "ORDER_CHANGE",
  "EventTime": "2026-10-29T08:00:00Z",
  "Payload": {
    "AmazonOrderId": "123-4567890-1234567",
    "EventType": "OrderStatusChanged",
    ...
  },
  "NotificationMetadata": {
    "NotificationId": "550e8400-e29b-41d4-a716-446655440000"
  }
}
```

字段说明：

- `NotificationType`：事件类型（与订阅类型一致）。
- `EventTime`：事件发生时间（UTC ISO8601）。
- `Payload`：事件业务体，结构随通知类型不同。
- `NotificationMetadata.NotificationId`：**消息唯一 ID，用于幂等去重**；重复投递/重复消费时按此 ID 跳过。

## 6. 消费消息（骨架 `consume_sqs`）

骨架已实现标准 boto3 流程：

1. `ReceiveMessage` 拉取（长轮询 `WaitTimeSeconds`）；
2. 解析信封（兼容 SNS/Lambda 外层 `Message` 包装）；
3. 按 `NotificationId` 进程内去重；
4. 处理 `Payload`；
5. 处理成功后 `DeleteMessage`（失败不删除，等待 SQS 重投）。

启用方式：

```python
import notifications_skeleton as n
n.LIVE_CALLS = True
messages = n.consume_sqs("https://sqs.us-east-1.amazonaws.com/<account-id>/opspulse-notifications")
```

> 去重目前为进程内集合；跨进程/重启的持久化去重应把 `NotificationId` 与处理结果
> 落到 `ops_notifications` 表留痕（表已建好，字段见 §7.2 契约）。

## 7. 排错要点

| 现象 | 排查方向 |
|---|---|
| 队列收不到消息 | 队列策略 Principal/Action 是否正确；是否误建 FIFO 队列；KMS 策略是否补了 `kms:GenerateDataKey/Decrypt` |
| `createSubscription` 400 | `destinationId` 缺失或无效，先完成第 3 步注册 Destination |
| 消息重复处理 | 检查 `NotificationId` 去重逻辑；消费成功后必须 `DeleteMessage` |
| 区域不匹配 | SQS 队列必须与 SP-API 区域对应：NA → `us-east-1` |

## 8. 当前交付边界（契约 §7.3）

- 已交付：`notifications_skeleton.py`（可导入/可编译，dry-run 骨架）、本手册、空表 `ops_notifications`。
- 未做：不代为创建 AWS SQS 队列（超出本工程范围）；不配置真实订阅；不追加 crontab 定时任务。
