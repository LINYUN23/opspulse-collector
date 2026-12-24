#!/usr/bin/env python3
"""
OpsPulse 本地落盘 JSONL -> 火山 RDS (opspulse 库) 同步器
- 只读 /opt/opspulse/data/<api>/<YYYYMMDD>/*.jsonl
- 每行 = 一条 JSON 记录，整行以 JSONB 落库（不丢字段），冗余关键列方便查询
- 幂等：以 (source_file, line_no) 为主键，重跑安全（ON CONFLICT DO UPDATE）
- 凭证只从 /opt/opspulse/collector/.env 读取，不落任何别处
"""
import os
import sys
import json
import glob
import fcntl
import datetime
import time
import traceback
import socket

# 防并发：同一时刻只允许一个 sync 实例（避免与 crontab 撞车导致死锁）
_LOCK_FILE = open("/tmp/opspulse_sync.lock", "w")
try:
    fcntl.flock(_LOCK_FILE, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("[SKIP] 已有 sync 实例在运行，本次跳过")
    sys.exit(0)

BASE_DIR = "/opt/opspulse"
DATA_DIR = os.path.join(BASE_DIR, "data")
ENV_PATH = os.path.join(BASE_DIR, "collector", ".env")

API_DIRS = ["orders", "order_items", "inventory", "finances", "sales", "catalog", "pricing", "transactions", "balances"]

TABLE_DDL = {
    "orders": """
        CREATE TABLE IF NOT EXISTS ops_orders (
            source_file      TEXT NOT NULL,
            line_no          INT  NOT NULL,
            store_id         BIGINT NOT NULL DEFAULT 1,
            data             JSONB NOT NULL,
            amazon_order_id  TEXT,
            purchase_date    TIMESTAMPTZ,
            last_update_date TIMESTAMPTZ,
            marketplace_id   TEXT,
            order_status     TEXT,
            ingested_at      TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        CREATE INDEX IF NOT EXISTS idx_ops_orders_store ON ops_orders(store_id);
        CREATE INDEX IF NOT EXISTS idx_ops_orders_order_id ON ops_orders(amazon_order_id);
        CREATE INDEX IF NOT EXISTS idx_ops_orders_purchase_date ON ops_orders(purchase_date);
    """,
    "order_items": """
        CREATE TABLE IF NOT EXISTS ops_order_items (
            source_file      TEXT NOT NULL,
            line_no          INT  NOT NULL,
            store_id         BIGINT NOT NULL DEFAULT 1,
            data             JSONB NOT NULL,
            amazon_order_id  TEXT,
            asin             TEXT,
            seller_sku       TEXT,
            quantity         INT,
            item_price       NUMERIC,
            purchase_date    TIMESTAMPTZ,
            ingested_at      TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        CREATE INDEX IF NOT EXISTS idx_opi_store ON ops_order_items(store_id);
        CREATE INDEX IF NOT EXISTS idx_opi_order_id ON ops_order_items(amazon_order_id);
        CREATE INDEX IF NOT EXISTS idx_opi_sku ON ops_order_items(seller_sku);
        CREATE INDEX IF NOT EXISTS idx_opi_asin ON ops_order_items(asin);
        CREATE INDEX IF NOT EXISTS idx_opi_purchase_date ON ops_order_items(purchase_date);
    """,
    "inventory": """
        CREATE TABLE IF NOT EXISTS ops_inventory (
            source_file TEXT NOT NULL,
            line_no     INT  NOT NULL,
            store_id    BIGINT NOT NULL DEFAULT 1,
            data        JSONB NOT NULL,
            ingested_at TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        CREATE INDEX IF NOT EXISTS idx_ops_inventory_store ON ops_inventory(store_id);
    """,
    "finances": """
        CREATE TABLE IF NOT EXISTS ops_finances (
            source_file      TEXT NOT NULL,
            line_no          INT  NOT NULL,
            data             JSONB NOT NULL,
            amazon_order_id  TEXT,
            posted_date      TIMESTAMPTZ,
            ingested_at      TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        CREATE INDEX IF NOT EXISTS idx_ops_finances_order_id ON ops_finances(amazon_order_id);
        CREATE INDEX IF NOT EXISTS idx_ops_finances_posted_date ON ops_finances(posted_date);
    """,
    "sales": """
        CREATE TABLE IF NOT EXISTS ops_sales (
            source_file TEXT NOT NULL,
            line_no     INT  NOT NULL,
            data        JSONB NOT NULL,
            report_date TEXT,
            ingested_at TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        CREATE INDEX IF NOT EXISTS idx_ops_sales_report_date ON ops_sales(report_date);
    """,
    "catalog": """
        CREATE TABLE IF NOT EXISTS ops_catalog (
            source_file TEXT NOT NULL,
            line_no     INT  NOT NULL,
            store_id    BIGINT NOT NULL DEFAULT 1,
            data        JSONB NOT NULL,
            sku         TEXT,
            asin        TEXT,
            title       TEXT,
            price       NUMERIC,
            quantity    INT,
            image_url   TEXT,
            fetched_at  TIMESTAMPTZ,
            ingested_at TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        CREATE INDEX IF NOT EXISTS idx_ops_catalog_store ON ops_catalog(store_id);
        CREATE INDEX IF NOT EXISTS idx_ops_catalog_sku ON ops_catalog(sku);
        CREATE INDEX IF NOT EXISTS idx_ops_catalog_asin ON ops_catalog(asin);
        CREATE INDEX IF NOT EXISTS idx_ops_catalog_fetched ON ops_catalog(fetched_at);
    """,
    "transactions": """
        CREATE TABLE IF NOT EXISTS ops_transactions (
            source_file       TEXT NOT NULL,
            line_no           INT  NOT NULL,
            data              JSONB NOT NULL,
            transaction_id    TEXT,
            posted_date       TIMESTAMPTZ,
            transaction_type  TEXT,
            transaction_status TEXT,
            account_type      TEXT,
            description       TEXT,
            order_id          TEXT,
            total_amount      NUMERIC,
            currency_code     TEXT,
            ingested_at       TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        CREATE INDEX IF NOT EXISTS idx_optr_posted ON ops_transactions(posted_date);
        CREATE INDEX IF NOT EXISTS idx_optr_order ON ops_transactions(order_id);
        CREATE INDEX IF NOT EXISTS idx_optr_txnid ON ops_transactions(transaction_id);
        CREATE INDEX IF NOT EXISTS idx_optr_status ON ops_transactions(transaction_status);
    """,
    "balances": """
        CREATE TABLE IF NOT EXISTS ops_balances (
            source_file    TEXT NOT NULL,
            line_no        INT  NOT NULL,
            data           JSONB NOT NULL,
            partner_id     TEXT,
            account_type   TEXT,
            marketplace_id TEXT,
            balance_type   TEXT,
            currency_code  TEXT,
            amount         NUMERIC,
            ingested_at    TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        CREATE INDEX IF NOT EXISTS idx_ops_balances_key ON ops_balances(partner_id, account_type, marketplace_id, balance_type);
    """,
}

EXTRA_DDL = [
    """CREATE TABLE IF NOT EXISTS ops_products (
        sku            TEXT PRIMARY KEY,
        cost_price     NUMERIC,
        freight_cost   NUMERIC,
        return_reserve NUMERIC,
        royalty_fee    NUMERIC,
        created_at     TIMESTAMPTZ DEFAULT now(),
        updated_at     TIMESTAMPTZ DEFAULT now()
    );""",
    """CREATE TABLE IF NOT EXISTS ops_daily_ads (
        report_date DATE PRIMARY KEY,
        spend       NUMERIC NOT NULL DEFAULT 0,
        manual      BOOLEAN NOT NULL DEFAULT TRUE,
        updated_at  TIMESTAMPTZ DEFAULT now()
    );""",
    """CREATE TABLE IF NOT EXISTS ops_pricing (
        source_file TEXT NOT NULL,
        line_no     INT  NOT NULL,
        asin        TEXT,
        sku         TEXT,
        price       NUMERIC,
        list_price  NUMERIC,
        buybox_price NUMERIC,
        business_price NUMERIC,
        quantity    INT,
        fetched_at  TIMESTAMPTZ,
        ingested_at TIMESTAMPTZ DEFAULT now(),
        PRIMARY KEY (source_file, line_no)
    );
    CREATE INDEX IF NOT EXISTS idx_ops_pricing_asin_time ON ops_pricing(asin, fetched_at);
    ALTER TABLE ops_pricing ADD COLUMN IF NOT EXISTS business_price NUMERIC;
    """,
]

# 建表后自动授权（角色存在才执行；GRANT 幂等可重复）
POST_GRANT_SQL = """
GRANT SELECT ON ALL TABLES IN SCHEMA public TO opspulse_report, opspulse_rw;
GRANT UPDATE ON ops_products TO opspulse_rw;
GRANT INSERT, UPDATE, DELETE ON ops_daily_ads TO opspulse_rw;
"""

# 跨文件业务键去重：同一订单/同一明细可能被多次拉取（状态更新、全量重灌），
# 每个业务键只保留 source_file 最新（文件名含时间戳）的行，防止重复计数。
DEDUP_SQL = """
DELETE FROM ops_orders WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (PARTITION BY amazon_order_id ORDER BY source_file DESC, line_no DESC) rn
        FROM ops_orders
    ) t WHERE rn > 1
);
DELETE FROM ops_order_items WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (PARTITION BY amazon_order_id, COALESCE(asin,''), COALESCE(seller_sku,'')
                                  ORDER BY source_file DESC, line_no DESC) rn
        FROM ops_order_items
    ) t WHERE rn > 1
);
DELETE FROM ops_transactions WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (PARTITION BY transaction_id ORDER BY source_file DESC, line_no DESC) rn
        FROM ops_transactions
        WHERE transaction_id IS NOT NULL
    ) t WHERE rn > 1
);
"""

UPSERT_SQL = {
    "orders": """
        INSERT INTO ops_orders
            (source_file, line_no, store_id, data, amazon_order_id, purchase_date, last_update_date, marketplace_id, order_status)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            store_id = EXCLUDED.store_id,
            data = EXCLUDED.data,
            amazon_order_id = EXCLUDED.amazon_order_id,
            purchase_date = EXCLUDED.purchase_date,
            last_update_date = EXCLUDED.last_update_date,
            marketplace_id = EXCLUDED.marketplace_id,
            order_status = EXCLUDED.order_status,
            ingested_at = now()
    """,
    "order_items": """
        INSERT INTO ops_order_items
            (source_file, line_no, store_id, data, amazon_order_id, asin, seller_sku, quantity, item_price, purchase_date)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            store_id = EXCLUDED.store_id,
            data = EXCLUDED.data,
            amazon_order_id = EXCLUDED.amazon_order_id,
            asin = EXCLUDED.asin,
            seller_sku = EXCLUDED.seller_sku,
            quantity = EXCLUDED.quantity,
            item_price = EXCLUDED.item_price,
            purchase_date = COALESCE(EXCLUDED.purchase_date, ops_order_items.purchase_date),
            ingested_at = now()
    """,
    "inventory": """
        INSERT INTO ops_inventory (source_file, line_no, store_id, data)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            store_id = EXCLUDED.store_id,
            data = EXCLUDED.data,
            ingested_at = now()
    """,
    "finances": """
        INSERT INTO ops_finances (source_file, line_no, data, amazon_order_id, posted_date)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            data = EXCLUDED.data,
            amazon_order_id = EXCLUDED.amazon_order_id,
            posted_date = EXCLUDED.posted_date,
            ingested_at = now()
    """,
    "sales": """
        INSERT INTO ops_sales (source_file, line_no, data, report_date)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            data = EXCLUDED.data,
            report_date = EXCLUDED.report_date,
            ingested_at = now()
    """,
    "catalog": """
        INSERT INTO ops_catalog
            (source_file, line_no, store_id, data, sku, asin, title, price, quantity, image_url, is_parent, fetched_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            store_id = EXCLUDED.store_id,
            data = EXCLUDED.data,
            sku = EXCLUDED.sku,
            asin = EXCLUDED.asin,
            title = EXCLUDED.title,
            price = EXCLUDED.price,
            quantity = EXCLUDED.quantity,
            image_url = CASE WHEN length(EXCLUDED.image_url) > 0 THEN EXCLUDED.image_url ELSE ops_catalog.image_url END,
            is_parent = EXCLUDED.is_parent,
            fetched_at = EXCLUDED.fetched_at,
            ingested_at = now()
    """,
    "pricing": """
        INSERT INTO ops_pricing (source_file, line_no, asin, sku, price, list_price, buybox_price, business_price, quantity, fetched_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            asin = EXCLUDED.asin,
            sku = EXCLUDED.sku,
            price = EXCLUDED.price,
            list_price = EXCLUDED.list_price,
            buybox_price = EXCLUDED.buybox_price,
            business_price = EXCLUDED.business_price,
            quantity = EXCLUDED.quantity,
            fetched_at = EXCLUDED.fetched_at,
            ingested_at = now()
    """,
    "transactions": """
        INSERT INTO ops_transactions
            (source_file, line_no, data, transaction_id, posted_date, transaction_type, transaction_status,
             account_type, description, order_id, total_amount, currency_code)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            data = EXCLUDED.data,
            transaction_id = EXCLUDED.transaction_id,
            posted_date = EXCLUDED.posted_date,
            transaction_type = EXCLUDED.transaction_type,
            transaction_status = EXCLUDED.transaction_status,
            account_type = EXCLUDED.account_type,
            description = EXCLUDED.description,
            order_id = EXCLUDED.order_id,
            total_amount = EXCLUDED.total_amount,
            currency_code = EXCLUDED.currency_code,
            ingested_at = now()
    """,
    "balances": """
        INSERT INTO ops_balances
            (source_file, line_no, data, partner_id, account_type, marketplace_id, balance_type, currency_code, amount)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            data = EXCLUDED.data,
            partner_id = EXCLUDED.partner_id,
            account_type = EXCLUDED.account_type,
            marketplace_id = EXCLUDED.marketplace_id,
            balance_type = EXCLUDED.balance_type,
            currency_code = EXCLUDED.currency_code,
            amount = EXCLUDED.amount,
            ingested_at = now()
    """,
}


def load_env():
    env = {}
    if not os.path.exists(ENV_PATH):
        print(f"[ERROR] {ENV_PATH} 不存在")
        sys.exit(1)
    with open(ENV_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def parse_ts(value):
    if not value:
        return None
    try:
        return value
    except Exception:
        return None


def _num(v):
    try:
        if v in (None, "", "None"):
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def _int(v):
    try:
        if v in (None, "", "None"):
            return None
        return int(float(v))
    except (TypeError, ValueError):
        return None


def _store_id(rec):
    v = rec.get("_store_id")
    try:
        return int(v) if v not in (None, "", "None") else 1
    except (TypeError, ValueError):
        return 1


def iter_files(since_hours=48):
    """返回 (相对路径, 绝对路径) 列表，按 api/日期/文件名排序；只取最近 since_hours 小时的新文件（增量）"""
    cutoff = time.time() - since_hours * 3600
    out = []
    for api in API_DIRS:
        api_dir = os.path.join(DATA_DIR, api)
        if not os.path.isdir(api_dir):
            continue
        for day in sorted(os.listdir(api_dir)):
            day_dir = os.path.join(api_dir, day)
            if not os.path.isdir(day_dir):
                continue
            for fn in sorted(os.listdir(day_dir)):
                fp = os.path.join(day_dir, fn)
                if fn.endswith(".jsonl") and os.path.getmtime(fp) >= cutoff:
                    rel = f"{api}/{day}/{fn}"
                    out.append((rel, fp))
    return out


def build_row(api, rel, line_no, rec):
    if api == "orders":
        amazon_order_id = rec.get("AmazonOrderId")
        return (
            rel, line_no, _store_id(rec), json.dumps(rec, ensure_ascii=False),
            amazon_order_id,
            rec.get("PurchaseDate"),
            rec.get("LastUpdateDate"),
            rec.get("MarketplaceId"),
            rec.get("OrderStatus"),
        )
    if api == "order_items":
        def _amt(d):
            try:
                return float((d or {}).get("Amount"))
            except (TypeError, ValueError):
                return None
        qty = rec.get("QuantityOrdered") or rec.get("QuantityShipped")
        try:
            qty = int(qty) if qty is not None else None
        except (TypeError, ValueError):
            qty = None
        def _oid(rec):
            oid = rec.get("amazon_order_id")
            if not oid:
                o = rec.get("_order") or {}
                oid = o.get("AmazonOrderId")
            return oid

        def _pdate(rec):
            pd = rec.get("order_purchase_date")
            if not pd:
                o = rec.get("_order") or {}
                pd = o.get("PurchaseDate")
            return pd

        return (
            rel, line_no, _store_id(rec), json.dumps(rec, ensure_ascii=False),
            _oid(rec),
            rec.get("ASIN"),
            rec.get("SellerSKU"),
            qty,
            _amt(rec.get("ItemPrice")),
            _pdate(rec),
        )
    if api == "inventory":
        return (rel, line_no, _store_id(rec), json.dumps(rec, ensure_ascii=False))
    if api == "finances":
        return (
            rel, line_no, json.dumps(rec, ensure_ascii=False),
            rec.get("AmazonOrderId"),
            rec.get("PostedDate"),
        )
    if api == "sales":
        by_date = rec.get("salesAndTrafficByDate") or []
        report_date = by_date[0].get("date") if by_date else None
        return (rel, line_no, json.dumps(rec, ensure_ascii=False), report_date)
    if api == "catalog":
        return (
            rel, line_no, _store_id(rec), json.dumps(rec, ensure_ascii=False),
            rec.get("sku"), rec.get("asin"), rec.get("title"),
            _num(rec.get("price")), _int(rec.get("quantity")),
            rec.get("image_url"),
            bool(rec.get("is_parent")) or str(rec.get("sku") or "").strip().endswith("-Parent"),
            rec.get("fetched_at"),
        )
    if api == "pricing":
        # SP-API Pricing getPricing：ListPrice=标价、BuyBoxPrice=当前成交价（含促销）
        return (
            rel, line_no,
            rec.get("asin"), rec.get("sku"),
            _num(rec.get("price")),
            _num(rec.get("list_price")),
            _num(rec.get("buybox_price")),
            _num(rec.get("business_price")),
            _int(rec.get("quantity")),
            rec.get("fetched_at"),
        )
    if api == "transactions":
        meta = rec.get("sellingPartnerMetadata") or {}
        oid = None
        for rid in rec.get("relatedIdentifiers") or []:
            if rid.get("relatedIdentifierName") == "ORDER_ID":
                oid = rid.get("relatedIdentifierValue")
                break
        total = (rec.get("totalAmount") or {}).get("currencyAmount")
        return (
            rel, line_no, json.dumps(rec, ensure_ascii=False),
            rec.get("transactionId"),
            rec.get("postedDate"),
            rec.get("transactionType"),
            rec.get("transactionStatus"),
            meta.get("accountType"),
            rec.get("description"),
            oid,
            _num(total),
            (rec.get("totalAmount") or {}).get("currencyCode"),
        )
    if api == "balances":
        pm = rec.get("partnerMetadata") or {}
        amt = (rec.get("amount") or {}).get("currencyAmount")
        return (
            rel, line_no, json.dumps(rec, ensure_ascii=False),
            pm.get("partnerId"),
            pm.get("accountType"),
            pm.get("marketplaceId"),
            rec.get("balanceType"),
            (rec.get("amount") or {}).get("currencyCode"),
            _num(amt),
        )
    raise ValueError(f"unknown api {api}")


def main():
    env = load_env()
    host = env.get("RDS_HOST")
    port = int(env.get("RDS_PORT", "5432"))
    db = env.get("RDS_DB")
    user = env.get("RDS_USER")
    password = env.get("RDS_PASSWORD")
    missing = [k for k, v in {"RDS_HOST": host, "RDS_DB": db, "RDS_USER": user, "RDS_PASSWORD": password}.items() if not v]
    if missing:
        print(f"[ERROR] .env 缺少 RDS 配置: {', '.join(missing)}")
        sys.exit(1)

    try:
        import psycopg2
        import psycopg2.extras
    except ImportError:
        print("[ERROR] 需要 psycopg2-binary，执行: pip3 install --break-system-packages psycopg2-binary")
        sys.exit(1)

    socket.setdefaulttimeout(120)  # socket 级超时，防香港机到 RDS 半开连接无限挂
    conn = psycopg2.connect(host=host, port=port, dbname=db, user=user, password=password, connect_timeout=20, options="-c statement_timeout=120000")
    conn.autocommit = False
    cur = conn.cursor()

    for api, ddl in TABLE_DDL.items():
        cur.execute(ddl)
    for ddl in EXTRA_DDL:
        cur.execute(ddl)
    try:
        cur.execute(POST_GRANT_SQL)
    except Exception as e:
        print("[WARN] 自动授权跳过: %s" % str(e)[:200])
    conn.commit()

    files = iter_files()
    if not files:
        print("[WARN] data 目录下没有 JSONL 文件")
    total = {a: 0 for a in API_DIRS}
    for rel, abs_path in files:
        api = rel.split("/")[0]
        inserted = 0
        skipped = 0
        try:
            with open(abs_path, "r", encoding="utf-8") as f:
                for line_no, line in enumerate(f, start=1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                        if not isinstance(rec, dict):
                            skipped += 1
                            continue
                    except json.JSONDecodeError:
                        skipped += 1
                        continue
                    row = build_row(api, rel, line_no, rec)
                    cur.execute(UPSERT_SQL[api], row)
                    if api == "catalog":
                        cur.execute(UPSERT_SQL["pricing"], (
                            rel, line_no,
                            rec.get("asin"), rec.get("sku"),
                            _num(rec.get("price")),
                            _num(rec.get("price")), None, None,
                            _int(rec.get("quantity")),
                            rec.get("fetched_at"),
                        ))
                    inserted += 1
            conn.commit()
            total[api] += inserted
            print(f"[OK] {rel}: 处理 {inserted} 行 (跳过 {skipped})")
        except Exception as e:
            conn.rollback()
            print(f"[WARN] {rel}: 失败跳过: {e}")

    # 跨文件去重（订单/明细按业务键保留最新）
    try:
        cur.execute(DEDUP_SQL)
        conn.commit()
    except Exception as e:
        print("[WARN] 去重跳过: %s" % str(e)[:200])

    # 校验
    for api, table in [("orders", "ops_orders"), ("order_items", "ops_order_items"), ("inventory", "ops_inventory"), ("finances", "ops_finances"), ("sales", "ops_sales"), ("catalog", "ops_catalog"), ("pricing", "ops_pricing"), ("transactions", "ops_transactions"), ("balances", "ops_balances")]:
        cur.execute(f"SELECT count(*) FROM {table}")
        n = cur.fetchone()[0]
        print(f"[CHECK] {table}: {n} 行")
    conn.close()
    print(f"[DONE] 同步完成 orders={total['orders']} inventory={total['inventory']} finances={total['finances']} catalog={total.get('catalog', 0)}")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
