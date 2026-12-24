#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""一次性：把 /tmp/reimb_365.tsv 转成采集器同款 JSONL（含 _store_id=1）落盘。"""
import csv
import json
import os
import time

from collectors_reimbursements import COLUMN_MAP, RECORD_KEYS, DATA_ROOT

SRC = "/tmp/reimb_365.tsv"
day = time.strftime("%Y%m%d", time.gmtime())
out_dir = os.path.join(DATA_ROOT, "reimbursements", day)
os.makedirs(out_dir, exist_ok=True)
out_path = os.path.join(out_dir, "backfill365.jsonl")

n = 0
with open(SRC, encoding="utf-8") as f, open(out_path, "w", encoding="utf-8") as out:
    reader = csv.reader(f, delimiter="\t")
    header = next(reader)
    header = [h.strip() for h in header]
    idx = {name: i for i, name in enumerate(header)}
    for cells in reader:
        if not cells or not any(cells):
            continue
        rec = {key: "" for key in RECORD_KEYS}
        for hname, key in COLUMN_MAP.items():
            i = idx.get(hname)
            rec[key] = cells[i].strip() if i is not None and i < len(cells) else ""
        if not rec["reimbursement_id"] and not rec["sku"]:
            continue
        rec["_store_id"] = 1
        out.write(json.dumps(rec, ensure_ascii=False) + "\n")
        n += 1
print("wrote %d -> %s" % (n, out_path))
