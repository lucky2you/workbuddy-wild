#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""解析 probe_model_pricing.py 保存的原始响应，整理成「模型 -> 费用/倍率」对照表。

注意：TraeWork 的 display_contact_config 是**内嵌 JSON 字符串**，字段扫描没展开，
真正的倍率（consumption_rate.rate / 折扣前后 rate / discount）藏在里面，这里解开。
"""
import json
import os
import sys

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

OUT = "temp/model-pricing"


def jload(s):
    try:
        return json.loads(s) if isinstance(s, str) else (s or {})
    except Exception:                                                  # noqa: BLE001
        return {}


def main():
    # ── WorkBuddy ──────────────────────────────────────────────────────
    wb = json.load(open(os.path.join(OUT, "workbuddy-models-raw.json"), encoding="utf-8"))
    models = wb["data"]["models"]
    cli = set()
    for ag in wb["data"].get("agents", []):
        if ag.get("name") == "cli":
            cli = set(ag.get("models") or [])
    print("=" * 90)
    print("WorkBuddy / personal/models   （credits 字段即倍率，如 x0.11 credits）")
    print("cli agent 白名单模型数: %d / 总模型数: %d" % (len(cli), len(models)))
    print("=" * 90)
    print("%-28s %-22s %-14s %s" % ("id", "name", "credits(倍率)", "cli可用"))
    print("-" * 90)
    for m in models:
        print("%-28s %-22s %-14s %s" % (
            m.get("id", ""), str(m.get("name", ""))[:22],
            repr(m.get("credits")), "✓" if m.get("id") in cli else ""))
    notes = [m for m in models if m.get("credits") is None]
    print("\n无 credits 字段的模型 %d 个: %s" % (len(notes), ", ".join(m["id"] for m in notes)))

    # ── TraeWork ───────────────────────────────────────────────────────
    tr = json.load(open(os.path.join(OUT, "traework-models-raw.json"), encoding="utf-8"))
    cl = tr.get("config_info_list") or []
    print("\n" + "=" * 110)
    print("TraeWork / get_detail_param   （费用字段藏在 display_config 与 display_contact_config 内嵌 JSON 里）")
    print("config_info_list 共 %d 项" % len(cl))
    print("=" * 110)

    # 收集每个费用字段出现过的键，避免漏字段
    fee_keys_seen = set()
    rows = []
    for c in cl:
        dc = c.get("display_config") or {}
        dcc = jload(c.get("display_contact_config"))
        # 内嵌 JSON 里的费用相关块
        cr = (dcc.get("consumption_rate") or {})
        cr_data = cr.get("data") or {}
        ad = dcc.get("activity_discount") or {}
        ad_data = ad.get("data") or {}
        cur = ad_data.get("current") or {}
        member = ad_data.get("member") or {}
        subsidy = ad_data.get("subsidy") or {}
        # model_detail_list 里的成本字段
        costs = []
        for md in (c.get("model_detail_list") or []):
            for k, v in md.items():
                if any(h in k.lower() for h in ("cost", "rate", "fee", "price", "credit", "usage")):
                    fee_keys_seen.add("model_detail_list[]." + k)
                    if v not in (None, "", 0):
                        costs.append("%s=%s" % (k, v))
        row = {
            "id": c.get("config_name", ""),
            "display_name": dc.get("display_name", ""),
            "fee_model_level": dc.get("fee_model_level"),
            "manual_usage": (dc.get("commercial_info") or {}).get("manual_usage"),
            "consumption_rate": cr_data.get("rate") if cr.get("enable") else None,
            "cr_enable": cr.get("enable"),
            "cur_before": cur.get("before_consumption_rate"),
            "cur_after": cur.get("after_consumption_rate") or cur.get("consumption_rate"),
            "cur_discount": cur.get("discount"),
            "member_after": member.get("after_consumption_rate"),
            "member_discount": member.get("discount"),
            "subsidy_after": subsidy.get("after_consumption_rate") or subsidy.get("consumption_rate"),
            "subsidy_discount": subsidy.get("discount"),
            "usage": c.get("usage"),
            "costs": ";".join(costs),
            "dcc_top_keys": list(dcc.keys()),
        }
        rows.append(row)

    print("内嵌 display_contact_config 出现的顶层键: %s" %
          ", ".join(sorted({k for r in rows for k in r["dcc_top_keys"]})))
    print("model_detail_list 里命中费用关键词的键: %s" % ", ".join(sorted(fee_keys_seen)))
    print("-" * 110)
    hdr = ("%-26s %-9s %-8s %-8s %-9s %-9s %-9s %-9s %-10s" % (
        "config_name", "fee_lvl", "rate", "cur_bef", "cur_aft", "cur_disc",
        "mem_aft", "sub_aft", "usage_cost"))
    print(hdr)
    print("-" * 110)
    for r in rows:
        print("%-26s %-9s %-8s %-8s %-9s %-9s %-9s %-9s %-10s" % (
            str(r["id"])[:26], r["fee_model_level"], r["consumption_rate"],
            r["cur_before"], r["cur_after"], r["cur_discount"],
            r["member_after"], r["subsidy_after"], r["costs"][:10]))

    # 落一份结构化 JSON 便于人工核验
    with open(os.path.join(OUT, "pricing-summary.json"), "w", encoding="utf-8") as f:
        json.dump({"workbuddy": [{"id": m["id"], "name": m.get("name"),
                                  "credits": m.get("credits"), "cli": m["id"] in cli}
                                 for m in models],
                   "traework": rows}, f, ensure_ascii=False, indent=2)
    print("\n结构化对照表已存: %s" % os.path.join(OUT, "pricing-summary.json"))


if __name__ == "__main__":
    main()
