#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
一次性探针：抓取两个上游「模型列表」接口的**完整原始响应**，用于人工判断
里面是否含费用/倍率/单价信息。

安全约定（务必保留）：
  * token 在内存里解密后只用于构造请求头，**绝不** print、绝不写入任何文件。
  * 落盘的只有上游响应体（模型信息）+ 字段扫描报告。
  * 请求头、凭证文件路径的原始内容都不会出现在输出文件里。

用法:
    python tools/probe_model_pricing.py
    python tools/probe_model_pricing.py --auth-dir C:/Tools/workbuddy-wild/auths
    python tools/probe_model_pricing.py --out-dir temp/model-pricing

输出:
    <out-dir>/workbuddy-models-raw.json   WorkBuddy personal/models 完整响应
    <out-dir>/traework-models-raw.json    TraeWork get_detail_param 完整响应
    <out-dir>/field-scan.txt             两平台字段路径全集 + 费用相关字段命中清单
"""
import argparse
import base64
import ctypes
import ctypes.wintypes as wt
import json
import os
import sys
import urllib.error
import urllib.request

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

# ── DPAPI 解密（复用 tools/probe_acct1.py 的现成方案）────────────────────
class _BLOB(ctypes.Structure):
    _fields_ = [("cbData", wt.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]


def decrypt(value: str) -> str:
    """把 dpapi:<base64> 解成明文；无前缀则原样返回（旧明文文件）。"""
    if not value:
        return ""
    if not value.startswith("dpapi:"):
        return value
    raw = base64.b64decode(value[len("dpapi:"):])
    bi = _BLOB(len(raw), ctypes.cast(ctypes.create_string_buffer(raw), ctypes.POINTER(ctypes.c_char)))
    bo = _BLOB()
    ok = ctypes.windll.crypt32.CryptUnprotectData(
        ctypes.byref(bi), None, None, None, None, 0, ctypes.byref(bo)
    )
    if not ok:
        raise RuntimeError("DPAPI CryptUnprotectData failed (token 绑定的是当前 Windows 用户)")
    try:
        return ctypes.string_at(bo.pbData, bo.cbData).decode("utf-8", "ignore")
    finally:
        ctypes.windll.kernel32.LocalFree(bo.pbData)


def load_auth(path: str) -> dict:
    """读取并解密凭证，返回只含必要字段的 dict（token 仅存在于内存）。"""
    with open(path, encoding="utf-8") as f:
        doc = json.load(f)
    a = doc.get("auth") or doc          # 兼容嵌套形 / 扁平形
    acct = doc.get("account") or doc
    return {
        "access": decrypt(a.get("accessToken") or ""),
        "uid": acct.get("uid") or "",
        "enterprise": acct.get("enterpriseId") or "",
        "domain": a.get("domain") or "",
        "machine_id": a.get("machineId") or "",
        "device_id": a.get("deviceId") or "",
        "api_host": a.get("apiHost") or "",
    }


# ── 上游请求（与 internal/upstream/client.go、traework/{client,headers}.go 对齐）──
WB_MODELS_URL = "https://copilot.tencent.com/console/enterprises/personal/models"

TR_MODELS_URL = "https://trae-api-cn.mchost.guru/api/ide/v1/get_detail_param"
TR_MODELS_BODY = {
    "function": "solo_work_lite",
    "config_names": None,
    "need_prompt": False,
    "current_config_info": None,
    "poly_prompt": True,
    "mode_type": None,
    "agent_type": None,
}

# get_detail_param 的请求头（traework.SOLOHeaders，stream=False）
TR_STATIC_HEADERS = [
    ("Content-Type", "application/json"),
    ("Accept", "application/json"),
    ("User-Agent", "Trae/0.1.43"),
    ("X-App-Id", "6eefa01c-1036-4c7e-9ca5-d891f63bfcd8"),
    ("X-App-Version", "default"),
    ("X-Ide-Version", "0.1.43"),
    ("X-Ide-Version-Code", "20260716"),
    ("X-App-Version-Code", "20260716"),
    ("X-Ide-Version-Type", "stable"),
    ("X-Device-Type", "windows"),
    ("X-OS-Version", "Windows 11 Pro"),
    ("X-Device-Brand", "83DG"),
    ("Request-Traffic-Type", "prod"),
]


def _do(url, method, body, headers, timeout=30):
    """返回 (status, bytes)。失败时先按系统代理重试，再按禁用代理重试一次。"""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    for k, v in headers:
        req.add_header(k, v)
    openers = [
        urllib.request.build_opener(),                                  # 默认（读环境代理）
        urllib.request.build_opener(urllib.request.ProxyHandler({})),  # 显式绕过代理
    ]
    last = None
    for op in openers:
        try:
            with op.open(req, timeout=timeout) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            # HTTP 错误也要留正文（上游常用 200/4xx 夹带业务错误）
            return e.code, e.read()
        except Exception as e:                                          # noqa: BLE001
            last = e
    raise RuntimeError("request failed: %s" % last)


def probe_workbuddy(a: dict):
    headers = [
        ("Authorization", "Bearer " + a["access"]),
        ("Accept", "application/json"),
        ("Origin", "https://www.codebuddy.cn"),
        ("Referer", "https://www.codebuddy.cn/"),
        ("User-Agent", "CLI/2.63.2 CodeBuddy/2.63.2"),
    ]
    if a["domain"]:
        headers.append(("X-Domain", a["domain"]))
    if a["uid"]:
        headers.append(("X-User-Id", a["uid"]))
    return _do(WB_MODELS_URL, "GET", None, headers)


def probe_traework(a: dict):
    headers = list(TR_STATIC_HEADERS)
    tok = a["access"]
    headers += [
        ("Authorization", "Cloud-IDE-JWT " + tok),
        ("X-Cloudide-Token", tok),
        ("X-Ide-Token", tok),
    ]
    for h, v in (("X-Uid", a["uid"]), ("X-Machine-Id", a["machine_id"]),
                 ("X-Device-Id", a["device_id"])):
        if v:
            headers.append((h, v))
    headers.append(("X-User-Region", "CN"))
    return _do(TR_MODELS_URL, "POST", TR_MODELS_BODY, headers)


# ── 字段扫描：找出所有字段路径 + 命中费用/倍率关键词的路径 ────────────────
PRICE_HINTS = (
    "price", "pricing", "cost", "rate", "ratio", "fee", "charge", "billing",
    "multiplier", "multiple", "discount", "consum", "unit_price", "credit",
    "coin", "point", "quota", "credit_ratio", "倍率", "费率", "费用", "定价",
    "单价", "计费", "积分", "消耗", "折扣", "成本", "价格", "系数",
)


def scan(node, path=""):
    """返回 (all_paths:set, hits:list[(path, value_preview)])。"""
    paths, hits = set(), []

    def walk(v, p):
        if isinstance(v, dict):
            for k, sub in v.items():
                np = (p + "." + k) if p else k
                paths.add(np)
                if any(h in k.lower() for h in PRICE_HINTS):
                    hits.append((np, preview(sub)))
                walk(sub, np)
        elif isinstance(v, list):
            for i, sub in enumerate(v[:3]):        # 前 3 个元素足够覆盖字段形状
                walk(sub, p + "[]")
        paths.add(p)

    walk(node, path)
    return paths, hits


def preview(v, limit=120):
    if isinstance(v, (dict, list)):
        s = json.dumps(v, ensure_ascii=False)
    else:
        s = str(v)
    return s if len(s) <= limit else s[:limit] + "…"


def save_raw(path, status, raw, label):
    """保存完整响应。能解析成 JSON 就 pretty-print，否则原样存文本。"""
    try:
        obj = json.loads(raw.decode("utf-8", "replace"))
        text = json.dumps(obj, ensure_ascii=False, indent=2)
        parsed = obj
    except Exception:                                                 # noqa: BLE001
        text = raw.decode("utf-8", "replace")
        parsed = None
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    return parsed, len(raw), status


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--auth-dir", default=os.environ.get("WB2A_AUTH_DIR") or r"C:\Tools\workbuddy-wild\auths")
    ap.add_argument("--out-dir", default="temp/model-pricing")
    args = ap.parse_args()

    os.makedirs(args.out_dir, exist_ok=True)

    import glob
    wb_files = sorted(glob.glob(os.path.join(args.auth_dir, "workbuddy-*.json")))
    tr_files = sorted(glob.glob(os.path.join(args.auth_dir, "trae-*.json")))
    print("auth dir : %s" % args.auth_dir)
    print("accounts : workbuddy=%d traework=%d" % (len(wb_files), len(tr_files)))
    if not wb_files and not tr_files:
        print("!! 没找到凭证文件，用 --auth-dir 指定（服务实际用的目录）")
        return 1

    report = []
    results = {}
    jobs = [
        ("workbuddy", wb_files, probe_workbuddy),
        ("traework", tr_files, probe_traework),
    ]
    for name, files, fn in jobs:
        if not files:
            print("\n[%s] 无凭证，跳过" % name)
            results[name] = None
            continue
        path = files[0]
        print("\n[%s] 用 %s （仅文件名，token 不打印）" % (name, os.path.basename(path)))
        try:
            a = load_auth(path)
            if not a["access"]:
                raise RuntimeError("解密后 accessToken 为空")
            status, raw = fn(a)
        except Exception as e:                                            # noqa: BLE001
            print("  !! 请求/解密失败: %s" % e)
            results[name] = None
            continue
        out = os.path.join(args.out_dir, name + "-models-raw.json")
        parsed, size, status = save_raw(out, status, raw, name)
        print("  HTTP %d  %d bytes  ->  %s" % (status, size, out))
        if parsed is None:
            print("  !! 响应不是合法 JSON（前 300 字节已存入文件，请人工看）")
            results[name] = None
            continue
        paths, hits = scan(parsed)
        results[name] = (paths, hits)
        report.append("=" * 70)
        report.append("平台: %s    HTTP %d    %d bytes" % (name, status, size))
        report.append("文件: %s" % out)
        report.append("顶层 keys: %s" % ", ".join(list(parsed)[:30]) if isinstance(parsed, dict) else "（数组/标量）")
        report.append("-- 字段路径全集（去重，共 %d 条）--" % len(paths))
        for p in sorted(x for x in paths if x):
            report.append("  " + p)
        report.append("-- 命中费用/倍率关键词的字段（共 %d 条）--" % len(hits))
        if not hits:
            report.append("  （无）")
        for p, v in sorted(set(hits)):
            report.append("  %s = %s" % (p, v))
        print("  字段路径 %d 条，费用关键词命中 %d 条" % (len(paths), len(hits)))
        for p, v in sorted(set(hits)):
            print("    * %s = %s" % (p, v))

    rp = os.path.join(args.out_dir, "field-scan.txt")
    with open(rp, "w", encoding="utf-8") as f:
        f.write("\n".join(report) + "\n")
    print("\n字段扫描报告: %s" % rp)
    print("（完整模型响应保存在 %s 下，token 未写入任何文件）" % args.out_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
