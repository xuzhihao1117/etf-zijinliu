#!/usr/bin/env python3
"""
ETF 份额历史数据回填脚本
从上海证券交易所和深圳证券交易所获取历史 ETF 份额数据，
按标的汇总，建立初始数据文件。
"""

from __future__ import annotations

import json
import os
import sys
import datetime
import time
import traceback

import akshare as ak
import pandas as pd

# 导入 fetch_data 的核心逻辑
import importlib.util
spec = importlib.util.spec_from_file_location(
    "fetch_data",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "fetch_data.py")
)
fetch_data_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fetch_data_mod)

match_target = fetch_data_mod.match_target
aggregate_by_target = fetch_data_mod.aggregate_by_target
shares_to_yi = fetch_data_mod.shares_to_yi
fetch_sse_data = fetch_data_mod.fetch_sse_data
fetch_szse_data = fetch_data_mod.fetch_szse_data
load_data = fetch_data_mod.load_data
save_data = fetch_data_mod.save_data
fetch_target_nav_history = fetch_data_mod.fetch_target_nav_history
TARGET_KEYWORDS = fetch_data_mod.TARGET_KEYWORDS
EXCLUDE_KEYWORDS = fetch_data_mod.EXCLUDE_KEYWORDS

# 深交所报表单次返回最多 65535 行，约每交易日 700+ 条ETF，
# 60 天分段可确保数据不被截断。
CHUNK_DAYS = 60


def backfill_szse(start_date: str, end_date: str) -> dict[str, dict[str, float]]:
    """
    回填深交所历史数据。
    start_date/end_date: YYYYMMDD 格式
    深交所接口返回的报表有 65535 行上限（xls 限制），必须小分段查询，
    否则单个分段内靠后的日期会被整段截断，导致数据缺失。
    返回: {date_key(YYYY-MM-DD): {target: shares_yi}}
    """
    result = {}

    start = datetime.datetime.strptime(start_date, "%Y%m%d")
    end = datetime.datetime.strptime(end_date, "%Y%m%d")

    chunk_start = start
    while chunk_start <= end:
        chunk_end = min(chunk_start + datetime.timedelta(days=CHUNK_DAYS), end)
        chunk_start_str = chunk_start.strftime("%Y%m%d")
        chunk_end_str = chunk_end.strftime("%Y%m%d")

        print(f"正在回填深交所数据: {chunk_start_str} ~ {chunk_end_str}")

        try:
            df = ak.fund_scale_daily_szse(
                start_date=chunk_start_str,
                end_date=chunk_end_str,
                symbol="ETF"
            )
            if df is not None and len(df) > 0:
                for date_val, group in df.groupby("日期"):
                    date_key = pd.Timestamp(date_val).strftime("%Y-%m-%d")
                    aggregated = aggregate_by_target(group)
                    yi_data = {t: shares_to_yi(s) for t, s in aggregated.items()}
                    if yi_data:
                        result[date_key] = yi_data
                print(f"  获取到 {len(df)} 条数据，覆盖 {len(result)} 个日期")
            else:
                print("  未获取到数据")
        except Exception as e:
            print(f"  回填失败: {e}")

        chunk_start = chunk_end + datetime.timedelta(days=1)
        time.sleep(1)

    return result


def backfill_sse(start_date: str, end_date: str) -> dict[str, dict[str, float]]:
    """
    回填上交所历史数据。
    上交所API只支持单日查询，需要逐日循环。
    start_date/end_date: YYYYMMDD 格式
    返回: {date_key(YYYY-MM-DD): {target: shares_yi}}
    """
    result = {}

    start = datetime.datetime.strptime(start_date, "%Y%m%d")
    end = datetime.datetime.strptime(end_date, "%Y%m%d")

    current = start
    total_days = (end - start).days + 1
    processed = 0

    while current <= end:
        processed += 1
        # 跳过周末
        if current.weekday() >= 5:
            current += datetime.timedelta(days=1)
            continue

        date_api = current.strftime("%Y%m%d")
        date_key = current.strftime("%Y-%m-%d")

        if processed % 10 == 0:
            print(f"  [{processed}/{total_days}] 正在回填上交所数据: {date_api}")

        try:
            df = fetch_sse_data(date_api)
            if len(df) > 0:
                aggregated = aggregate_by_target(df)
                yi_data = {t: shares_to_yi(s) for t, s in aggregated.items()}
                if yi_data:
                    result[date_key] = yi_data
        except Exception as e:
            pass

        current += datetime.timedelta(days=1)
        time.sleep(0.3)

    return result


def backfill_lof_silver(start_date: str, end_date: str) -> dict[str, float]:
    """
    回填白银LOF(161226)的历史份额。
    白银LOF不在ETF报表中，需要单独查询深交所LOF报表。
    返回: {date_key(YYYY-MM-DD): shares_yi}
    """
    result = {}
    start = datetime.datetime.strptime(start_date, "%Y%m%d")
    end = datetime.datetime.strptime(end_date, "%Y%m%d")

    chunk_start = start
    while chunk_start <= end:
        chunk_end = min(chunk_start + datetime.timedelta(days=CHUNK_DAYS), end)
        try:
            df = ak.fund_scale_daily_szse(
                start_date=chunk_start.strftime("%Y%m%d"),
                end_date=chunk_end.strftime("%Y%m%d"),
                symbol="LOF",
            )
            if df is not None and len(df) > 0:
                codes = df["基金代码"].astype(str).str.zfill(6)
                sub = df[codes == "161226"]
                for _, row in sub.iterrows():
                    date_key = pd.Timestamp(row["日期"]).strftime("%Y-%m-%d")
                    result[date_key] = shares_to_yi(float(row["基金份额"]))
        except Exception as e:
            print(f"  白银LOF回填失败: {e}")
        chunk_start = chunk_end + datetime.timedelta(days=1)
        time.sleep(1)

    return result


def backfill_all(start_date: str, end_date: str, filepath: str = None):
    """
    回填所有历史数据，合并深交所和上交所。
    """
    if filepath is None:
        filepath = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "docs", "data", "etf_shares.json"
        )

    print(f"开始回填历史数据: {start_date} ~ {end_date}")
    print("=" * 50)

    # 先回填深交所
    print("\n[1/3] 回填深交所数据...")
    szse_data = backfill_szse(start_date, end_date)
    print(f"深交所回填完成，获取 {len(szse_data)} 个日期的数据")

    # 再回填上交所
    print("\n[2/3] 回填上交所数据...")
    sse_data = backfill_sse(start_date, end_date)
    print(f"上交所回填完成，获取 {len(sse_data)} 个日期的数据")

    # 白银LOF(161226)不在ETF报表中，单独回填
    print("\n[3/3] 回填白银LOF(161226)数据...")
    silver_data = backfill_lof_silver(start_date, end_date)
    print(f"白银LOF回填完成，获取 {len(silver_data)} 个日期的数据")

    # 合并数据（按日期先合并深交所+上交所+白银，再整体覆盖写入，保证可重复执行）
    print("\n合并数据...")
    data = load_data(filepath)

    combined = {}
    for date_key, target_data in szse_data.items():
        combined.setdefault(date_key, {}).update(target_data)
    for date_key, target_data in sse_data.items():
        day = combined.setdefault(date_key, {})
        for target, shares in target_data.items():
            day[target] = day.get(target, 0) + shares
    for date_key, shares in silver_data.items():
        combined.setdefault(date_key, {})["白银"] = shares

    for date_key, target_data in combined.items():
        day = data["records"].setdefault(date_key, {})
        for target, shares in target_data.items():
            day[target] = {"shares": shares, "nav": None, "aum": None}

    # 收集所有标的
    all_targets = set()
    for date_data in data["records"].values():
        all_targets.update(date_data.keys())

    # 回填每个标的的单位净值（使用历史净值逐日对齐，而非用最新净值近似）
    print(f"\n回填 {len(all_targets)} 个标的的历史单位净值...")
    date_keys = list(data["records"].keys())
    target_nav_history = {}
    for target in sorted(all_targets):
        hist = fetch_target_nav_history(target, date_keys=date_keys)
        if hist:
            target_nav_history[target] = hist
            print(f"  {target}: 获取到 {len(hist)} 个交易日的净值")
        else:
            print(f"  [warn] {target}: 未获取到历史净值")

    filled_nav = 0
    for date_key, date_data in data["records"].items():
        for target, rec in date_data.items():
            hist = target_nav_history.get(target)
            if not hist:
                continue
            nav = hist.get(date_key)
            if nav is None:
                continue
            if rec.get("nav") is None:
                rec["nav"] = round(nav, 4)
                filled_nav += 1
            # 份额或净值有更新时，始终重算 AUM
            if rec.get("shares") is not None and rec.get("nav") is not None:
                rec["aum"] = round(rec["shares"] * rec["nav"], 2)
    print(f"  共补全 {filled_nav} 条净值记录")

    # 按日期排序
    sorted_records = dict(sorted(data["records"].items()))
    data["records"] = sorted_records
    data["last_update"] = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    total_dates = len(data["records"])

    print(f"\n回填完成！")
    print(f"  总日期数: {total_dates}")
    print(f"  覆盖标的: {sorted(all_targets)}")

    save_data(filepath, data)
    print(f"数据已保存到 {filepath}")


if __name__ == "__main__":
    if len(sys.argv) >= 3:
        start = sys.argv[1]
        end = sys.argv[2]
    elif len(sys.argv) == 2:
        start = sys.argv[1]
        end = datetime.datetime.now().strftime("%Y%m%d")
    else:
        end = datetime.datetime.now().strftime("%Y%m%d")
        start_dt = datetime.datetime.now() - datetime.timedelta(days=90)
        start = start_dt.strftime("%Y%m%d")
        print(f"未指定日期范围，默认回填最近3个月: {start} ~ {end}")

    backfill_all(start, end)
