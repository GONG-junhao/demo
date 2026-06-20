"""
从 UserBehavior.csv 采样数据并构造二分类标签（序列预测版本 v3）
============================================================
新任务定义：
  - 对每条 pv/cart/fav 行为，预测该用户在未来 WINDOW_MINUTES 分钟内
    是否会对同一物品产生 buy 行为
  - 正样本: 当前行为是 pv/cart/fav，且未来窗口内有同一 (user_id, item_id) 的 buy
  - 负样本: 当前行为是 pv/cart/fav，但未来窗口内没有 buy

使用 pandas merge_asof 实现（更稳定的 API）。
"""

import pandas as pd
import numpy as np
import os
import pathlib

# 配置
BASE_DIR = pathlib.Path(__file__).parent.parent
INPUT_FILE = str(BASE_DIR / "6" / "UserBehavior.csv")
OUTPUT_FILE = str(BASE_DIR / "7" / "training_sample_20k.parquet")
INITIAL_SAMPLE = 500000  # 先采样 50 万条作为处理池
FINAL_SAMPLE_SIZE = 20000  # 最终采样2万条
POSITIVE_RATIO = 0.5  # 正负样本比例各50%
WINDOW_MINUTES = 30   # 预测窗口：未来 30 分钟
WINDOW_SECONDS = WINDOW_MINUTES * 60

# CSV 列名映射（无表头）
CSV_COLUMNS = ["user_id", "item_id", "category_id", "behavior_type", "timestamp"]


def extract_sample():
    print(f"[INFO] 正在读取文件 {INPUT_FILE}...")

    # 使用 pandas 读取（分块读取避免内存溢出）
    df = pd.read_csv(
        INPUT_FILE,
        header=None,
        names=CSV_COLUMNS,
        dtype=str,
        nrows=INITIAL_SAMPLE  # 直接限制读取行数
    )
    print(f"[OK] 读取完成，总行数: {len(df):,}")

    # 转换 timestamp 为整数
    df["timestamp"] = pd.to_numeric(df["timestamp"], errors="coerce").astype("Int64")

    # ==================================================
    # 步骤1: 分离 buy 和非 buy 事件
    # ==================================================
    buy_events = df[df["behavior_type"] == "buy"][["user_id", "item_id", "timestamp", "behavior_type"]].copy()
    candidate_df = df[df["behavior_type"] != "buy"].copy()

    print(f"[STAT] buy 事件数: {len(buy_events):,}")
    print(f"[STAT] 候选样本 (pv/cart/fav): {len(candidate_df):,}")

    # ==================================================
    # 步骤2: 使用 merge_asof 标记正负样本
    # ==================================================
    print(f"\n[STEP] 标记正负样本（未来 {WINDOW_MINUTES} 分钟内是否有 buy）...")

    # 排序（merge_asof 要求按 key 排序）
    buy_events = buy_events.sort_values("timestamp").reset_index(drop=True)
    candidate_df = candidate_df.sort_values("timestamp").reset_index(drop=True)

    # 对每个 (user_id, item_id) 组进行 merge_asof
    # 由于 merge_asof 不支持多组 by，需要分组处理
    # 优化：先获取有 buy 事件的 (user_id, item_id) 组合
    buy_groups = set(zip(buy_events["user_id"], buy_events["item_id"]))

    # 分离有 buy 和无 buy 的候选
    has_buy_mask = candidate_df.apply(
        lambda row: (row["user_id"], row["item_id"]) in buy_groups, axis=1
    )
    candidate_with_buy = candidate_df[has_buy_mask].copy()
    candidate_without_buy = candidate_df[~has_buy_mask].copy()

    print(f"   有 buy 历史的 (user,item) 组合候选: {len(candidate_with_buy):,}")
    print(f"   无 buy 历史的候选（直接标记为负样本）: {len(candidate_without_buy):,}")

    # 对候选分组处理 - 使用简单的二分查找替代 merge_asof
    import bisect

    results = []

    # 按 (user_id, item_id) 分组
    grouped = candidate_with_buy.groupby(["user_id", "item_id"])
    buy_grouped = buy_events.groupby(["user_id", "item_id"])

    # 构建 buy 时间戳字典：key=(user_id, item_id), value=sorted list of timestamps
    buy_ts_dict = {}
    for key, group in buy_grouped:
        buy_ts_dict[key] = sorted(group["timestamp"].tolist())

    total = len(grouped)
    processed = 0
    for (uid, iid), cand_group in grouped:
        cand_group = cand_group.sort_values("timestamp").reset_index(drop=True)

        if (uid, iid) in buy_ts_dict:
            buy_timestamps = buy_ts_dict[(uid, iid)]
            labels = []

            for ts in cand_group["timestamp"]:
                # 使用二分查找找到未来第一条 buy
                idx = bisect.bisect_right(buy_timestamps, ts)
                if idx < len(buy_timestamps):
                    next_buy_ts = buy_timestamps[idx]
                    if next_buy_ts - ts <= WINDOW_SECONDS:
                        labels.append(1)
                    else:
                        labels.append(0)
                else:
                    labels.append(0)

            cand_group = cand_group.copy()
            cand_group["label"] = labels
            merged = cand_group
        else:
            cand_group = cand_group.copy()
            cand_group["label"] = 0
            merged = cand_group

        results.append(merged)
        processed += 1
        if processed % 1000 == 0:
            print(f"   处理进度: {processed}/{total} 组")

    # 合并结果
    sample_with_labels = pd.concat(results, ignore_index=True)

    # 添加无 buy 历史的候选（label=0）
    candidate_without_buy["label"] = 0
    sample_df = pd.concat([sample_with_labels, candidate_without_buy], ignore_index=True)

    # 统计
    pos_count = int((sample_df["label"] == 1).sum())
    neg_count = int((sample_df["label"] == 0).sum())
    print(f"\n[STAT] 正样本 (未来有buy): {pos_count:,}")
    print(f"[STAT] 负样本 (未来无buy): {neg_count:,}")
    print(f"[STAT] 正样本率: {pos_count / len(sample_df) * 100:.2f}%")

    # 验证：确保没有 buy 行为混入
    buy_in_sample = int((sample_df["behavior_type"] == "buy").sum())
    print(f"[CHECK] 样本中 buy 行为数: {buy_in_sample} (应为 0)")

    # ==================================================
    # 步骤3: 分层采样
    # ==================================================
    print(f"\n[SAMPLE] 最终采样计划: 总共 {FINAL_SAMPLE_SIZE:,} 条")

    pos_sample_count = int(FINAL_SAMPLE_SIZE * POSITIVE_RATIO)
    neg_sample_count = FINAL_SAMPLE_SIZE - pos_sample_count
    print(f"   正样本采样: {pos_sample_count:,}")
    print(f"   负样本采样: {neg_sample_count:,}")

    positive_df = sample_df[sample_df["label"] == 1]
    negative_df = sample_df[sample_df["label"] == 0]

    actual_pos = min(pos_sample_count, len(positive_df))
    actual_neg = min(neg_sample_count, len(negative_df))

    if actual_pos == 0:
        print("\n[WARN] 正样本数量为 0，尝试增大初始采样或调整窗口时间...")
        print("   建议: 增加 INITIAL_SAMPLE 或增大 WINDOW_MINUTES")
        return

    positive_sample = positive_df.sample(n=actual_pos, random_state=42)
    negative_sample = negative_df.sample(n=actual_neg, random_state=42)

    # 合并
    sample_df = pd.concat([positive_sample, negative_sample], ignore_index=True)

    # 打乱顺序
    sample_df = sample_df.sample(frac=1, random_state=42).reset_index(drop=True)

    # 提取时间特征
    sample_df["hour"] = (sample_df["timestamp"] % 1000000 // 10000).astype(int)
    sample_df["day"] = (sample_df["timestamp"] // 100000000).astype(int)

    # 确保输出目录存在
    os.makedirs(os.path.dirname(OUTPUT_FILE) if os.path.dirname(OUTPUT_FILE) else ".", exist_ok=True)

    # 转换为 polars 保存为 parquet
    import polars as pl
    sample_pl = pl.from_pandas(sample_df)
    sample_pl.write_parquet(OUTPUT_FILE)

    print(f"\n[OK] 采样完成! 已保存到: {OUTPUT_FILE}")
    print(f"   采样数据行数: {len(sample_df):,}")
    print(f"   采样数据字段: {list(sample_df.columns)}")
    print(f"\n[STAT] 采样数据标签分布:")
    for label, count in sample_df["label"].value_counts().items():
        label_name = "正样本 (未来有buy)" if label == 1 else "负样本 (未来无buy)"
        print(f"   {label_name}: {count:,}")

    print(f"\n[STAT] behavior_type 分布:")
    for bt, count in sample_df["behavior_type"].value_counts().items():
        print(f"   {bt}: {count:,}")

    # 最终验证
    final_buy_count = int((sample_df["behavior_type"] == "buy").sum())
    if final_buy_count > 0:
        print(f"\n[ERROR] 最终样本中仍有 {final_buy_count} 条 buy 行为！数据泄露未修复！")
    else:
        print(f"\n[OK] 验证通过：样本中无 buy 行为，无数据泄露")


if __name__ == "__main__":
    extract_sample()