#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
数据清洗与脱敏流水线
使用 Polars Lazy API 进行高性能流式处理
"""

import time
import hashlib
import polars as pl
from pathlib import Path

# 记录开始时间
start_time = time.time()

input_file = "large_data.csv"
output_file = "clean_data.parquet"

print("=" * 60)
print("🚀 数据清洗与脱敏流水线启动")
print("=" * 60)

# 定义拼写错误修复映射
typo_fixes = {
    "clik": "click",
    "purchse": "purchase",
    "vew": "view",
    "logut": "logout",
}

# 使用 Polars Lazy API 进行流式处理
result = (
    pl.scan_csv(input_file)
    
    # 2. 剔除：过滤掉 event_id 为空的异常脏数据行
    .filter(pl.col("event_id").is_not_null() & (pl.col("event_id") != ""))
    
    # 3. 修复：标准化 event_type 拼写错误
    .with_columns(
        pl.col("event_type").replace_strict(typo_fixes, default=pl.col("event_type")).alias("event_type")
    )
    
    # 1. 脱敏：使用 SHA256 对 user_id 进行哈希脱敏
    .with_columns(
        pl.col("user_id")
        .map_elements(
            lambda x: hashlib.sha256(x.encode("utf-8")).hexdigest(),
            return_dtype=pl.Utf8
        )
        .alias("masked_user_id")
    )
    
    # 丢弃原始 user_id 列
    .drop("user_id")
    
    # 收集结果并写入 Parquet
    .collect()
)

# 持久化为 Parquet 格式
result.write_parquet(output_file, compression="snappy")

# 记录结束时间
end_time = time.time()
total_time = end_time - start_time

print("=" * 60)
print("✅ 清洗流水线作业完成")
print("=" * 60)

# 输出运行时长
print(f"\n⏱️  总运行时长：{total_time:.3f} 秒")

# 性能验证：统计清洗前后数据量
original_count = pl.scan_csv(input_file).collect().height
cleaned_count = result.height
removed_count = original_count - cleaned_count

print(f"\n📊 数据量统计:")
print(f"   原始数据量：{original_count:,} 条")
print(f"   清洗后数据量：{cleaned_count:,} 条")
print(f"   剔除异常数据：{removed_count:,} 条 ({removed_count/original_count*100:.4f}%)")

# 5. 感知对比：文件体积对比
csv_size = Path(input_file).stat().st_size
parquet_size = Path(output_file).stat().st_size
compression_ratio = (1 - parquet_size / csv_size) * 100

print(f"\n📁 文件体积对比:")
print(f"   large_data.csv:      {csv_size / 1024 / 1024:.2f} MB")
print(f"   clean_data.parquet:  {parquet_size / 1024 / 1024:.2f} MB")
print(f"   压缩率：{compression_ratio:.2f}% (节省 {csv_size / 1024 / 1024 - parquet_size / 1024 / 1024:.2f} MB)")

# 验证脱敏效果
print(f"\n🔐 脱敏验证:")
print(f"   masked_user_id 唯一值数量：{result['masked_user_id'].n_unique():,}")
print(f"   前 5 个脱敏 ID 示例:")
for id in result['masked_user_id'].head(5).to_list():
    print(f"      {id[:16]}...")

# 验证拼写修复
print(f"\n✅ 拼写修复验证:")
event_type_stats = result.group_by("event_type").agg(pl.len().alias("count")).sort("count", descending=True)
print(event_type_stats)

print("\n" + "=" * 60)
print("🎉 所有作业完成!")
print("=" * 60)
