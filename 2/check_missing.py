import polars as pl

print("=== 缺失值探查报告 ===\n")

# 读取数据（使用 Lazy API 处理大文件）
df = pl.scan_csv("user_behavior_100M.csv", has_header=False)

# 添加列名
df = df.with_columns([
    pl.col("column_1").alias("user_id"),
    pl.col("column_2").alias("item_id"),
    pl.col("column_3").alias("category_id"),
    pl.col("column_4").alias("behavior_type"),
    pl.col("column_5").alias("timestamp")
])

# 收集结果
data = df.collect()

# 1. 检查 Null 值
print("【1】Null 值统计")
print("-" * 40)
null_counts = data.select([
    pl.col("user_id").null_count().alias("user_id_null"),
    pl.col("behavior_type").null_count().alias("behavior_type_null")
])
print(f"user_id Null 数量：{null_counts['user_id_null'][0]:,}")
print(f"behavior_type Null 数量：{null_counts['behavior_type_null'][0]:,}")

# 2. 检查空字符串
print("\n【2】空字符串统计")
print("-" * 40)
empty_user_id = data.filter(pl.col("user_id").cast(pl.Utf8).str.strip_chars() == "").height
empty_behavior = data.filter(pl.col("behavior_type").cast(pl.Utf8).str.strip_chars() == "").height
print(f"user_id 空字符串数量：{empty_user_id:,}")
print(f"behavior_type 空字符串数量：{empty_behavior:,}")

# 3. 检查异常值（user_id 为负数或 0）
print("\n【3】user_id 异常值统计")
print("-" * 40)
invalid_user_id = data.filter((pl.col("user_id") <= 0) | pl.col("user_id").is_nan()).height
print(f"user_id <= 0 或 NaN 数量：{invalid_user_id:,}")

# 4. 检查 behavior_type 的唯一值
print("\n【4】behavior_type 唯一值分布")
print("-" * 40)
behavior_dist = data.group_by("behavior_type").agg(pl.len().alias("count")).sort("count", descending=True)
print(behavior_dist)

# 5. 总体数据量
print("\n【5】总体统计")
print("-" * 40)
total_rows = data.height
print(f"总行数：{total_rows:,}")
print(f"user_id 缺失率：{null_counts['user_id_null'][0] / total_rows * 100:.6f}%")
print(f"behavior_type 缺失率：{null_counts['behavior_type_null'][0] / total_rows * 100:.6f}%")
