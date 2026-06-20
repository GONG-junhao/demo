import polars as pl
import duckdb
from datetime import datetime

print("=" * 60)
print("Timestamp 时间范围探查")
print("=" * 60)

# ==================== 方法 1: Polars ====================
print("\n【方法 1: Polars API】")
print("-" * 40)

df = pl.scan_csv("user_behavior_100M.csv", has_header=False)
df = df.with_columns([
    pl.col("column_5").alias("timestamp")
])

# 获取最小值、最大值
stats = df.select([
    pl.col("timestamp").min().alias("min_ts"),
    pl.col("timestamp").max().alias("max_ts"),
    pl.col("timestamp").null_count().alias("null_count")
]).collect()

min_ts = stats['min_ts'][0]
max_ts = stats['max_ts'][0]
null_count = stats['null_count'][0]

print(f"最小 timestamp: {min_ts:,}")
print(f"最大 timestamp: {max_ts:,}")
print(f"Null 值数量：{null_count:,}")

# 转换为人类可读日期（只转换有效范围内的时间戳）
# 有效范围：2010-01-01 到 2030-12-31
ts_2010 = 1262304000  # 2010-01-01 00:00:00
ts_2030 = 1893456000  # 2030-12-31 23:59:59

valid_df = df.filter((pl.col("timestamp") >= ts_2010) & (pl.col("timestamp") <= ts_2030))
valid_stats = valid_df.select([
    pl.col("timestamp").min().alias("min_ts"),
    pl.col("timestamp").max().alias("max_ts")
]).collect()

if valid_stats['min_ts'][0]:
    min_ts_valid = valid_stats['min_ts'][0]
    max_ts_valid = valid_stats['max_ts'][0]
    min_date = datetime.fromtimestamp(min_ts_valid)
    max_date = datetime.fromtimestamp(max_ts_valid)
    
    print(f"\n【有效时间戳范围】")
    print(f"最小日期：{min_date.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"最大日期：{max_date.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"数据年份：{min_date.year} 年")
    if min_date.year == max_date.year:
        print(f"  → 数据集中在 {min_date.year} 年")
    else:
        print(f"  → 数据跨越 {min_date.year} 年 至 {max_date.year} 年")

# ==================== 异常值检查 ====================
print("\n【异常时间戳检查】")
print("-" * 40)

# 1970 年异常值（timestamp 0~31535999）
invalid_1970 = df.filter((pl.col("timestamp") >= 0) & (pl.col("timestamp") < 31536000)).collect().height
print(f"1970 年的数据量（timestamp 0~31535999）: {invalid_1970:,}")

# 负数时间戳
negative_ts = df.filter(pl.col("timestamp") < 0).collect().height
print(f"负数 timestamp 数量：{negative_ts:,}")

# 2000 年之前的数据
ts_2000 = 946684800  # 2000-01-01 00:00:00
before_2000 = df.filter(pl.col("timestamp") < ts_2000).collect().height
print(f"2000 年之前的数据量：{before_2000:,}")

# 2030 年之后的数据（未来时间）
after_2030 = df.filter(pl.col("timestamp") > ts_2030).collect().height
print(f"2030 年之后的数据量（未来时间）: {after_2030:,}")

# 统计有效数据量
total_rows = df.collect().height
valid_rows = total_rows - negative_ts - invalid_1970 - after_2030
print(f"\n总行数：{total_rows:,}")
print(f"有效数据行数：{valid_rows:,} ({valid_rows/total_rows*100:.2f}%)")

# ==================== 方法 2: DuckDB ====================
print("\n\n【方法 2: DuckDB SQL】")
print("-" * 40)

result = duckdb.query("""
    SELECT 
        MIN(column_5) as min_ts,
        MAX(column_5) as max_ts,
        COUNT(*) FILTER (WHERE column_5 >= 0 AND column_5 < 31536000) as count_1970,
        COUNT(*) FILTER (WHERE column_5 < 0) as count_negative,
        COUNT(*) FILTER (WHERE column_5 < 946684800) as count_before_2000,
        COUNT(*) FILTER (WHERE column_5 > 1893456000) as count_after_2030,
        COUNT(*) FILTER (WHERE column_5 >= 1262304000 AND column_5 <= 1893456000) as count_valid
    FROM read_csv_auto('user_behavior_100M.csv', header=false, columns={
        'column_1': 'INTEGER',
        'column_2': 'INTEGER', 
        'column_3': 'INTEGER',
        'column_4': 'VARCHAR',
        'column_5': 'INTEGER'
    })
""").df()

print(f"原始最小 timestamp: {result['min_ts'][0]:,}")
print(f"原始最大 timestamp: {result['max_ts'][0]:,}")
print(f"1970 年数据量：{result['count_1970'][0]:,}")
print(f"负数 timestamp: {result['count_negative'][0]:,}")
print(f"2000 年之前：{result['count_before_2000'][0]:,}")
print(f"2030 年之后：{result['count_after_2030'][0]:,}")
print(f"有效数据行数：{result['count_valid'][0]:,}")

# DuckDB 直接转换日期（只转换有效范围）
date_result = duckdb.query("""
    SELECT 
        strftime(to_timestamp(MIN(column5)), '%Y-%m-%d %H:%M:%S') as min_date,
        strftime(to_timestamp(MAX(column5)), '%Y-%m-%d %H:%M:%S') as max_date
    FROM read_csv_auto('user_behavior_100M.csv', header=false, columns={
        'column1': 'INTEGER',
        'column2': 'INTEGER', 
        'column3': 'INTEGER',
        'column4': 'VARCHAR',
        'column5': 'INTEGER'
    })
    WHERE column5 >= 1262304000 AND column5 <= 1893456000
""").df()

print(f"\n【有效时间戳范围】")
print(f"最小日期：{date_result['min_date'][0]}")
print(f"最大日期：{date_result['max_date'][0]}")

print("\n" + "=" * 60)
print("结论")
print("=" * 60)
if result['count_negative'][0] > 0 or result['count_1970'][0] > 0 or result['count_after_2030'][0] > 0:
    print("⚠ 发现异常时间戳数据！")
    print(f"  - 负数时间戳：{result['count_negative'][0]:,} 行")
    print(f"  - 1970 年时间戳：{result['count_1970'][0]:,} 行")
    print(f"  - 2030 年之后（未来时间）: {result['count_after_2030'][0]:,} 行")
else:
    print("✓ 不存在 1970 年 Unix 时间戳归零的无效日志")
    print("✓ 不存在负数时间戳")

print(f"✓ 数据年份：{date_result['min_date'][0][:4]} 年")
