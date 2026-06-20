import polars as pl
import duckdb
import time

print("=" * 60)
print("24 小时行为频次分布分析（北京时间 UTC+8）")
print("=" * 60)

# ==================== 方法 1: Polars ====================
print("\n【方法 1: Polars API】")
print("-" * 40)

start = time.time()

df = pl.scan_csv("user_behavior_100M.csv", has_header=False)
df = df.with_columns([
    pl.col("column_4").alias("behavior_type"),
    pl.col("column_5").cast(pl.Int64).alias("timestamp")
])

# 提取小时（24 小时制）- 时间戳转为 datetime，然后转换到 Asia/Shanghai 时区
df = df.with_columns([
    pl.col("timestamp")
    .mul(1_000_000)
    .cast(pl.Datetime("us"))
    .dt.convert_time_zone("Asia/Shanghai")
    .dt.hour()
    .alias("hour")
])

# 筛选 pv 和 buy 行为，按小时统计
pv_hour = df.filter(pl.col("behavior_type") == "pv") \
    .group_by("hour").agg(pl.len().alias("pv_count")).sort("hour")

buy_hour = df.filter(pl.col("behavior_type") == "buy") \
    .group_by("hour").agg(pl.len().alias("buy_count")).sort("hour")

# 收集结果
pv_hour_df = pv_hour.collect()
buy_hour_df = buy_hour.collect()

# 合并结果
result = pv_hour_df.join(buy_hour_df, on="hour", how="full", suffix="_buy")
print(result)

# 找出购买高峰期
peak_hour = buy_hour_df.filter(pl.col("buy_count") == pl.col("buy_count").max())
print(f"\n购买高峰期：{peak_hour['hour'][0]}:00 - {peak_hour['hour'][0]+1}:00")
print(f"购买峰值：{peak_hour['buy_count'][0]:,} 次")

print(f"Polars 耗时：{time.time() - start:.2f} 秒")

# ==================== 方法 2: DuckDB ====================
print("\n【方法 2: DuckDB SQL】")
print("-" * 40)

start = time.time()

result_duckdb = duckdb.query("""
    SELECT 
        hour(to_timestamp(column4) AT TIME ZONE 'Asia/Shanghai') AS hour,
        COUNT(*) FILTER (WHERE column3 = 'pv') AS pv_count,
        COUNT(*) FILTER (WHERE column3 = 'buy') AS buy_count
    FROM read_csv_auto('user_behavior_100M.csv', header=false)
    WHERE column3 IN ('pv', 'buy')
    GROUP BY hour(to_timestamp(column4) AT TIME ZONE 'Asia/Shanghai')
    ORDER BY hour
""").df()

print(result_duckdb.to_string())

# 找出购买高峰期
peak_hour_duckdb = result_duckdb.loc[result_duckdb['buy_count'].idxmax()]
print(f"\n购买高峰期：{int(peak_hour_duckdb['hour'])}:00 - {int(peak_hour_duckdb['hour'])+1}:00")
print(f"购买峰值：{int(peak_hour_duckdb['buy_count']):,} 次")

print(f"DuckDB 耗时：{time.time() - start:.2f} 秒")

# ==================== 可视化文本图表 ====================
print("\n【24 小时行为分布可视化】")
print("-" * 40)

print("\n小时  |  PV (浏览) 柱状图  |  BUY (购买) 柱状图")
print("-" * 70)

max_pv = result_duckdb['pv_count'].max()
max_buy = result_duckdb['buy_count'].max()

for _, row in result_duckdb.iterrows():
    hour = int(row['hour'])
    pv = int(row['pv_count'])
    buy = int(row['buy_count'])
    
    pv_bar = '█' * int(pv / max_pv * 30)
    buy_bar = '█' * int(buy / max_buy * 30)
    
    pv_str = f"{pv:>12,}"
    buy_str = f"{buy:>10,}"
    
    print(f"{hour:02d}:00 | {pv_bar:<30} {pv_str} | {buy_bar:<30} {buy_str}")

print("\n" + "=" * 60)
print("结论")
print("=" * 60)
print(f"购买高峰期出现在 {int(peak_hour_duckdb['hour'])}:00 - {int(peak_hour_duckdb['hour'])+1}:00")
print(f"该时段购买行为达到 {int(peak_hour_duckdb['buy_count']):,} 次，为全天最高峰")
