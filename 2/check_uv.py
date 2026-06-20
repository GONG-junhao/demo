import polars as pl
import duckdb
import time

print("=" * 60)
print("独立访客（UV）统计")
print("=" * 60)

# ==================== 方法 1: Polars ====================
print("\n【方法 1: Polars API】")
print("-" * 40)

start = time.time()

df = pl.scan_csv("user_behavior_100M.csv", has_header=False)
df = df.with_columns([
    pl.col("column_1").alias("user_id")
])

# 计算独立访客数
uv_polars = df.select(pl.col("user_id").n_unique()).collect()
print(f"独立访客数（UV）: {uv_polars[0, 0]:,}")
print(f"Polars 耗时：{time.time() - start:.2f} 秒")

# ==================== 方法 2: DuckDB ====================
print("\n【方法 2: DuckDB SQL】")
print("-" * 40)

start = time.time()

uv_duckdb = duckdb.query("""
    SELECT COUNT(DISTINCT column_1) AS uv
    FROM read_csv_auto('user_behavior_100M.csv', header=false, columns={
        'column_1': 'INTEGER',
        'column_2': 'INTEGER', 
        'column_3': 'INTEGER',
        'column_4': 'VARCHAR',
        'column_5': 'INTEGER'
    })
""").df()

print(f"独立访客数（UV）: {uv_duckdb['uv'][0]:,}")
print(f"DuckDB 耗时：{time.time() - start:.2f} 秒")

# ==================== 补充统计 ====================
print("\n【补充统计】")
print("-" * 40)

# 总行为数
total_actions = duckdb.query("""
    SELECT COUNT(*) AS total
    FROM read_csv_auto('user_behavior_100M.csv', header=false)
""").df()

# 人均行为数
uv = uv_duckdb['uv'][0]
total = total_actions['total'][0]
avg_actions = total / uv

print(f"总行为数：{total:,}")
print(f"独立访客数（UV）: {uv:,}")
print(f"人均行为数：{avg_actions:.2f} 次/用户")

print("\n" + "=" * 60)
