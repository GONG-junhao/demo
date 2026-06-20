"""
移除 Parquet 文件中的冗余列（column_1 到 column_5）
"""

import polars as pl
import time
from pathlib import Path

input_file = r"d:\vscode-demo\4\m1_final_clean.parquet"
output_file = r"d:\vscode-demo\4\m1_final_clean_optimized.parquet"

print(f"📖 读取文件：{input_file}")
start = time.time()

# 使用 Lazy API 流式读取
df = pl.scan_parquet(input_file)

# 查看当前列
print(f"📋 当前列：{df.collect_schema().names()}")

# 移除冗余的 column_* 列，只保留业务列
cols_to_keep = ['user_id', 'item_id', 'category_id', 'behavior_type', 'timestamp', 'session_id']
print(f"✅ 保留列：{cols_to_keep}")

df_optimized = df.select(cols_to_keep)

# 使用 Snappy 压缩（平衡速度和大小）写入
print("🔄 开始写入...")
df_optimized.sink_parquet(
    output_file,
    compression="snappy",
    statistics=True,
)

elapsed = time.time() - start
print(f"✅ 完成！耗时：{elapsed:.2f} 秒")

# 检查文件大小
input_size = Path(input_file).stat().st_size / (1024**3)
output_size = Path(output_file).stat().st_size / (1024**3)
reduction = (1 - output_size / input_size) * 100

print(f"\n📊 结果：")
print(f"   原始大小：{input_size:.2f} GB")
print(f"   优化后大小：{output_size:.2f} GB")
print(f"   减少：{reduction:.1f}%")
print(f"   节省空间：{input_size - output_size:.2f} GB")
