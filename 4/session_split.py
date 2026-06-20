"""
使用 Pandas chunksize 逐块处理大型文件，实现基于时间阈值的会话切分
使用 pyarrow 分块读取和写入，避免内存溢出
"""
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path

# 配置参数
INPUT_FILE = Path(r"d:\vscode-demo\4\m1_final_clean.parquet")
OUTPUT_FILE = Path(r"d:\vscode-demo\4\m1_final_with_session.parquet")
TIMEOUT_SECONDS = 1800  # 30 分钟无操作视为新会话
BATCH_SIZE = 500000  # 每块处理的行数


def process_chunk(chunk: pd.DataFrame, prev_user_id, prev_timestamp, session_offset):
    """
    处理单个数据块，生成 session_id
    """
    # 按 user_id 和 timestamp 排序
    chunk = chunk.sort_values(['user_id', 'timestamp']).reset_index(drop=True)
    
    # 计算时间差
    chunk['prev_timestamp'] = chunk.groupby('user_id')['timestamp'].shift(1)
    
    # 判断是否为新会话起点
    chunk['is_new_session'] = (
        chunk['prev_timestamp'].isna() | 
        (chunk['timestamp'] - chunk['prev_timestamp'] > TIMEOUT_SECONDS)
    )
    
    # 处理跨块边界
    if len(chunk) > 0 and prev_user_id is not None:
        first_row = chunk.iloc[0]
        if first_row['user_id'] == prev_user_id:
            time_diff = first_row['timestamp'] - prev_timestamp
            if time_diff <= TIMEOUT_SECONDS:
                chunk.loc[0, 'is_new_session'] = False
    
    # 生成 session_id
    chunk['session_id'] = chunk['is_new_session'].cumsum() + session_offset
    
    # 清理临时列
    chunk = chunk.drop(columns=['prev_timestamp', 'is_new_session'])
    
    # 获取最后一行信息
    if len(chunk) > 0:
        last_row = chunk.iloc[-1]
        return chunk, last_row['user_id'], last_row['timestamp'], int(last_row['session_id'])
    else:
        return chunk, prev_user_id, prev_timestamp, session_offset


def main():
    print(f"读取文件：{INPUT_FILE}")
    
    # 使用 pyarrow 分块读取 parquet
    parquet_file = pq.ParquetFile(INPUT_FILE)
    
    total_rows = parquet_file.metadata.num_rows
    print(f"总行数：{total_rows:,}")
    print(f"批大小：{BATCH_SIZE:,}")
    
    prev_user_id = None
    prev_timestamp = None
    session_offset = 0
    
    # 创建 ParquetWriter 用于流式写入
    writer = None
    schema = None
    
    chunk_num = 0
    rows_processed = 0
    
    for batch in parquet_file.iter_batches(batch_size=BATCH_SIZE):
        chunk_num += 1
        
        # 转换为 pandas
        chunk = batch.to_pandas()
        rows_processed += len(chunk)
        
        if chunk_num % 10 == 0 or rows_processed >= total_rows:
            print(f"处理块 {chunk_num} ({len(chunk):,} 行)，累计 {rows_processed:,} / {total_rows:,} 行")
        
        # 处理当前块
        chunk, prev_user_id, prev_timestamp, session_offset = process_chunk(
            chunk, prev_user_id, prev_timestamp, session_offset
        )
        
        # 转换为 arrow 表
        table = pa.Table.from_pandas(chunk, preserve_index=False)
        
        # 初始化 writer 和 schema
        if writer is None:
            schema = table.schema
            writer = pq.ParquetWriter(OUTPUT_FILE, schema, compression='snappy')
        
        # 写入当前块
        writer.write_table(table)
        
        # 释放内存
        del chunk
        del table
    
    if writer:
        writer.close()
    
    print(f"\n完成！结果保存到：{OUTPUT_FILE}")
    
    # 验证结果
    result_file = pq.ParquetFile(OUTPUT_FILE)
    print(f"输出文件总行数：{result_file.metadata.num_rows:,}")


if __name__ == "__main__":
    main()
