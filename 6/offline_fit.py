"""
离线 Fit 脚本：从主数据集提取数值字段并拟合预处理 Pipeline
===========================================================
功能：
  - 从主数据集 user_behavior_100M.csv 的前 N 行提取数值型字段（category_id, timestamp, session_id_num, behavior_type）
  - 执行 preprocess_pipe.fit_transform(X_train) 锁定均值与标准差等统计常数
  - 保存拟合后的 Pipeline 到文件（pickle 格式）供 consumer.py 使用
  - 保存统计常量到 JSON 文件

使用方式：
  python 6/offline_fit.py --n-sample 10000 --output pipeline.pkl --stats pipeline_stats.json

示例:
  python 6/offline_fit.py                           # 默认使用 10000 行
  python 6/offline_fit.py --n-sample 50000          # 使用 50000 行
  python 6/offline_fit.py --n-sample 100000 --output my_pipeline.pkl --stats my_stats.json

集成说明：
  - 拟合的 Pipeline 可直接被 consumer.py 加载使用
  - 与 consumer.py 中的 PreprocessingPipeline 结构完全一致
  - 统计常量（均值、标准差）保存在 JSON 中便于验证
"""

import json
import argparse
import pickle
import numpy as np
import pandas as pd
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional, Tuple


# ============================================================
# 1. 从数据文件构建事件列表（支持 CSV 和 Parquet 格式）
# ============================================================

def data_to_events(data_path: str, n_samples: int = 10000) -> List[Dict]:
    """
    从数据文件（CSV 或 Parquet）的前 N 行转换为事件列表
    
    Parameters
    ----------
    data_path : str
        数据文件路径（支持 CSV 和 Parquet）
    n_samples : int
        采样行数
        
    Returns
    -------
    List[Dict]
        事件列表
    """
    # 自动检测文件格式
    is_parquet = data_path.endswith('.parquet') or data_path.endswith('.pq')
    
    if is_parquet:
        print(f"📖 读取 Parquet 文件: {data_path}")
        # 读取前 N 行
        df = pd.read_parquet(data_path)
        if n_samples > 0 and len(df) > n_samples:
            df = df.head(n_samples)
    else:
        print(f"📖 读取 CSV 文件: {data_path}")
        print(f"📊 采样前 {n_samples} 行数据")
        
        # 定义列名（CSV 无表头，实际顺序: user_id, item_id, category_id, behavior_type, timestamp）
        csv_columns = ['user_id', 'item_id', 'category_id', 'behavior_type', 'timestamp']
        
        # 只读取前 N 行
        df = pd.read_csv(
            data_path,
            names=csv_columns,
            delimiter=',',
            nrows=n_samples,
            usecols=['user_id', 'item_id', 'category_id', 'behavior_type', 'timestamp'],
            dtype={
                'user_id': str,
                'item_id': str,
                'category_id': str,
                'behavior_type': str,
                'timestamp': str
            },
            engine='python'
        )
    
    print(f"✅ 读取了 {len(df)} 行数据")
    print(f"📋 列名: {df.columns.tolist()}")
    
    # 转换为事件列表（与 consumer.py 中 FeatureExtractor.extract 输入格式一致）
    events = []
    for _, row in df.iterrows():
        # Parquet 文件有 session_id 列，CSV 没有
        session_id = str(row['session_id']) if 'session_id' in df.columns and pd.notna(row.get('session_id')) else str(row['user_id']) if pd.notna(row.get('user_id')) else '0'
        
        event = {
            'user_id': str(row['user_id']) if pd.notna(row['user_id']) else '0',
            'item_id': str(row['item_id']) if pd.notna(row['item_id']) else '0',
            'category_id': str(row['category_id']) if pd.notna(row['category_id']) else '0',
            'behavior_type': str(row['behavior_type']) if pd.notna(row['behavior_type']) else 'view',
            'timestamp': str(row['timestamp']) if pd.notna(row['timestamp']) else '0',
            'session_id': session_id
        }
        events.append(event)
    
    print(f"📐 转换了 {len(events)} 条事件记录")
    print(f"📋 事件字段: {list(events[0].keys()) if events else '无'}")
    
    return events


# ============================================================
# 2. 从 consumer.py 导入 PreprocessingPipeline
# ============================================================

# 动态导入 consumer.py 中的 PreprocessingPipeline 类
import sys
import os
sys.path.insert(0, os.path.dirname(__file__))

from consumer import PreprocessingPipeline


# ============================================================
# 3. 离线 Fit 函数
# ============================================================

def offline_fit(
    csv_path: str,
    n_samples: int = 10000,
    output_pickle: str = "pipeline.pkl",
    output_stats: str = "pipeline_stats.json"
) -> Dict:
    """
    离线拟合预处理 Pipeline
    
    Parameters
    ----------
    csv_path : str
        CSV 数据文件路径
    n_samples : int
        采样行数
    output_pickle : str
        保存的 Pipeline pickle 文件路径
    output_stats : str
        保存的统计常量 JSON 文件路径
        
    Returns
    -------
    Dict
        拟合统计信息
    """
    print("=" * 80)
    print("🔧 离线 Fit：拟合预处理 Pipeline")
    print("=" * 80)
    
    # 步骤1：从数据文件转换为事件列表
    events = data_to_events(csv_path, n_samples)
    
    if not events:
        raise ValueError("未能从数据文件中提取到事件数据")
    
    # 步骤2：构建并拟合 Pipeline
    print(f"\n🔧 构建预处理 Pipeline...")
    pipeline = PreprocessingPipeline()
    
    print(f"🎯 执行 preprocess_pipeline.fit_transform(events)...")
    
    # 使用 fit_transform 拟合并转换
    feature_matrix = pipeline.fit_transform(events)
    
    print(f"✅ Pipeline 拟合完成")
    print(f"📊 特征矩阵形状: {feature_matrix.shape}")
    
    # 步骤3：提取并保存统计常量
    stats = {
        'numerical': {
            'imputer_strategy': 'median',
            'features': pipeline.numerical_cols,
            'medians': pipeline.numerical_imputer.statistics_.tolist(),
            'scaler': {
                'mean': pipeline.numerical_scaler.mean_.tolist(),
                'scale': pipeline.numerical_scaler.scale_.tolist(),
                'var': pipeline.numerical_scaler.var_.tolist(),
                'n_samples': int(pipeline.numerical_scaler.n_samples_seen_)
            }
        },
        'time': {
            'hour': {
                'mean': pipeline.hour_scaler.mean_.tolist(),
                'scale': pipeline.hour_scaler.scale_.tolist()
            },
            'day': {
                'mean': pipeline.day_scaler.mean_.tolist(),
                'scale': pipeline.day_scaler.scale_.tolist()
            }
        },
        'categorical': {
            'imputer_strategy': 'most_frequent',
            'categories': [list(cat) for cat in pipeline.categorical_encoder.categories_],
            'feature_names': pipeline.categorical_cols
        },
        'n_samples': n_samples,
        'csv_path': csv_path,
        'fitted_at': datetime.now(timezone(timedelta(hours=8))).isoformat()
    }
    
    # 步骤4：保存 Pipeline 和统计常量
    print(f"\n💾 保存 Pipeline 到: {output_pickle}")
    with open(output_pickle, 'wb') as f:
        pickle.dump(pipeline, f)
    
    print(f"💾 保存统计常量到: {output_stats}")
    with open(output_stats, 'w', encoding='utf-8') as f:
        json.dump(stats, f, indent=2, ensure_ascii=False)
    
    # 步骤5：打印统计信息
    print("\n" + "=" * 80)
    print("📊 拟合统计常量")
    print("=" * 80)
    print(f"\n数值特征 (numerical):")
    print(f"  特征: {pipeline.numerical_cols}")
    print(f"  中位数: {[f'{v:.4f}' for v in pipeline.numerical_imputer.statistics_]}")
    print(f"  均值: {[f'{v:.4f}' for v in pipeline.numerical_scaler.mean_]}")
    print(f"  标准差: {[f'{v:.4f}' for v in pipeline.numerical_scaler.scale_]}")
    
    print(f"\n时间特征 (time):")
    print(f"  小时 - 均值: {[f'{v:.4f}' for v in pipeline.hour_scaler.mean_]}, 标准差: {[f'{v:.4f}' for v in pipeline.hour_scaler.scale_]}")
    print(f"  星期 - 均值: {[f'{v:.4f}' for v in pipeline.day_scaler.mean_]}, 标准差: {[f'{v:.4f}' for v in pipeline.day_scaler.scale_]}")
    
    print(f"\n类别特征 (categorical):")
    print(f"  特征: {pipeline.categorical_cols}")
    print(f"  类别: {[list(cat) for cat in pipeline.categorical_encoder.categories_]}")
    
    print(f"\n📈 统计摘要:")
    print(f"  采样行数: {n_samples:,}")
    print(f"  特征矩阵形状: {feature_matrix.shape}")
    print(f"  拟合时间: {stats['fitted_at']}")
    
    print("\n" + "=" * 80)
    print("✅ 离线 Fit 完成")
    print("=" * 80)
    
    return stats


# ============================================================
# 4. 主流程
# ============================================================

def main():
    """主流程"""
    parser = argparse.ArgumentParser(
        description='离线 Fit：从主数据集提取数值字段并拟合预处理 Pipeline',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python 6/offline_fit.py                           # 默认使用 10000 行
  python 6/offline_fit.py --n-sample 50000          # 使用 50000 行
  python 6/offline_fit.py --n-sample 100000 --output my_pipeline.pkl --stats my_stats.json
        """
    )
    parser.add_argument('--data-file', type=str,
                       default='d:/vscode-demo/6/UserBehavior.csv',
                       help='数据文件路径（支持 CSV 和 Parquet 格式）')
    parser.add_argument('--n-sample', type=int, default=10000,
                       help='从数据集前 N 行提取特征（默认: 10000）')
    parser.add_argument('--output', type=str, default='pipeline.pkl',
                       help='保存的 Pipeline pickle 文件路径（默认: pipeline.pkl）')
    parser.add_argument('--stats', type=str, default='pipeline_stats.json',
                       help='保存的统计常量 JSON 文件路径（默认: pipeline_stats.json）')

    args = parser.parse_args()

    # 执行离线 Fit
    stats = offline_fit(
        csv_path=args.data_file,
        n_samples=args.n_sample,
        output_pickle=args.output,
        output_stats=args.stats
    )
    
    print(f"\n💡 提示: 在 consumer.py 中加载 Pipeline:")
    print(f"   with open('{args.output}', 'rb') as f:")
    print(f"       pipeline = pickle.load(f)")


if __name__ == '__main__':
    main()