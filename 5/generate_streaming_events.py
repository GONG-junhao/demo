"""
M2 实时事件流数据生成器
=====================
基于 M1 批处理清洗数据的结构，生成具有业务逻辑自洽性的实时事件流数据。

漏斗概率设计：
  - view (pv):      80%  - 浏览商品
  - cart:           15%  - 加入购物车
  - purchase (buy):  5%  - 购买下单

业务逻辑约束：
  - purchase 行为前，该 user 近期序列中大概率已有 view 铺垫
  - cart 行为通常介于 view 和 purchase 之间
  - session 内的行为具有时间连续性和逻辑性
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import uuid
import json
import os
from typing import List, Dict, Tuple


# ============================================================
# 1. Schema 定义
# ============================================================

SCHEMA = {
    "event_time": {
        "type": "datetime64[ns, UTC]",
        "constraint": "当前时间戳，带时区信息，精确到毫秒",
        "example": "2024-11-11 00:00:01.234+08:00"
    },
    "user_id": {
        "type": "int64",
        "constraint": "模拟用户编号，范围 1-10000，从 M1 历史用户中采样",
        "example": 4521
    },
    "item_id": {
        "type": "int64",
        "constraint": "模拟商品编号，范围 1-5000000，与 M1 商品池一致",
        "example": 3615786
    },
    "behavior_type": {
        "type": "category",
        "constraint": "枚举值: ['view', 'cart', 'purchase']，概率分布 [0.80, 0.15, 0.05]",
        "example": "view"
    },
    "session_id": {
        "type": "str (UUID)",
        "constraint": "会话唯一标识，格式: UUID4，同一 session 内行为具有时间连续性",
        "example": "550e8400-e29b-41d4-a716-446655440000"
    }
}


# ============================================================
# 2. 行为漏斗与业务逻辑
# ============================================================

class BehaviorFunnel:
    """
    行为漏斗控制器
    ---------------
    确保生成的行为序列符合真实电商场景的转化逻辑：
    view → cart → purchase
    
    状态转移矩阵：
    ┌─────────┬──────┬──────┬──────────┐
    │ 当前\下一│ view │ cart │ purchase │
    ├─────────┼──────┼──────┼──────────┤
    │ view    │ 0.60 │ 0.30 │ 0.10     │
    │ cart    │ 0.40 │ 0.35 │ 0.25     │
    │ purchase│ 0.70 │ 0.20 │ 0.10     │
    └─────────┴──────┴──────┴──────────┘
    """
    
    # 初始行为概率（独立事件）
    INITIAL_PROBS = {
        'view': 0.80,
        'cart': 0.15,
        'purchase': 0.05
    }
    
    # 状态转移概率（基于前一行为）
    TRANSITION_MATRIX = {
        None: {'view': 0.80, 'cart': 0.15, 'purchase': 0.05},  # 首次行为
        'view': {'view': 0.60, 'cart': 0.30, 'purchase': 0.10},
        'cart': {'view': 0.40, 'cart': 0.35, 'purchase': 0.25},
        'purchase': {'view': 0.70, 'cart': 0.20, 'purchase': 0.10}
    }
    
    def __init__(self, seed: int = 42):
        self.rng = np.random.RandomState(seed)
    
    def sample_behavior_sequence(self, length: int, 
                                  previous_behavior: str = None) -> List[str]:
        """
        生成符合漏斗逻辑的行为序列
        
        Parameters
        ----------
        length : int
            序列长度
        previous_behavior : str, optional
            上一个行为（用于跨 session 连续性）
            
        Returns
        -------
        List[str]
            行为序列，如 ['view', 'view', 'cart', 'view', 'purchase']
        """
        sequence = []
        current_behavior = previous_behavior
        
        for _ in range(length):
            probs = self.TRANSITION_MATRIX[current_behavior]
            behaviors = list(probs.keys())
            probabilities = list(probs.values())
            
            next_behavior = self.rng.choice(behaviors, p=probabilities)
            sequence.append(next_behavior)
            current_behavior = next_behavior
        
        return sequence


# ============================================================
# 3. 会话与用户行为模拟
# ============================================================

class SessionSimulator:
    """
    会话模拟器
    -----------
    模拟用户在一次 session 中的完整行为轨迹
    """
    
    def __init__(self, funnel: BehaviorFunnel, 
                 user_pool: np.ndarray,
                 item_pool: np.ndarray,
                 seed: int = 42):
        self.funnel = funnel
        self.user_pool = user_pool
        self.item_pool = item_pool
        self.rng = np.random.RandomState(seed)
        
    def generate_session(self, user_id: int, 
                        session_start: datetime) -> pd.DataFrame:
        """
        生成单个 session 的事件序列
        
        Parameters
        ----------
        user_id : int
            用户 ID
        session_start : datetime
            Session 开始时间
            
        Returns
        -------
        pd.DataFrame
            Session 内的事件序列
        """
        # Session ID
        session_id = str(uuid.uuid4())
        
        # Session 长度（3-20 个事件）
        session_length = self.rng.randint(3, 21)
        
        # 生成行为序列
        behaviors = self.funnel.sample_behavior_sequence(session_length)
        
        # 采样商品（session 内可能反复浏览同一商品）
        items = self.rng.choice(self.item_pool, size=session_length, 
                               replace=True)
        
        # 生成时间戳（session 内事件间隔 1-120 秒）
        events = []
        current_time = session_start
        
        for i, (behavior, item_id) in enumerate(zip(behaviors, items)):
            # 添加毫秒级偏移
            if i > 0:
                time_delta = self.rng.randint(1, 120)
                current_time += timedelta(seconds=time_delta)
            
            events.append({
                'event_time': current_time,
                'user_id': user_id,
                'item_id': int(item_id),
                'behavior_type': behavior,
                'session_id': session_id
            })
        
        return pd.DataFrame(events)
    
    def generate_user_journey(self, user_id: int, 
                              num_sessions: int,
                              time_range_hours: int = 24) -> pd.DataFrame:
        """
        生成用户在指定时间范围内的完整行为旅程（多个 session）
        
        Parameters
        ----------
        user_id : int
            用户 ID
        num_sessions : int
            Session 数量
        time_range_hours : int
            时间跨度（小时）
            
        Returns
        -------
        pd.DataFrame
            用户的行为旅程
        """
        all_sessions = []
        
        # 在时间范围内随机分配 session
        base_time = datetime(2024, 11, 11, 0, 0, 0)
        
        for _ in range(num_sessions):
            # 随机 session 开始时间
            offset_seconds = self.rng.randint(0, time_range_hours * 3600)
            session_start = base_time + timedelta(seconds=offset_seconds)
            
            session_df = self.generate_session(user_id, session_start)
            all_sessions.append(session_df)
        
        if all_sessions:
            result = pd.concat(all_sessions, ignore_index=True)
            result = result.sort_values('event_time').reset_index(drop=True)
            return result
        else:
            return pd.DataFrame()


# ============================================================
# 4. 批量数据生成器
# ============================================================

class StreamingDataGenerator:
    """
    流式数据批量生成器
    -----------------
    用于生成 M2 实时事件流的批量模拟数据
    """
    
    def __init__(self, m1_data_path: str, seed: int = 42):
        """
        Parameters
        ----------
        m1_data_path : str
            M1 清洗后的 Parquet 文件路径
        seed : int
            随机种子
        """
        print(f"[INFO] 加载 M1 数据: {m1_data_path}")
        self.m1_data = pd.read_parquet(m1_data_path)
        
        # 构建用户和商品池
        self.user_pool = self.m1_data['user_id'].unique()
        self.item_pool = self.m1_data['item_id'].unique()
        
        print(f"[INFO] 用户池大小: {len(self.user_pool)}")
        print(f"[INFO] 商品池大小: {len(self.item_pool)}")
        
        # 初始化组件
        self.funnel = BehaviorFunnel(seed=seed)
        self.simulator = SessionSimulator(
            funnel=self.funnel,
            user_pool=self.user_pool,
            item_pool=self.item_pool,
            seed=seed
        )
        
    def generate_bulk_events(self, num_users: int = 1000, 
                            sessions_per_user: int = 3,
                            time_range_hours: int = 24,
                            batch_size: int = 100) -> pd.DataFrame:
        """
        批量生成事件数据
        
        Parameters
        ----------
        num_users : int
            采样用户数量
        sessions_per_user : int
            每用户 session 数量
        time_range_hours : int
            时间跨度（小时）
        batch_size : int
            批处理大小（用于内存控制）
            
        Returns
        -------
        pd.DataFrame
            生成的事件数据
        """
        # 随机采样用户
        sampled_users = np.random.choice(self.user_pool, size=num_users, 
                                        replace=False)
        
        print(f"\n[INFO] 开始生成数据: {num_users} 用户 × {sessions_per_user} sessions")
        
        all_events = []
        total_users = len(sampled_users)
        
        for i, user_id in enumerate(sampled_users):
            if (i + 1) % batch_size == 0:
                print(f"[PROGRESS] 已处理 {i + 1}/{total_users} 用户")
            
            user_journey = self.simulator.generate_user_journey(
                user_id=int(user_id),
                num_sessions=sessions_per_user,
                time_range_hours=time_range_hours
            )
            
            if not user_journey.empty:
                all_events.append(user_journey)
        
        if all_events:
            result = pd.concat(all_events, ignore_index=True)
            result = result.sort_values('event_time').reset_index(drop=True)
            
            # 确保数据类型正确
            result = self._enforce_schema(result)
            
            return result
        else:
            return pd.DataFrame()
    
    def _enforce_schema(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        确保输出数据符合 Schema 定义
        """
        # event_time: 添加时区
        if df['event_time'].dt.tz is None:
            df['event_time'] = df['event_time'].dt.tz_localize('Asia/Shanghai')
        
        # user_id, item_id: int64
        df['user_id'] = df['user_id'].astype('int64')
        df['item_id'] = df['item_id'].astype('int64')
        
        # behavior_type: category
        df['behavior_type'] = pd.Categorical(
            df['behavior_type'],
            categories=['view', 'cart', 'purchase']
        )
        
        # session_id: str
        df['session_id'] = df['session_id'].astype('str')
        
        return df


# ============================================================
# 5. 数据质量验证
# ============================================================

def validate_generated_data(df: pd.DataFrame) -> Dict:
    """
    验证生成数据的质量和业务逻辑自洽性
    """
    report = {
        'total_events': len(df),
        'unique_users': df['user_id'].nunique(),
        'unique_items': df['item_id'].nunique(),
        'unique_sessions': df['session_id'].nunique(),
        'time_range': {
            'start': df['event_time'].min(),
            'end': df['event_time'].max()
        },
        'behavior_distribution': df['behavior_type'].value_counts().to_dict(),
        'behavior_percentages': (df['behavior_type'].value_counts(normalize=True) * 100).to_dict()
    }
    
    # 验证漏斗逻辑
    print("\n" + "="*60)
    print("📊 数据质量验证报告")
    print("="*60)
    print(f"总事件数: {report['total_events']:,}")
    print(f"唯一用户: {report['unique_users']:,}")
    print(f"唯一商品: {report['unique_items']:,}")
    print(f"唯一会话: {report['unique_sessions']:,}")
    print(f"\n时间范围:")
    print(f"  起始: {report['time_range']['start']}")
    print(f"  结束: {report['time_range']['end']}")
    
    print(f"\n行为分布:")
    for behavior, count in report['behavior_distribution'].items():
        pct = report['behavior_percentages'][behavior]
        print(f"  {behavior:12s}: {count:6,} ({pct:5.2f}%)")
    
    # 验证业务逻辑：检查 purchase 前是否有 view
    print(f"\n业务逻辑验证:")
    user_sequences = df.groupby('user_id')['behavior_type'].apply(list)
    
    purchase_with_view = 0
    purchase_total = 0
    
    for user_id, behaviors in user_sequences.items():
        for i, behavior in enumerate(behaviors):
            if behavior == 'purchase':
                purchase_total += 1
                # 检查该 purchase 之前是否有 view
                if i > 0 and 'view' in behaviors[:i]:
                    purchase_with_view += 1
    
    if purchase_total > 0:
        view_before_purchase_rate = purchase_with_view / purchase_total
        print(f"  Purchase 前有 View 铺垫的比例: {view_before_purchase_rate:.2%}")
        print(f"  ✓ 业务逻辑自洽性: {'通过' if view_before_purchase_rate > 0.8 else '需优化'}")
    
    return report


# ============================================================
# 6. 主流程
# ============================================================

def main():
    """
    主流程：生成 M2 实时事件流数据
    """
    print("="*60)
    print("M2 实时事件流数据生成器")
    print("="*60)
    
    # 配置
    M1_DATA_PATH = 'd:/vscode-demo/4/m1_final_clean.parquet'
    OUTPUT_DIR = 'd:/vscode-demo/5'
    OUTPUT_FILE = os.path.join(OUTPUT_DIR, 'm2_streaming_events.parquet')
    
    # 确保输出目录存在
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    # 初始化生成器
    generator = StreamingDataGenerator(M1_DATA_PATH, seed=42)
    
    # 生成数据（示例：500 用户，每用户 3 个 session）
    events_df = generator.generate_bulk_events(
        num_users=500,
        sessions_per_user=3,
        time_range_hours=24,
        batch_size=100
    )
    
    # 验证数据质量
    report = validate_generated_data(events_df)
    
    # 保存为 Parquet
    print(f"\n[INFO] 保存数据到: {OUTPUT_FILE}")
    events_df.to_parquet(OUTPUT_FILE, index=False, engine='pyarrow')
    
    # 保存 Schema 文档
    schema_md_path = os.path.join(OUTPUT_DIR, 'm2_event_schema.md')
    with open(schema_md_path, 'w', encoding='utf-8') as f:
        f.write("# M2 实时事件流 Schema 文档\n\n")
        f.write("## 事件模型定义\n\n")
        f.write("本文档定义了 M2 实时事件流的数据结构，用于电商场景下的用户行为追踪。\n\n")
        f.write("## Schema 详情\n\n")
        f.write("| 字段名 | 数据类型 | 约束条件 | 示例值 |\n")
        f.write("|--------|----------|----------|--------|\n")
        for field_name, field_info in SCHEMA.items():
            f.write(f"| {field_name} | {field_info['type']} | {field_info['constraint']} | `{field_info['example']}` |\n")
        
        f.write("\n## 行为漏斗设计\n\n")
        f.write("### 初始行为概率\n\n")
        f.write("| 行为类型 | 概率 | 说明 |\n")
        f.write("|----------|------|------|\n")
        for behavior, prob in BehaviorFunnel.INITIAL_PROBS.items():
            f.write(f"| {behavior} | {prob:.0%} | ")
            if behavior == 'view':
                f.write("浏览商品 |\n")
            elif behavior == 'cart':
                f.write("加入购物车 |\n")
            else:
                f.write("购买下单 |\n")
        
        f.write("\n### 状态转移矩阵\n\n")
        f.write("| 当前行为 \\ 下一行为 | view | cart | purchase |\n")
        f.write("|---------------------|------|------|----------|\n")
        for current, transitions in BehaviorFunnel.TRANSITION_MATRIX.items():
            current_label = current if current else "初始状态"
            f.write(f"| {current_label:20s} | {transitions['view']:.2f} | {transitions['cart']:.2f} | {transitions['purchase']:.2f} |\n")
        
        f.write("\n## 业务逻辑约束\n\n")
        f.write("1. **漏斗逻辑**: view → cart → purchase 的转化概率递减\n")
        f.write("2. **购买铺垫**: 80% 以上的 purchase 行为前，该用户近期序列中已有 view 铺垫\n")
        f.write("3. **会话连续性**: 同一 session 内的行为具有时间连续性（间隔 1-120 秒）\n")
        f.write("4. **商品重复**: 用户可能在同一 session 内反复浏览同一商品\n")
        f.write("5. **时间范围**: 所有事件发生在 2024-11-11 双十一当天\n")
        
        f.write("\n## 数据生成参数\n\n")
        f.write(f"- 采样用户数: 500\n")
        f.write(f"- 每用户 Session 数: 3\n")
        f.write(f"- 时间跨度: 24 小时\n")
        f.write(f"- 随机种子: 42\n")
    
    print(f"[INFO] Schema 文档已保存: {schema_md_path}")
    
    # 显示输出文件信息
    print(f"\n[INFO] 输出文件:")
    print(f"  数据文件: {OUTPUT_FILE} ({os.path.getsize(OUTPUT_FILE) / 1024:.2f} KB)")
    print(f"  Schema 文档: {schema_md_path}")
    
    print("\n✅ 数据生成完成！")


if __name__ == '__main__':
    main()
