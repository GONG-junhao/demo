"""
M2 实时事件流数据模拟器（Producer）
===================================
功能：
  - 根据 m2_event_schema.md 定义的 Schema，持续生成电商行为日志
  - 通过 queue.Queue.put() 方法将事件写入共享队列
  - 生产速率（每秒生产条数）可作为参数配置
  - 通过概率权重控制行为类型频次（view: 80%, cart: 15%, purchase: 5%）
  - 支持 Ctrl+C 优雅退出
  - 包含完整的异常处理逻辑

使用方式：
  python streaming_producer.py [--max-seconds 60] [--rate 30] [--queue-size 1000]

按 Ctrl+C 可随时停止程序
"""

import json
import time
import uuid
import random
import signal
import argparse
import os
import sys
import queue
import threading
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional
import pandas as pd
import numpy as np


# ============================================================
# 1. 全局状态与控制
# ============================================================

class GracefulShutdown:
    """
    优雅停机控制器
    ---------------
    捕获 SIGINT (Ctrl+C) 和 SIGTERM 信号，设置停止标志
    """
    def __init__(self):
        self.stop_requested = False
        # 注册信号处理器
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """信号处理函数"""
        print("\n\n⚠️  收到停止信号，正在安全退出...")
        self.stop_requested = True
    
    @property
    def should_stop(self):
        return self.stop_requested


# ============================================================
# 2. 行为漏斗与数据生成器
# ============================================================

class EventProducer:
    """
    事件流生产者
    -------------
    根据 Schema 定义和漏斗概率，生成符合业务逻辑的实时事件
    """
    
    # 行为类型权重配置
    BEHAVIOR_WEIGHTS = {
        'view': 80,      # 浏览商品：80%
        'cart': 15,      # 加入购物车：15%
        'purchase': 5    # 购买下单：5%
    }
    
    def __init__(self, user_pool: List[int], item_pool: List[int], 
                 seed: int = 42):
        """
        Parameters
        ----------
        user_pool : List[int]
            用户 ID 池
        item_pool : List[int]
            商品 ID 池
        seed : int
            随机种子
        """
        self.user_pool = user_pool
        self.item_pool = item_pool
        self.rng = random.Random(seed)
        
        # 状态转移矩阵（确保业务逻辑自洽）
        self.transition_matrix = {
            None: {'view': 0.80, 'cart': 0.15, 'purchase': 0.05},
            'view': {'view': 0.60, 'cart': 0.30, 'purchase': 0.10},
            'cart': {'view': 0.40, 'cart': 0.35, 'purchase': 0.25},
            'purchase': {'view': 0.70, 'cart': 0.20, 'purchase': 0.10}
        }
        
        # 用户行为状态追踪
        self.user_last_behavior: Dict[int, str] = {}
        
        # 会话 ID 池（模拟持续会话）
        self.user_sessions: Dict[int, str] = {}
    
    def _get_behavior_type(self, user_id: int) -> str:
        """
        根据用户历史行为，生成下一个行为类型
        
        Parameters
        ----------
        user_id : int
            用户 ID
            
        Returns
        -------
        str
            行为类型（view/cart/purchase）
        """
        # 获取用户上一个行为
        last_behavior = self.user_last_behavior.get(user_id, None)
        
        # 获取转移概率
        probs = self.transition_matrix[last_behavior]
        behaviors = list(probs.keys())
        probabilities = list(probs.values())
        
        # 采样行为类型
        behavior = self.rng.choices(behaviors, weights=probabilities, k=1)[0]
        
        # 更新用户状态
        self.user_last_behavior[user_id] = behavior
        
        return behavior
    
    def _get_session_id(self, user_id: int) -> str:
        """
        获取或创建用户的会话 ID
        
        Parameters
        ----------
        user_id : int
            用户 ID
            
        Returns
        -------
        str
            UUID 格式的会话 ID
        """
        # 30% 概率创建新 session（模拟用户重新访问）
        if user_id not in self.user_sessions or self.rng.random() < 0.3:
            self.user_sessions[user_id] = str(uuid.uuid4())
        
        return self.user_sessions[user_id]
    
    def generate_event(self) -> Dict:
        """
        生成单条事件日志
        
        Returns
        -------
        Dict
            JSON 格式的事件数据
        """
        # 随机采样用户和商品
        user_id = self.rng.choice(self.user_pool)
        item_id = self.rng.choice(self.item_pool)
        
        # 生成行为类型（带权重）
        behavior_type = self._get_behavior_type(user_id)
        
        # 获取会话 ID
        session_id = self._get_session_id(user_id)
        
        # 当前时间戳（带时区）
        event_time = datetime.now(timezone(timedelta(hours=8)))
        
        # 构建事件
        event = {
            'event_time': event_time.isoformat(),
            'user_id': int(user_id),
            'item_id': int(item_id),
            'behavior_type': behavior_type,
            'session_id': session_id
        }
        
        return event
    
    def generate_batch(self, batch_size: int) -> List[Dict]:
        """
        批量生成事件
        
        Parameters
        ----------
        batch_size : int
            批次大小
            
        Returns
        -------
        List[Dict]
            事件列表
        """
        return [self.generate_event() for _ in range(batch_size)]


# ============================================================
# 3. 队列写入器
# ============================================================

class QueueWriter:
    """
    队列写入器
    ----------
    通过 .put() 方法将事件持续写入共享队列
    """

    def __init__(self, event_queue: queue.Queue, max_size: int = 1000):
        """
        Parameters
        ----------
        event_queue : queue.Queue
            共享事件队列
        max_size : int
            队列最大容量
        """
        self.event_queue = event_queue
        self.max_size = max_size
        self.total_written = 0
        self.dropped_count = 0
        self.lock = threading.Lock()

    def write_event(self, event: Dict):
        """
        通过 .put() 方法写入单条事件到队列

        Parameters
        ----------
        event : Dict
            事件数据
        """
        json_line = json.dumps(event, ensure_ascii=False)

        # 如果队列快满了，等待或丢弃
        current_size = self.event_queue.qsize()
        if current_size >= self.max_size * 0.9:
            print(f"⚠️  队列即将满 (当前: {current_size}/{self.max_size})")

        try:
            self.event_queue.put(json_line, timeout=1.0)
            with self.lock:
                self.total_written += 1
        except queue.Full:
            with self.lock:
                self.dropped_count += 1
            print(f"❌ 队列已满，丢弃事件 (已丢弃: {self.dropped_count})")

    def write_batch(self, events: List[Dict]):
        """
        批量写入事件到队列

        Parameters
        ----------
        events : List[Dict]
            事件列表
        """
        for event in events:
            self.write_event(event)

    def get_stats(self) -> Dict[str, int]:
        """
        获取队列写入统计信息

        Returns
        -------
        Dict[str, int]
            统计信息
        """
        with self.lock:
            return {
                'total_written': self.total_written,
                'dropped': self.dropped_count,
                'queue_size': self.event_queue.qsize()
            }


# ============================================================
# 4. 主流程
# ============================================================

def load_data_pools(m1_data_path: str, sample_size: int = 10000, 
                   seed: int = 42):
    
    
    print(f"[INFO] 加载 M1 数据: {m1_data_path}")
    df = pd.read_parquet(m1_data_path)
    
    # 采样用户和商品
    user_pool = df['user_id'].unique()
    item_pool = df['item_id'].unique()
    
    # 如果数据量太大，采样
    if len(user_pool) > sample_size:
        user_pool = np.random.RandomState(seed).choice(
            user_pool, size=sample_size, replace=False
        )
    
    if len(item_pool) > sample_size * 5:
        item_pool = np.random.RandomState(seed).choice(
            item_pool, size=sample_size * 5, replace=False
        )
    
    print(f"[INFO] 用户池大小: {len(user_pool):,}")
    print(f"[INFO] 商品池大小: {len(item_pool):,}")
    
    return user_pool.tolist(), item_pool.tolist()


def main():
    """
    主流程：启动实时数据模拟器（队列版本）
    """
    # 解析命令行参数
    parser = argparse.ArgumentParser(
        description='M2 实时事件流数据模拟器（队列版本）',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python streaming_producer.py                     # 持续运行，默认速率 30 条/秒
  python streaming_producer.py --max-seconds 60      # 运行 60 秒
  python streaming_producer.py --rate 50            # 每秒生成 50 条事件
  python streaming_producer.py --rate 10 --queue-size 2000  # 慢速，大队列
        """
    )
    parser.add_argument('--max-seconds', type=int, default=0,
                       help='最大运行秒数（0 表示无限运行，默认: 0）')
    parser.add_argument('--rate', type=int, default=30,
                       help='生产速率：每秒生成的事件数（默认: 30）')
    parser.add_argument('--rate-variation', type=float, default=0.2,
                       help='生产速率变异系数（默认: 0.2，即 20% 的波动）')
    parser.add_argument('--queue-size', type=int, default=1000,
                       help='队列大小（默认: 1000）')
    parser.add_argument('--m1-data', type=str,
                       default='d:/vscode-demo/4/m1_final_clean.parquet',
                       help='M1 数据文件路径')

    args = parser.parse_args()

    print("=" * 60)
    print("🚀 M2 实时事件流数据模拟器（Producer - 队列版本）")
    print("=" * 60)
    print(f"📦 生产速率: {args.rate} 条/秒 (±{args.rate_variation*100:.0f}% 波动)")
    print(f"📊 队列大小: {args.queue_size}")
    if args.max_seconds > 0:
        print(f"⏱️  最大运行时间: {args.max_seconds} 秒")
    else:
        print(f"⏱️  运行模式: 持续运行（按 Ctrl+C 停止）")
    print(f"\n💡 提示: 按 Ctrl+C 可随时停止程序")
    print("-" * 60)

    # 初始化优雅停机
    shutdown = GracefulShutdown()

    # 创建共享队列
    event_queue = queue.Queue(maxsize=args.queue_size)

    try:
        # 加载数据池
        user_pool, item_pool = load_data_pools(args.m1_data)

        # 初始化生产者
        producer = EventProducer(user_pool, item_pool, seed=42)

        # 初始化队列写入器
        writer = QueueWriter(event_queue, args.queue_size)

        # 记录统计信息
        start_time = time.time()
        iteration = 0
        behavior_counts = {'view': 0, 'cart': 0, 'purchase': 0}

        print("\n🎬 开始生成事件流...")
        print("-" * 60)

        # 主循环
        while not shutdown.should_stop:
            iteration += 1

            # 检查最大运行时间
            if args.max_seconds > 0:
                elapsed = time.time() - start_time
                if elapsed >= args.max_seconds:
                    print(f"\n⏰ 已达到最大运行时间 ({args.max_seconds}秒)")
                    break

            # 根据配置的生产速率生成本轮事件数（添加随机波动）
            rate_variation = 1 + random.uniform(-args.rate_variation, args.rate_variation)
            batch_size = int(args.rate * rate_variation)
            batch_size = max(1, batch_size)  # 至少生成 1 条

            # 生成批次数据
            batch = producer.generate_batch(batch_size)

            # 通过 .put() 方法写入队列
            writer.write_batch(batch)

            # 更新统计
            for event in batch:
                behavior_counts[event['behavior_type']] += 1

            # 计算统计信息
            elapsed = time.time() - start_time
            total_events = sum(behavior_counts.values())
            avg_rate = total_events / elapsed if elapsed > 0 else 0

            # 获取队列统计
            queue_stats = writer.get_stats()

            # 打印进度（每 5 次迭代）
            if iteration % 5 == 0:
                print(f"⏱️  [{elapsed:6.1f}s] "
                      f"已生成: {total_events:>6,} 条 | "
                      f"速率: {avg_rate:6.1f} 条/秒 | "
                      f"本轮: {batch_size:2d} 条 | "
                      f"队列: {queue_stats['queue_size']:3d}/{args.queue_size} | "
                      f"丢弃: {queue_stats['dropped']:3} | "
                      f"分布: view={behavior_counts['view']/total_events*100:5.1f}%, "
                      f"cart={behavior_counts['cart']/total_events*100:5.1f}%, "
                      f"purchase={behavior_counts['purchase']/total_events*100:5.1f}%")

            # 休眠 1 秒（保持每秒的节奏）
            time.sleep(1)
    
    except KeyboardInterrupt:
        print("\n\n⚠️  收到 KeyboardInterrupt，正在安全退出...")
    
    except Exception as e:
        print(f"\n\n❌ 发生异常: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        # 清理资源
        print("\n" + "=" * 60)
        print("📊 最终统计")
        print("=" * 60)

        total_events = sum(behavior_counts.values())
        if total_events > 0:
            print(f"总事件数: {total_events:,}")
            print(f"\n行为分布:")
            for behavior, count in behavior_counts.items():
                pct = count / total_events * 100
                print(f"  {behavior:12s}: {count:6,} ({pct:5.2f}%)")

        # 打印队列统计信息
        queue_stats = writer.get_stats()
        print(f"\n📦 队列统计:")
        print(f"  写入总数: {queue_stats['total_written']:,}")
        print(f"  丢弃事件: {queue_stats['dropped']:,}")
        print(f"  剩余队列: {queue_stats['queue_size']}/{args.queue_size}")

        print("=" * 60)
        print("✅ 程序已安全退出")


if __name__ == '__main__':
    main()
