"""
M2 实时事件流数据模拟器（Producer）
===================================
功能：
  - 逐行读取数据集（支持 CSV 和 Parquet 格式）
  - 将每行数据作为一条事件推入队列
  - 使用流式读取，避免一次性加载整个文件到内存
  - 生产速率（每秒生产条数）可作为参数配置
  - 支持优雅退出

使用方式：
  python producer.py [--max-seconds 60] [--rate 30] [--queue-size 1000]

示例:
  python producer.py                     # 持续运行，默认速率 30 条/秒
  python producer.py --max-seconds 60    # 运行 60 秒
  python producer.py --rate 50          # 每秒生成 50 条事件
"""
import json
import time
import random
import math
import signal
import argparse
import queue
import threading
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional
import pandas as pd
import numpy as np
from shared_queue import SharedQueue


# ============================================================
# 1. 扰动模型（Jitter & Burst）
# ============================================================

class DisturbanceModel:
    """
    生产间隔扰动模型
    
    支持两种扰动模式：
    - 'none': 无扰动，固定间隔
    - 'jitter': 均匀随机抖动
    - 'burst': 周期性突发脉冲
    """

    def __init__(self, model: str = 'none', jitter_factor: float = 0.0,
                 burst_interval: float = 60.0, burst_duration: float = 5.0,
                 burst_multiplier: float = 5.0):
        """
        Parameters
        ----------
        model : str
            扰动模型类型：'none', 'jitter', 'burst'
        jitter_factor : float
            抖动因子，范围 [0, 1)
            0 = 无抖动，0.5 = ±50% 波动
        burst_interval : float
            突发周期间隔（秒）
        burst_duration : float
            每次突发的持续时间（秒）
        burst_multiplier : float
            突发期间的速率倍数
        """
        self.model = model
        self.jitter_factor = max(0.0, min(jitter_factor, 0.99))
        self.burst_interval = burst_interval
        self.burst_duration = burst_duration
        self.burst_multiplier = burst_multiplier
        self._start_time = time.time()

    def get_delay(self, base_delay: float, elapsed_time: Optional[float] = None) -> float:
        """
        获取调整后的生产间隔延迟

        Parameters
        ----------
        base_delay : float
            基础延迟（秒）
        elapsed_time : float, optional
            已运行时间（秒），如果不提供则自动计算

        Returns
        -------
        float
            调整后的延迟（秒）
        """
        if self.model == 'none':
            return base_delay

        if elapsed_time is None:
            elapsed_time = time.time() - self._start_time

        if self.model == 'jitter':
            # 模型 A：均匀随机抖动
            # delay = base_delay * uniform(1 - jitter_factor, 1 + jitter_factor)
            jitter_range = self.jitter_factor
            jitter = random.uniform(1 - jitter_range, 1 + jitter_range)
            delay = base_delay * jitter
            return max(0.001, delay)  # 确保最小延迟

        elif self.model == 'burst':
            # 模型 B：周期性突发脉冲
            cycle_pos = elapsed_time % self.burst_interval
            in_burst = cycle_pos < self.burst_duration

            if in_burst:
                # 突发期间：缩短延迟（提高速率）
                return base_delay / self.burst_multiplier
            else:
                # 正常期间：使用基础延迟
                return base_delay

        else:
            return base_delay

    def get_current_rate(self, base_rate: float, elapsed_time: Optional[float] = None) -> float:
        """
        获取当前的生产速率

        Parameters
        ----------
        base_rate : float
            基础生产速率
        elapsed_time : float, optional
            已运行时间

        Returns
        -------
        float
            当前调整后的速率
        """
        if self.model == 'none':
            return base_rate

        if elapsed_time is None:
            elapsed_time = time.time() - self._start_time

        if self.model == 'jitter':
            # 抖动模式：速率在基础速率附近随机波动
            jitter_range = self.jitter_factor
            jitter = random.uniform(1 - jitter_range, 1 + jitter_range)
            return base_rate * jitter

        elif self.model == 'burst':
            # 突发模式
            cycle_pos = elapsed_time % self.burst_interval
            in_burst = cycle_pos < self.burst_duration

            if in_burst:
                return base_rate * self.burst_multiplier
            else:
                return base_rate

        else:
            return base_rate

    def get_status(self, elapsed_time: Optional[float] = None) -> str:
        """获取当前扰动状态描述"""
        if self.model == 'none':
            return "无扰动"

        if elapsed_time is None:
            elapsed_time = time.time() - self._start_time

        if self.model == 'jitter':
            return f"抖动(±{self.jitter_factor*100:.0f}%)"

        elif self.model == 'burst':
            cycle_pos = elapsed_time % self.burst_interval
            in_burst = cycle_pos < self.burst_duration
            if in_burst:
                return f"突发中 (x{self.burst_multiplier})"
            else:
                return f"平静期 (下周期: {self.burst_interval - cycle_pos:.1f}s)"

        return "未知"


# ============================================================
# 2. 全局状态与控制
# ============================================================

class GracefulShutdown:
    """优雅停机控制器"""

    def __init__(self):
        self.stop_requested = False
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _signal_handler(self, signum, frame):
        print("\n\n⚠️  收到停止信号，正在安全退出...")
        self.stop_requested = True

    @property
    def should_stop(self):
        return self.stop_requested


# ============================================================
# 3. 数据集流式读取器（支持 CSV 和 Parquet 格式）
# ============================================================

class EventProducer:
    """
    事件流生产者 - 数据集流式读取器
    
    支持读取 CSV 和 Parquet 格式的数据集，
    将每行数据作为一条事件推入队列。
    使用流式读取避免一次性加载整个文件到内存。
    """

    # CSV 列名定义（无表头文件，按位置定义）
    # 实际列顺序: user_id, item_id, category_id, behavior_type, timestamp
    CSV_COLUMNS = ['user_id', 'item_id', 'category_id', 'behavior_type', 'timestamp']
    
    # Parquet 列名定义（支持带 session_id 的格式）
    PARQUET_COLUMNS = ['user_id', 'item_id', 'category_id', 'behavior_type', 'timestamp', 'session_id']

    def __init__(self, data_path: str, disturbance_model: Optional[DisturbanceModel] = None,
                 data_format: Optional[str] = None):
        """
        Parameters
        ----------
        data_path : str
            数据文件路径（支持 CSV 和 Parquet）
        disturbance_model : DisturbanceModel, optional
            扰动模型
        data_format : str, optional
            数据格式：'csv', 'parquet', 或 None（自动检测）
        """
        self.data_path = data_path
        self.disturbance_model = disturbance_model
        self._start_time = time.time()
        
        # 自动检测数据格式
        if data_format is None:
            if data_path.endswith('.parquet') or data_path.endswith('.pq'):
                self.data_format = 'parquet'
            else:
                self.data_format = 'csv'
        else:
            self.data_format = data_format
        
        # CSV 相关属性
        self._file_handle = None
        self._reader = None
        
        # Parquet 相关属性
        self._parquet_batch_reader = None
        self._current_batch_df = None  # 当前 batch 的 pandas DataFrame
        self._current_batch_index = 0  # 当前 batch 中的行索引
        
        self._total_read = 0
        self._file_completed = False
        
        # 打开数据文件
        self._open_file()

    def _open_csv(self):
        """打开 CSV 文件并创建 DictReader"""
        import csv
        self._file_handle = open(self.data_path, 'r', encoding='utf-8')
        self._reader = csv.DictReader(
            self._file_handle,
            fieldnames=self.CSV_COLUMNS,
            delimiter=','
        )

    def _open_parquet(self):
        """
        打开 Parquet 文件并创建迭代器（流式读取）
        
        使用 pyarrow 的 dataset API 进行流式读取，
        避免一次性加载整个文件到内存。
        """
        import pyarrow.dataset as ds
        
        # 使用 dataset API 进行流式读取
        dataset = ds.dataset(self.data_path, format='parquet')
        self._parquet_batch_reader = dataset.to_batches()

    def _open_file(self):
        """打开数据文件（根据格式选择相应方法）"""
        if self.data_format == 'csv':
            self._open_csv()
        elif self.data_format == 'parquet':
            self._open_parquet()

    def _read_next_row(self) -> Optional[Dict]:
        """
        从数据文件读取下一行

        Returns
        -------
        Dict or None
            解析后的事件字典，如果文件读取完毕则返回 None
        """
        if self.data_format == 'parquet' and self._parquet_batch_reader is not None:
            # Parquet 流式读取 - 逐行处理 batch
            if self._current_batch_df is None or self._current_batch_index >= len(self._current_batch_df):
                # 获取下一个 batch
                try:
                    batch = next(self._parquet_batch_reader)
                    self._current_batch_df = batch.to_pandas()
                    self._current_batch_index = 0
                except StopIteration:
                    self._file_completed = True
                    return None
            
            if self._current_batch_df is not None and self._current_batch_index < len(self._current_batch_df):
                # 返回当前行的字典
                row_dict = self._current_batch_df.iloc[self._current_batch_index].to_dict()
                self._current_batch_index += 1
                self._total_read += 1
                return row_dict
            else:
                # batch 也读完了
                self._file_completed = True
                return None
        
        elif self._reader is not None:
            # CSV 读取
            try:
                row = next(self._reader)
                self._total_read += 1
                return dict(row)
            except StopIteration:
                self._file_completed = True
                if self._file_handle:
                    self._file_handle.close()
                    self._file_handle = None
                    self._reader = None
                return None
        return None

    def generate_event(self) -> Optional[Dict]:
        """
        从数据文件读取下一条事件

        Returns
        -------
        Dict or None
            事件字典，如果文件读取完毕则返回 None
        """
        row = self._read_next_row()

        if row is None:
            return None

        # 统一事件格式（支持 CSV 和 Parquet 两种数据源）
        # 获取 user_id
        user_id = row.get('user_id', row.get('USER_ID', 0))
        
        # 获取 item_id
        item_id = row.get('item_id', row.get('ITEM_ID', 0))
        
        # 获取 category_id（CSV 文件中有真实 category_id）
        category_id = row.get('category_id', row.get('CATEGORY_ID', 0))
        
        # 获取 behavior_type
        behavior_type = row.get('behavior_type', row.get('BEHAVIOR_TYPE', 'view'))
        
        # 获取 timestamp
        timestamp = row.get('timestamp', row.get('TIMESTAMP', 0))
        
        # 获取 session_id（Parquet 文件有 session_id 列，CSV 没有，用 user_id 代替）
        session_id = row.get('session_id', row.get('SESSION_ID', user_id))
        
        # 构建标准事件格式
        event = {
            'event_time': self._format_timestamp(timestamp),
            'timestamp': str(timestamp) if timestamp else '0',
            'user_id': str(user_id) if user_id else '0',
            'item_id': str(item_id) if item_id else '0',
            'category_id': str(category_id) if category_id else '0',
            'behavior_type': str(behavior_type),
            'session_id': str(session_id) if session_id else str(user_id) if user_id else '0'
        }
        return event
    
    @staticmethod
    def _format_timestamp(timestamp) -> str:
        """格式化时间戳为 ISO 格式"""
        try:
            ts = int(timestamp)
            return datetime.fromtimestamp(ts, tz=timezone(timedelta(hours=8))).isoformat()
        except (ValueError, TypeError, OSError):
            return datetime.now(timezone(timedelta(hours=8))).isoformat()

    def generate_batch(self, batch_size: int) -> List[Dict]:
        """
        批量读取事件

        Parameters
        ----------
        batch_size : int
            批次大小

        Returns
        -------
        List[Dict]
            事件列表（可能少于 batch_size 如果文件接近末尾）
        """
        batch = []
        for _ in range(batch_size):
            event = self.generate_event()
            if event is None:
                break
            batch.append(event)
        return batch

    def get_elapsed_time(self) -> float:
        """获取已运行时间（秒）"""
        return time.time() - self._start_time

    def get_disturbance_status(self) -> str:
        """获取当前扰动状态"""
        if self.disturbance_model:
            return self.disturbance_model.get_status(self.get_elapsed_time())
        return "无扰动"

    @property
    def file_completed(self) -> bool:
        """检查文件是否已读取完毕"""
        return self._file_completed

    def get_stats(self) -> Dict:
        """获取生产者统计信息"""
        return {
            'total_read': self._total_read,
            'file_completed': self._file_completed,
            'data_format': self.data_format
        }


# ============================================================
# 4. 队列写入器
# ============================================================

class QueueWriter:
    """队列写入器 - 通过 .put() 方法持续写入共享队列"""

    def __init__(self, event_queue: queue.Queue, max_size: int = 1000):
        self.event_queue = event_queue
        self.max_size = max_size
        self.total_written = 0
        self.dropped_count = 0
        self.lock = threading.Lock()

    def write_event(self, event: Dict):
        """通过 .put() 方法写入单条事件到队列"""
        json_line = json.dumps(event, ensure_ascii=False)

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
        """批量写入事件到队列"""
        for event in events:
            self.write_event(event)

    def get_stats(self) -> Dict[str, int]:
        """获取队列写入统计信息"""
        with self.lock:
            return {
                'total_written': self.total_written,
                'dropped': self.dropped_count,
                'queue_size': self.event_queue.qsize()
            }


# ============================================================
# 5. 主流程
# ============================================================

def main():
    """主流程：启动实时数据模拟器（队列版本 - 流式读取）"""
    parser = argparse.ArgumentParser(
        description='M2 实时事件流数据模拟器（流式读取版本）',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python producer.py                     # 持续运行，默认速率 30 条/秒
  python producer.py --max-seconds 60    # 运行 60 秒
  python producer.py --rate 50          # 每秒生成 50 条事件
        """
    )
    parser.add_argument('--max-seconds', type=int, default=0,
                       help='最大运行秒数（0 表示无限运行，默认: 0）')
    parser.add_argument('--rate', type=int, default=30,
                       help='生产速率：每秒生成的事件数（默认: 30）')
    parser.add_argument('--rate-variation', type=float, default=0.2,
                       help='生产速率变异系数（默认: 0.2）')
    parser.add_argument('--queue-size', type=int, default=1000,
                       help='队列大小（默认: 1000）')
    parser.add_argument('--data-file', type=str,
                       default='d:/vscode-demo/6/UserBehavior.csv',
                       help='数据文件路径（支持 CSV 和 Parquet 格式）')
    parser.add_argument('--data-format', type=str, default=None,
                       choices=['csv', 'parquet'],
                       help='数据格式（默认自动检测）')

    args = parser.parse_args()

    print("=" * 60)
    print("🚀 M2 实时事件流数据模拟器（流式读取版本）")
    print("=" * 60)
    print(f"📦 生产速率: {args.rate} 条/秒 (±{args.rate_variation*100:.0f}% 波动)")
    print(f"📊 队列大小: {args.queue_size}")
    print(f"📄 数据文件: {args.data_file}")
    print(f"📋 数据格式: {args.data_format or '自动检测'}")
    if args.max_seconds > 0:
        print(f"⏱️  最大运行时间: {args.max_seconds} 秒")
    else:
        print(f"⏱️  运行模式: 持续运行（按 Ctrl+C 停止）")
    print(f"\n💡 提示: 按 Ctrl+C 可随时停止程序")
    print("-" * 60)

    shutdown = GracefulShutdown()

    try:
        # 创建生产者（支持 CSV 和 Parquet 流式读取）
        producer = EventProducer(args.data_file, data_format=args.data_format)
        event_queue = SharedQueue(maxsize=args.queue_size).queue
        writer = QueueWriter(event_queue, args.queue_size)

        start_time = time.time()
        iteration = 0
        behavior_counts = {'view': 0, 'cart': 0, 'purchase': 0, 'pv': 0, 'fav': 0, 'buy': 0}

        print(f"\n🎬 开始从 {producer.data_format.upper()} 文件流式读取事件...")
        print("-" * 60)

        while not shutdown.should_stop:
            iteration += 1

            # 检查是否文件已读取完毕
            if producer.file_completed:
                print(f"\n⚠️  {producer.data_format.upper()} 文件已读取完毕，等待新数据或停止...")
                # 等待一段时间后检查是否重新开始（可选）
                time.sleep(1)
                # 重新打开文件从头读取
                producer = EventProducer(args.data_file, data_format=args.data_format)
                print("🔄 已重新从文件开头读取")
                continue

            if args.max_seconds > 0:
                elapsed = time.time() - start_time
                if elapsed >= args.max_seconds:
                    print(f"\n⏰ 已达到最大运行时间 ({args.max_seconds}秒)")
                    break

            rate_variation = 1 + random.uniform(-args.rate_variation, args.rate_variation)
            batch_size = int(args.rate * rate_variation)
            batch_size = max(1, batch_size)

            batch = producer.generate_batch(batch_size)

            if len(batch) == 0:
                print("\n⚠️  未能读取到更多事件")
                break

            writer.write_batch(batch)

            for event in batch:
                bt = event.get('behavior_type', 'view')
                if bt in behavior_counts:
                    behavior_counts[bt] += 1

            elapsed = time.time() - start_time
            total_events = sum(behavior_counts.values())
            avg_rate = total_events / elapsed if elapsed > 0 else 0

            queue_stats = writer.get_stats()
            producer_stats = producer.get_stats()

            if iteration % 5 == 0:
                # 打印行为分布（只显示实际存在的行为类型）
                dist_parts = []
                for bt, count in behavior_counts.items():
                    if count > 0:
                        dist_parts.append(f"{bt}={count/total_events*100:5.1f}%")
                
                print(f"⏱️  [{elapsed:6.1f}s] "
                      f"已读取: {total_events:>6,} 条 | "
                      f"速率: {avg_rate:6.1f} 条/秒 | "
                      f"本轮: {batch_size:2d} 条 | "
                      f"队列: {queue_stats['queue_size']:3d}/{args.queue_size} | "
                      f"丢弃: {queue_stats['dropped']:3} | "
                      f"已读文件行: {producer_stats['total_read']:>8,} | "
                      f"分布: {', '.join(dist_parts)}")

            time.sleep(1)

    except KeyboardInterrupt:
        print("\n\n⚠️  收到 KeyboardInterrupt，正在安全退出...")

    except Exception as e:
        print(f"\n\n❌ 发生异常: {e}")
        import traceback
        traceback.print_exc()

    finally:
        print("\n" + "=" * 60)
        print("📊 最终统计")
        print("=" * 60)

        total_events = sum(behavior_counts.values())
        if total_events > 0:
            print(f"总事件数: {total_events:,}")
            print(f"\n行为分布:")
            for behavior, count in behavior_counts.items():
                if count > 0:
                    pct = count / total_events * 100
                    print(f"  {behavior:12s}: {count:6,} ({pct:5.2f}%)")

        queue_stats = writer.get_stats()
        print(f"\n📦 队列统计:")
        print(f"  写入总数: {queue_stats['total_written']:,}")
        print(f"  丢弃事件: {queue_stats['dropped']:,}")
        print(f"  剩余队列: {queue_stats['queue_size']}/{args.queue_size}")

        print("=" * 60)
        print("✅ 程序已安全退出")


if __name__ == '__main__':
    main()