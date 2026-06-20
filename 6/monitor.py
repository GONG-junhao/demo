"""
监控线程模块
===========
独立的监控线程，定期采样实验指标并写入CSV文件
"""

import time
import threading
import csv
import os
from datetime import datetime, timezone, timedelta
from typing import Dict, Optional, List, Union


# 背压组件(b): 水位线阈值配置
HIGH_THRESHOLD = 0.85  # 85% 载荷触发背压
LOW_THRESHOLD = 0.30   # 30% 载荷解除背压


class MonitorThread:
    """独立监控线程 - 定期采样实验指标"""

    def __init__(self, event_queue, output_file: str = "experiment_metrics.csv",
                 producer_rate: int = 30, consumer_time: Union[float, List[float]] = 0.1,
                 n_consumers: int = 4, max_capacity: int = 1000,
                 sample_interval: float = 0.5):
        """
        Parameters
        ----------
        event_queue : queue.Queue
            共享事件队列
        output_file : str
            输出CSV文件路径
        producer_rate : int
            配置的生产速率
        consumer_time : float or List[float]
            配置的单条处理耗时
        n_consumers : int
            消费者线程数
        max_capacity : int
            队列最大容量（无限队列设为-1）
        sample_interval : float
            采样间隔（秒）
        """
        self.event_queue = event_queue
        self.output_file = output_file
        self.producer_rate = producer_rate
        self.consumer_time = consumer_time
        self.n_consumers = n_consumers
        self.max_capacity = max_capacity
        self.sample_interval = sample_interval

        self.start_time = 0.0
        self.is_running = False
        self.thread = None
        self.lock = threading.Lock()

        # 存储原始配置值
        self.producer_rate = producer_rate
        self.consumer_time = consumer_time

        # 计算平均处理耗时
        if isinstance(consumer_time, list):
            self.avg_consumer_time = sum(consumer_time) / len(consumer_time)
        else:
            self.avg_consumer_time = consumer_time

        # 背压状态
        self.backpressure_active = False

    def _write_header(self):
        """写入CSV文件头"""
        header = [
            'timestamp',
            'elapsed_sec',
            'queue_depth',
            'max_capacity',
            'load_pct',
            'producer_rate',
            'consumer_time',
            'n_consumers',
            'backpressure_on'
        ]

        with open(self.output_file, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(header)

    def _sample_metrics(self) -> Dict[str, Union[str, int, float, bool]]:
        """采样当前指标"""
        current_time = time.time()
        elapsed = current_time - self.start_time

        # 获取队列深度
        try:
            queue_depth = self.event_queue.qsize()
        except Exception:
            queue_depth = 0

        # 计算载荷率
        if self.max_capacity > 0:
            load_pct = queue_depth / self.max_capacity
        else:
            load_pct = 0.0  # 无限队列无法计算载荷率

        # 判断是否启用背压（载荷率超过80%认为启用背压）
        backpressure_on = load_pct > 0.8 if self.max_capacity > 0 else False

        # 时间戳
        timestamp = datetime.now(timezone(timedelta(hours=8))).isoformat()

        return {
            'timestamp': timestamp,
            'elapsed_sec': elapsed,
            'queue_depth': queue_depth,
            'max_capacity': self.max_capacity,
            'load_pct': load_pct,
            'producer_rate': self.producer_rate,
            'consumer_time': self.avg_consumer_time,
            'n_consumers': self.n_consumers,
            'backpressure_on': backpressure_on
        }

    def _monitor_loop(self):
        """监控主循环"""
        print(f"🔍 监控线程已启动，采样间隔: {self.sample_interval} 秒")

        while self.is_running:
            try:
                # 采样指标
                metrics = self._sample_metrics()
                queue_depth = metrics['queue_depth']
                max_capacity = self.max_capacity
                load_pct = queue_depth / max_capacity if max_capacity > 0 else 0.0

                # 背压组件(b): 水位线探针与报警
                if load_pct >= HIGH_THRESHOLD:
                    # 触发背压：终端打印警报
                    if not self.backpressure_active:
                        print(f"⚠️ 触发背压：下游过载，强制削峰中... (水位: {load_pct:.1%})")
                        self.backpressure_active = True
                elif load_pct <= LOW_THRESHOLD and self.backpressure_active:
                    print(f"🟢 压力缓解：逐渐恢复吞吐 (水位: {load_pct:.1%})")
                    self.backpressure_active = False

                # 追加写入CSV文件
                with open(self.output_file, 'a', newline='', encoding='utf-8') as f:
                    writer = csv.writer(f)
                    writer.writerow([
                        metrics['timestamp'],
                        f"{metrics['elapsed_sec']:.3f}",
                        metrics['queue_depth'],
                        metrics['max_capacity'],
                        f"{metrics['load_pct']:.4f}",
                        self.producer_rate,  # 直接使用配置的生产速率
                        f"{self.avg_consumer_time:.6f}",  # 使用平均处理耗时
                        self.n_consumers,  # 消费者线程数
                        int(self.backpressure_active)  # 转换为整数 (0/1)
                    ])

                # 等待下一次采样
                time.sleep(self.sample_interval)

            except Exception as e:
                if self.is_running:
                    print(f"❌ 监控线程异常: {e}")
                break

        print(f"🟡 监控线程已停止")

    def start(self):
        """启动监控线程"""
        with self.lock:
            if self.is_running:
                print("⚠️  监控线程已在运行")
                return

            self.start_time = time.time()

            # 每次都重新写入表头，确保列名与当前配置一致
            # 先清空旧数据（如果有），再写入新表头
            self._write_header()

            self.is_running = True
            self.thread = threading.Thread(target=self._monitor_loop, name="MonitorThread", daemon=True)
            self.thread.start()

    def stop(self):
        """停止监控线程（幂等操作，可安全重复调用）"""
        with self.lock:
            if not self.is_running:
                return  # 已经停止，直接返回

            print("⏹️  正在停止监控线程...")
            self.is_running = False

        # 等待线程结束
        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=2.0)

    def is_alive(self) -> bool:
        """检查监控线程是否存活"""
        return self.thread is not None and self.thread.is_alive()

    def get_summary(self) -> Dict:
        """获取监控摘要"""
        if not os.path.exists(self.output_file):
            return {
                'total_samples': 0,
                'file_exists': False,
                'max_queue_depth': 0,
                'max_load_pct': 0.0,
                'output_file': self.output_file
            }

        # 读取CSV文件统计
        total_samples = 0
        max_queue_depth = 0
        max_load_pct = 0.0

        try:
            with open(self.output_file, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                
                # 验证表头是否存在
                if reader.fieldnames is None or 'queue_depth' not in reader.fieldnames:
                    print(f"⚠️  监控文件表头缺失或不匹配，列名: {reader.fieldnames}")
                    # 尝试按位置读取（兼容无表头的旧文件）
                    f.seek(0)
                    for line in f:
                        parts = line.strip().split(',')
                        if len(parts) >= 3:
                            total_samples += 1
                            try:
                                queue_depth = int(parts[2])  # 第3列是 queue_depth
                                max_queue_depth = max(max_queue_depth, queue_depth)
                            except (ValueError, IndexError):
                                pass
                            try:
                                load_pct = float(parts[4]) if len(parts) >= 5 else 0  # 第5列是 load_pct
                                max_load_pct = max(max_load_pct, load_pct)
                            except (ValueError, IndexError):
                                pass
                    return {
                        'total_samples': total_samples,
                        'file_exists': True,
                        'max_queue_depth': max_queue_depth,
                        'max_load_pct': max_load_pct,
                        'output_file': self.output_file
                    }
                
                for row in reader:
                    total_samples += 1
                    max_queue_depth = max(max_queue_depth, int(row['queue_depth']))
                    max_load_pct = max(max_load_pct, float(row['load_pct']))
        except Exception as e:
            print(f"⚠️  读取监控文件异常: {e}")

        return {
            'total_samples': total_samples,
            'file_exists': True,
            'max_queue_depth': max_queue_depth,
            'max_load_pct': max_load_pct,
            'output_file': self.output_file
        }


# 简化的接口函数
def create_monitor(event_queue, output_file: str = "experiment_metrics.csv",
                  producer_rate: int = 30, consumer_time: Union[float, List[float]] = 0.1,
                  n_consumers: int = 4, max_capacity: int = 1000,
                  sample_interval: float = 0.5) -> MonitorThread:
    """
    创建监控线程的便捷函数

    Parameters
    ----------
    event_queue : queue.Queue
        共享事件队列
    output_file : str
        输出CSV文件路径
    producer_rate : int
        配置的生产速率
    consumer_time : float or List[float]
        配置的单条处理耗时
    n_consumers : int
        消费者线程数
    max_capacity : int
        队列最大容量
    sample_interval : float
        采样间隔（秒）

    Returns
    -------
    MonitorThread
        监控线程实例
    """
    return MonitorThread(
        event_queue=event_queue,
        output_file=output_file,
        producer_rate=producer_rate,
        consumer_time=consumer_time,
        n_consumers=n_consumers,
        max_capacity=max_capacity,
        sample_interval=sample_interval
    )