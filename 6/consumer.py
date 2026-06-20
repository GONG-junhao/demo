"""
M2 实时事件流数据消费者（Consumer）- Micro-Batch 版本
=====================================================
功能：
  - 多线程监听 queue.Queue 并持续 get() 数据
  - 消费者线程数量可配置
  - 单个消费者的处理耗时可独立配置
  - 支持数据持久化到文件
  - 支持优雅退出
  - 嵌入特征预处理 Pipeline（基于 sklearn.pipeline.Pipeline）
  - 嵌入 ML 模型进行实时预测（基于 joblib.load 的 RandomForest 模型）
  - Micro-Batch 批量推理：累积 BATCH_SIZE 条或超时 BATCH_TIMEOUT 后批量调用 model.predict()

使用方式：
  python consumer.py [--threads 4] [--batch-size 50] [--batch-timeout 0.5] [--load-model ../7/model.pkl]

示例:
  python consumer.py                              # 4 个消费者线程，默认 batch 模式
  python consumer.py --batch-size 100             # 每批 100 条
  python consumer.py --batch-timeout 1.0          # 超时 1.0 秒强制推理
  python consumer.py --load-model ../7/model.pkl  # 加载模型进行批量预测
"""
import json
import time
import signal
import argparse
import queue
import threading
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional
import numpy as np
import joblib
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler, OneHotEncoder, FunctionTransformer
from sklearn.impute import SimpleImputer
import pandas as pd
from shared_queue import SharedQueue


# ============================================================
# 1. 事件 -> DataFrame 转换器（兼容 sklearn Pipeline 输入）
# ============================================================

def events_to_dataframe(events: List[Dict]) -> pd.DataFrame:
    """
    将原始事件列表转换为 sklearn Pipeline 期望的 DataFrame 格式
    
    模型期望的输入列:
    - user_id (str)
    - item_id (str)
    - category_id (str)
    - behavior_type (str)
    - timestamp (int)
    - hour (int)
    - day (int)
    
    Parameters
    ----------
    events : List[Dict]
        原始事件列表
        
    Returns
    -------
    pd.DataFrame
        符合 sklearn Pipeline 输入格式的 DataFrame
    """
    rows = []
    for event in events:
        # 提取 timestamp（优先使用整型时间戳）
        timestamp = 0
        if 'timestamp' in event:
            try:
                timestamp = int(event['timestamp'])
            except (ValueError, TypeError):
                timestamp = 0
        elif 'event_time' in event:
            try:
                dt = datetime.fromisoformat(str(event['event_time']).replace('Z', '+00:00'))
                timestamp = int(dt.timestamp())
            except (ValueError, TypeError):
                timestamp = 0

        # 提取 hour 和 day（从 timestamp 派生，与 train_model.py 一致）
        hour = 0
        day = 0
        if timestamp > 0:
            try:
                dt = datetime.fromtimestamp(timestamp, tz=timezone(timedelta(hours=8)))
                hour = dt.hour
                day = dt.day
            except (ValueError, TypeError, OSError):
                pass

        row = {
            'user_id': str(event.get('user_id', '0')),
            'item_id': str(event.get('item_id', '0')),
            'category_id': str(event.get('category_id', '0')),
            'behavior_type': str(event.get('behavior_type', 'pv')),
            'timestamp': timestamp,
            'hour': hour,
            'day': day,
        }
        rows.append(row)

    return pd.DataFrame(rows)


def event_to_dataframe(event: Dict) -> pd.DataFrame:
    """将单条事件转换为 DataFrame（用于单条预测）"""
    return events_to_dataframe([event])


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
# 3. 消费者处理逻辑
# ============================================================

class Consumer:
    """单个消费者 - 从队列获取数据并处理 (Micro-Batch 模式)"""

    def __init__(self, consumer_id: int, event_queue: queue.Queue,
                 processing_time: float, output_file: Optional[str] = None,
                 enable_pipeline: bool = True,
                 load_pipeline_path: Optional[str] = None,
                 load_model_path: Optional[str] = None,
                 print_transform: bool = False,
                 scored_output_file: Optional[str] = None,
                 batch_size: int = 50,
                 batch_timeout: float = 0.5):
        """
        Parameters
        ----------
        consumer_id : int
            消费者 ID
        event_queue : queue.Queue
            共享事件队列
        processing_time : float
            处理每条数据的时间（秒）
        output_file : Optional[str]
            输出文件路径，如果提供则持久化数据
        enable_pipeline : bool
            是否启用特征预处理 Pipeline
        load_pipeline_path : Optional[str]
            加载离线拟合的 Pipeline 文件路径
        load_model_path : Optional[str]
            加载 ML 模型文件路径（使用 joblib.load）
        print_transform : bool
            是否打印原始值与标准化后的对比
        scored_output_file : Optional[str]
            打标事件输出文件 (scored_events.csv)
        batch_size : int
            Micro-Batch 大小：累积多少条数据后触发批量推理（默认 50）
        batch_timeout : float
            Micro-Batch 超时（秒）：即使未攒满 batch_size，超时后也强制推理已累积的数据（默认 0.5）
        """
        self.consumer_id = consumer_id
        self.event_queue = event_queue
        self.processing_time = processing_time
        self.output_file = output_file
        self.enable_pipeline = enable_pipeline
        self.load_pipeline_path = load_pipeline_path
        self.load_model_path = load_model_path
        self.print_transform = print_transform
        self.scored_output_file = scored_output_file

        # Micro-Batch 配置
        self.batch_size = batch_size
        self.batch_timeout = batch_timeout

        self.total_processed = 0
        self.total_processing_time = 0.0
        self.total_feature_vectors = 0
        self.total_predictions = 0
        self.total_buy_predictions = 0
        self.total_batches = 0  # 批量推理次数
        self.lock = threading.Lock()

        # scored_events.csv 的文件锁（避免多线程写入冲突）
        self.scored_file_lock = threading.Lock()

        # ✅ 一次性加载模型对象到内存（处理循环外 - __init__ 方法中）
        self.model = None
        if self.load_model_path:
            try:
                # ✅ 模型加载逻辑置于处理循环之外，模型对象常驻内存
                self.model = joblib.load(self.load_model_path)
                print(f"🤖 消费者 {self.consumer_id} 已加载 ML 模型: {self.load_model_path}")
            except Exception as e:
                print(f"⚠️ 消费者 {self.consumer_id} 加载模型失败: {e}，将不使用模型预测")
                self.model = None

        # Micro-Batch 统计信息打印
        print(f"📦 消费者 {self.consumer_id} Micro-Batch 配置: size={self.batch_size}, timeout={self.batch_timeout}s")

        # 初始化 scored_events.csv 文件（写入 CSV 表头）
        if self.scored_output_file and self.consumer_id == 1:
            try:
                # 只让消费者 1 创建文件并写入表头
                import csv
                with open(self.scored_output_file, 'w', newline='', encoding='utf-8') as f:
                    writer = csv.writer(f)
                    # CSV 表头：原始字段 + predicted_label + buy_probability
                    writer.writerow([
                        'event_time', 'timestamp', 'user_id', 'item_id',
                        'category_id', 'behavior_type', 'session_id',
                        'predicted_label', 'buy_probability'
                    ])
                print(f"📊 消费者 {self.consumer_id} 已创建 scored_events.csv: {self.scored_output_file}")
            except Exception as e:
                print(f"⚠️ 消费者 {self.consumer_id} 创建 scored_events.csv 失败: {e}")

        # 初始化特征预处理 Pipeline
        # 注意：当加载了 sklearn 模型时，模型内部已包含预处理逻辑，
        # 不需要额外的 preprocess_pipeline
        self.preprocess_pipeline = None
        if self.enable_pipeline and not self.load_model_path:
            if self.load_pipeline_path:
                # 加载离线拟合的 Pipeline（仅在没有 sklearn 模型时使用）
                import pickle
                try:
                    with open(self.load_pipeline_path, 'rb') as f:
                        self.preprocess_pipeline = pickle.load(f)
                    print(f"🔧 消费者 {self.consumer_id} 已加载离线 Pipeline: {self.load_pipeline_path}")
                except Exception as e:
                    print(f"⚠️ 消费者 {self.consumer_id} 加载 Pipeline 失败: {e}")
                    self.preprocess_pipeline = None
            else:
                # 没有离线 pipeline 也没有 sklearn 模型时，不需要 preprocess_pipeline
                print(f"🔧 消费者 {self.consumer_id}: 未配置 Pipeline，将跳过特征预处理")
        elif self.load_model_path:
            print(f"🔧 消费者 {self.consumer_id}: 使用 sklearn 模型内置预处理")

    def print_transform_result(self, event: Dict, feature_vector: np.ndarray):
        """打印原始值与标准化后的对比"""
        item_id = event.get('item_id', '0')
        timestamp = event.get('timestamp', '0')
        behavior_type = event.get('behavior_type', 'view')

        try:
            category_id = int(event.get('category_id', 0))
        except (ValueError, TypeError):
            try:
                category_id = int(item_id) % 100
            except (ValueError, TypeError):
                category_id = 0

        user_id = event.get('user_id', '0')
        try:
            session_id_num = int(str(user_id)[-4:]) if str(user_id).isdigit() else 0
        except (ValueError, TypeError):
            session_id_num = 0

        try:
            ts_int = int(timestamp)
            dt = datetime.fromtimestamp(ts_int, tz=timezone(timedelta(hours=8)))
            hour = dt.hour
            day_of_week = dt.weekday()
        except (ValueError, TypeError, OSError):
            hour = 0
            day_of_week = 0

        print(f"  [{self.consumer_id}] 原始值: "
              f"category_id={category_id}, timestamp={timestamp}, "
              f"session_id_num={session_id_num}, behavior_type={behavior_type}, "
              f"hour={hour}, day_of_week={day_of_week}")
        print(f"  [{self.consumer_id}] 标准化: {feature_vector.tolist()}")

    def process_event(self, event_data: str) -> Dict:
        """处理单条事件数据"""
        event = json.loads(event_data)

        if self.processing_time > 0:
            time.sleep(self.processing_time)

        if self.output_file:
            with open(self.output_file, 'a', encoding='utf-8') as f:
                f.write(event_data + '\n')

        return event

    def process_batch(self, events: List[str]) -> Dict:
        """批量处理事件数据（带特征预处理）"""
        parsed_events = [json.loads(e) for e in events]

        if self.processing_time > 0:
            time.sleep(self.processing_time * len(events) * 0.1)

        feature_matrix = None
        if self.enable_pipeline and self.preprocess_pipeline:
            try:
                feature_matrix = self.preprocess_pipeline.transform(parsed_events)
                self.total_feature_vectors += len(feature_matrix)

                if self.print_transform and feature_matrix is not None:
                    for i, event in enumerate(parsed_events):
                        self.print_transform_result(event, feature_matrix[i])
            except Exception as e:
                print(f"⚠️ 消费者 {self.consumer_id} 特征提取失败: {e}")

        if self.output_file:
            with open(self.output_file, 'a', encoding='utf-8') as f:
                for event in parsed_events:
                    f.write(json.dumps(event, ensure_ascii=False) + '\n')

        return {
            'events': parsed_events,
            'features': feature_matrix,
            'batch_size': len(events)
        }

    def run(self, shutdown: GracefulShutdown):
        """
        消费者主循环 - Micro-Batch 批量处理数据
        ========================================
        双触发条件：
          1. 攒满 BATCH_SIZE 条数据 -> 立即触发批量推理
          2. 距离上次推理超过 BATCH_TIMEOUT 秒 -> 超时强制推理已累积的数据

        Parameters
        ----------
        shutdown : GracefulShutdown
            优雅停机控制器
        """
        status_msg = "🔵 消费者 [Micro-Batch]"
        if self.model:
            status_msg += " [Model]"
        if self.scored_output_file:
            status_msg += " [ScoredOutput]"
        status_msg += f" {self.consumer_id} 已启动"
        print(status_msg)

        # Micro-Batch 缓冲区与时间戳
        buffer = []
        last_flush = time.time()

        while not shutdown.should_stop:
            try:
                # ===== 从队列累积数据 =====
                # queue.get(timeout=0.1)：如果 0.1 秒内没有新数据，抛出 queue.Empty
                # 这样循环不会被"卡死"，可以继续检查是否该触发超时刷新
                event_data = self.event_queue.get(timeout=0.1)
                buffer.append(event_data)
            except queue.Empty:
                pass  # 没有新数据，继续检查触发条件
            except Exception as e:
                print(f"❌ 消费者 {self.consumer_id} 获取数据异常: {e}")
                continue

            # ===== 双触发条件判断 =====
            # 触发推理的两个条件：攒满 B 条 或 超时
            now = time.time()
            should_flush = (
                len(buffer) >= self.batch_size or
                (buffer and (now - last_flush) > self.batch_timeout)
            )

            if should_flush:
                # ===== 批量推理处理 =====
                batch_start = time.time()

                try:
                    # 解析 buffer 中所有事件
                    parsed_events = []
                    for event_data in buffer:
                        try:
                            event = json.loads(event_data)
                            parsed_events.append(event)
                            self.event_queue.task_done()
                        except json.JSONDecodeError:
                            continue

                    if parsed_events:
                        # ✅ 使用 sklearn 模型进行批量预测
                        if self.model is not None:
                            try:
                                # 将批量事件转换为 DataFrame
                                batch_features = events_to_dataframe(parsed_events)

                                # ==================== 批量模型推理 ====================
                                # predict(X) 返回类别标签数组 [0, 1, 0, 1, ...]
                                preds = self.model.predict(batch_features)

                                # predict_proba(X) 返回概率数组 [[P0, P1], [P0, P1], ...]
                                probs = None
                                try:
                                    transformed_features = self.model[:-1].transform(batch_features)
                                    classifier = self.model[-1]
                                    if hasattr(classifier, 'predict_proba'):
                                        probs = classifier.predict_proba(transformed_features)
                                except Exception:
                                    probs = None

                                # ==================== 结果回流 ====================
                                # 将预测标签和概率分数追加到每个事件中
                                for i, event in enumerate(parsed_events):
                                    event['predicted_label'] = int(preds[i])
                                    if probs is not None and len(probs[i]) > 1:
                                        event['buy_probability'] = float(probs[i][1])
                                    else:
                                        event['buy_probability'] = 0.0

                                # 更新统计
                                with self.lock:
                                    self.total_predictions += len(parsed_events)
                                    buy_count = sum(1 for e in parsed_events if e['predicted_label'] == 1)
                                    self.total_buy_predictions += buy_count

                                # ==================== 终端展示 ====================
                                self.total_batches += 1
                                if self.total_batches % 5 == 0 or len(parsed_events) == self.batch_size:
                                    pred_label = "购买" if parsed_events[0]['predicted_label'] == 1 else "非购买"
                                    print(f"  [{self.consumer_id}] 🎯 Batch #{self.total_batches}: "
                                          f"size={len(parsed_events)}, "
                                          f"购买数={buy_count}, "
                                          f"示例: user_id={parsed_events[0].get('user_id', 'N/A')}, "
                                          f"predicted_label={parsed_events[0]['predicted_label']} ({pred_label}), "
                                          f"buy_probability={parsed_events[0]['buy_probability']:.4f}")

                                # ==================== 结果持久化 ====================
                                if self.scored_output_file:
                                    try:
                                        import csv
                                        with self.scored_file_lock:
                                            with open(self.scored_output_file, 'a', newline='', encoding='utf-8') as f:
                                                writer = csv.writer(f)
                                                for event in parsed_events:
                                                    writer.writerow([
                                                        event.get('event_time', ''),
                                                        event.get('timestamp', ''),
                                                        event.get('user_id', ''),
                                                        event.get('item_id', ''),
                                                        event.get('category_id', ''),
                                                        event.get('behavior_type', ''),
                                                        event.get('session_id', ''),
                                                        event['predicted_label'],
                                                        f"{event['buy_probability']:.6f}"
                                                    ])
                                    except Exception as e:
                                        print(f"  [{self.consumer_id}] ⚠️ 写入 scored_events.csv 失败: {e}")

                            except Exception as e:
                                print(f"  [{self.consumer_id}] ⚠️ 批量模型预测失败: {e}")

                        # 模拟数据处理耗时（批量处理时按批次计算）
                        if self.processing_time > 0:
                            time.sleep(self.processing_time * len(parsed_events) * 0.1)

                        # 持久化到文件（如果配置了输出文件）
                        if self.output_file:
                            with self.lock:
                                with open(self.output_file, 'a', encoding='utf-8') as f:
                                    for event in parsed_events:
                                        f.write(json.dumps(event, ensure_ascii=False) + '\n')

                        # 更新统计
                        batch_time = time.time() - batch_start
                        with self.lock:
                            self.total_processed += len(parsed_events)
                            self.total_processing_time += batch_time

                    # 清空 buffer 并更新时间戳
                    buffer.clear()
                    last_flush = time.time()

                except Exception as e:
                    print(f"  [{self.consumer_id}] ⚠️ 批量处理异常: {e}")
                    buffer.clear()
                    last_flush = time.time()

        # ===== 退出前处理剩余的 buffer 数据 =====
        if buffer:
            print(f"  [{self.consumer_id}] 🔄 退出前处理剩余 {len(buffer)} 条数据...")
            try:
                parsed_events = []
                for event_data in buffer:
                    try:
                        event = json.loads(event_data)
                        parsed_events.append(event)
                        self.event_queue.task_done()
                    except json.JSONDecodeError:
                        continue

                if parsed_events and self.model is not None:
                    batch_features = events_to_dataframe(parsed_events)
                    preds = self.model.predict(batch_features)
                    probs = None
                    try:
                        transformed_features = self.model[:-1].transform(batch_features)
                        classifier = self.model[-1]
                        if hasattr(classifier, 'predict_proba'):
                            probs = classifier.predict_proba(transformed_features)
                    except Exception:
                        pass

                    for i, event in enumerate(parsed_events):
                        event['predicted_label'] = int(preds[i])
                        event['buy_probability'] = float(probs[i][1]) if probs is not None and len(probs[i]) > 1 else 0.0

                    with self.lock:
                        self.total_predictions += len(parsed_events)
                        self.total_buy_predictions += sum(1 for e in parsed_events if e['predicted_label'] == 1)
                        self.total_processed += len(parsed_events)

                    if self.scored_output_file:
                        import csv
                        with self.scored_file_lock:
                            with open(self.scored_output_file, 'a', newline='', encoding='utf-8') as f:
                                writer = csv.writer(f)
                                for event in parsed_events:
                                    writer.writerow([
                                        event.get('event_time', ''),
                                        event.get('timestamp', ''),
                                        event.get('user_id', ''),
                                        event.get('item_id', ''),
                                        event.get('category_id', ''),
                                        event.get('behavior_type', ''),
                                        event.get('session_id', ''),
                                        event['predicted_label'],
                                        f"{event['buy_probability']:.6f}"
                                    ])
            except Exception as e:
                print(f"  [{self.consumer_id}] ⚠️ 处理剩余数据失败: {e}")

        print(f"🟡 消费者 {self.consumer_id} 已停止 (共处理 {self.total_batches} 个 batch)")

    def _process_batch(self, batch: List[str]):
        """处理批次数据 (保留用于兼容)"""
        if not batch:
            return

        start_time = time.time()

        if self.enable_pipeline:
            result = self.process_batch(batch)
        else:
            for event_data in batch:
                self.process_event(event_data)

        processing_time = time.time() - start_time
        with self.lock:
            self.total_processed += len(batch)
            self.total_processing_time += processing_time

        for _ in batch:
            self.event_queue.task_done()

    def get_stats(self) -> Dict[str, float]:
        """获取消费者统计信息"""
        with self.lock:
            avg_processing_time = (
                self.total_processing_time / self.total_processed
                if self.total_processed > 0 else 0.0
            )
            stats = {
                'consumer_id': self.consumer_id,
                'total_processed': self.total_processed,
                'total_processing_time': self.total_processing_time,
                'avg_processing_time': avg_processing_time,
                'total_feature_vectors': self.total_feature_vectors,
                'total_batches': self.total_batches
            }
            if self.total_predictions > 0:
                stats['total_predictions'] = self.total_predictions
                stats['total_buy_predictions'] = self.total_buy_predictions
                stats['buy_rate'] = self.total_buy_predictions / self.total_predictions * 100
            return stats


# ============================================================
# 4. 消费者管理器
# ============================================================

class ConsumerManager:
    """消费者管理器 - 管理多个消费者线程"""

    def __init__(self, event_queue: queue.Queue, num_threads: int,
                 processing_time, output_file: Optional[str] = None,
                 enable_pipeline: bool = True,
                 load_pipeline_path: Optional[str] = None,
                 load_model_path: Optional[str] = None,
                 print_transform: bool = False,
                 scored_output_file: Optional[str] = None,
                 batch_size: int = 50,
                 batch_timeout: float = 0.5):
        """
        Parameters
        ----------
        event_queue : queue.Queue
            共享事件队列
        num_threads : int
            消费者线程数量
        processing_time : float or List[float]
            处理每条数据的时间（秒），可以是单个值或列表
        output_file : Optional[str]
            输出文件路径
        enable_pipeline : bool
            是否启用特征预处理 Pipeline
        load_pipeline_path : Optional[str]
            加载离线拟合的 Pipeline 文件路径
        load_model_path : Optional[str]
            加载 ML 模型文件路径
        print_transform : bool
            是否打印原始值与标准化后的对比
        scored_output_file : Optional[str]
            打标事件输出文件路径（scored_events.csv）
        batch_size : int
            Micro-Batch 大小
        batch_timeout : float
            Micro-Batch 超时（秒）
        """
        self.event_queue = event_queue
        self.num_threads = num_threads

        # 处理processing_time参数：支持单个值或列表
        if isinstance(processing_time, (list, tuple)):
            if len(processing_time) != num_threads:
                print(f"⚠️  警告: 处理耗时列表长度({len(processing_time)})与线程数({num_threads})不匹配")
                if len(processing_time) < num_threads:
                    processing_time = list(processing_time) + [processing_time[-1]] * (num_threads - len(processing_time))
                else:
                    processing_time = processing_time[:num_threads]
            self.processing_times = processing_time
        else:
            self.processing_times = [processing_time] * num_threads

        self.output_file = output_file
        self.enable_pipeline = enable_pipeline
        self.load_pipeline_path = load_pipeline_path
        self.load_model_path = load_model_path
        self.print_transform = print_transform
        self.scored_output_file = scored_output_file
        self.batch_size = batch_size
        self.batch_timeout = batch_timeout
        self.consumers: List[Consumer] = []
        self.threads: List[threading.Thread] = []
        self.start_time = 0.0

    def start(self, shutdown: GracefulShutdown):
        """启动所有消费者线程"""
        self.start_time = time.time()
        shutdown_obj = shutdown

        for i in range(self.num_threads):
            consumer_processing_time = self.processing_times[i]

            consumer = Consumer(
                consumer_id=i + 1,
                event_queue=self.event_queue,
                processing_time=consumer_processing_time,
                output_file=self.output_file if i == 0 else None,
                enable_pipeline=self.enable_pipeline,
                load_pipeline_path=self.load_pipeline_path,
                load_model_path=self.load_model_path,
                print_transform=self.print_transform,
                scored_output_file=self.scored_output_file,
                batch_size=self.batch_size,
                batch_timeout=self.batch_timeout
            )
            self.consumers.append(consumer)

            thread = threading.Thread(
                target=consumer.run,
                args=(shutdown_obj,),
                name=f"Consumer-{i+1}",
                daemon=True
            )
            thread.start()
            self.threads.append(thread)

    def wait_for_completion(self):
        """等待所有消费者线程完成"""
        for thread in self.threads:
            thread.join()

    def get_stats(self) -> Dict:
        """获取所有消费者的统计信息"""
        total_processed = 0
        total_processing_time = 0.0
        total_feature_vectors = 0
        total_predictions = 0
        total_buy_predictions = 0

        consumer_stats = []
        for consumer in self.consumers:
            stats = consumer.get_stats()
            consumer_stats.append(stats)
            total_processed += stats['total_processed']
            total_processing_time += stats['total_processing_time']
            total_feature_vectors += stats.get('total_feature_vectors', 0)
            total_predictions += stats.get('total_predictions', 0)
            total_buy_predictions += stats.get('total_buy_predictions', 0)

        elapsed = time.time() - self.start_time
        avg_processing_time = (
            total_processing_time / total_processed
            if total_processed > 0 else 0.0
        )
        throughput = total_processed / elapsed if elapsed > 0 else 0.0

        result = {
            'total_processed': total_processed,
            'total_processing_time': total_processing_time,
            'avg_processing_time': avg_processing_time,
            'throughput': throughput,
            'elapsed_time': elapsed,
            'queue_size': self.event_queue.qsize(),
            'total_feature_vectors': total_feature_vectors,
            'consumer_details': consumer_stats
        }

        if total_predictions > 0:
            result['total_predictions'] = total_predictions
            result['total_buy_predictions'] = total_buy_predictions
            result['buy_rate'] = total_buy_predictions / total_predictions * 100

        return result

    def print_stats(self):
        """打印统计信息"""
        stats = self.get_stats()

        print("\n📊 消费者统计")
        print("=" * 60)
        print(f"总处理数: {stats['total_processed']:,}")
        print(f"总处理时间: {stats['total_processing_time']:.2f} 秒")
        print(f"平均处理时间: {stats['avg_processing_time']:.4f} 秒/条")
        print(f"吞吐量: {stats['throughput']:.2f} 条/秒")
        print(f"运行时间: {stats['elapsed_time']:.2f} 秒")
        print(f"剩余队列: {stats['queue_size']}")
        if stats['total_feature_vectors'] > 0:
            print(f"特征向量总数: {stats['total_feature_vectors']:,}")

        if 'total_predictions' in stats and stats['total_predictions'] > 0:
            print(f"\n🤖 模型预测统计:")
            print(f"  总预测数: {stats['total_predictions']:,}")
            print(f"  预测购买数: {stats['total_buy_predictions']:,}")
            print(f"  购买率: {stats['buy_rate']:.2f}%")

        print(f"\n各消费者详情:")
        print("-" * 60)
        for consumer_stat in stats['consumer_details']:
            feat_vecs = consumer_stat.get('total_feature_vectors', 0)
            feat_info = f" | 特征向量: {feat_vecs:,}" if feat_vecs > 0 else ""
            pred_info = ""
            if 'total_predictions' in consumer_stat and consumer_stat['total_predictions'] > 0:
                pred_info = f" | 预测: {consumer_stat['total_predictions']:,} (购买率: {consumer_stat.get('buy_rate', 0):.1f}%)"
            print(f"  消费者 {consumer_stat['consumer_id']}: "
                  f"处理 {consumer_stat['total_processed']:,} 条, "
                  f"平均 {consumer_stat['avg_processing_time']:.4f} 秒/条{feat_info}{pred_info}")


# ============================================================
# 5. 主流程
# ============================================================

def main():
    """主流程：启动消费者监听线程"""
    parser = argparse.ArgumentParser(
        description='M2 实时事件流数据消费者（Micro-Batch 版本）',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python consumer.py                              # 4 个消费者线程，默认 batch 模式
  python consumer.py --batch-size 100             # 每批 100 条
  python consumer.py --batch-timeout 1.0          # 超时 1.0 秒强制推理
  python consumer.py --load-model ../7/model.pkl  # 加载模型进行批量预测
        """
    )
    parser.add_argument('--threads', type=int, default=4,
                       help='消费者线程数量（默认: 4）')
    parser.add_argument('--processing-time', type=str, default='0.1',
                       help='处理每条数据的耗时（秒），可以是单个值或逗号分隔的列表（默认: 0.1）')
    parser.add_argument('--output', type=str, default=None,
                       help='输出文件路径（JSON Lines 格式）')
    parser.add_argument('--queue-size', type=int, default=1000,
                       help='队列大小（默认: 1000）')
    parser.add_argument('--no-pipeline', action='store_true',
                       help='禁用特征预处理 Pipeline')
    parser.add_argument('--load-pipeline', type=str, default=None,
                       help='加载离线拟合的 Pipeline 文件路径（默认: 不使用离线 Pipeline）')
    parser.add_argument('--load-model', type=str, default=None,
                       help='加载 ML 模型文件路径（使用 joblib.load，如 ../7/model.pkl）')
    parser.add_argument('--print-transform', action='store_true',
                       help='在终端打印原始值与标准化后的对比（每条数据处理时打印）')
    parser.add_argument('--batch-size', type=int, default=50,
                       help='Micro-Batch 大小：累积多少条数据后触发批量推理（默认: 50）')
    parser.add_argument('--batch-timeout', type=float, default=0.5,
                       help='Micro-Batch 超时（秒）：超时后强制推理已累积的数据（默认: 0.5）')

    args = parser.parse_args()

    # 解析处理耗时参数
    try:
        if ',' in args.processing_time:
            processing_time = [float(t.strip()) for t in args.processing_time.split(',')]
        else:
            processing_time = float(args.processing_time)
    except ValueError:
        print(f"❌ 错误: 无效的处理耗时参数: {args.processing_time}")
        print("   请使用单个数值（如 0.1）或逗号分隔的列表（如 0.1,0.2,0.3）")
        return

    enable_pipeline = not args.no_pipeline
    load_pipeline_path = args.load_pipeline
    load_model_path = args.load_model
    print_transform = args.print_transform
    batch_size = args.batch_size
    batch_timeout = args.batch_timeout

    # 验证参数
    if print_transform and not enable_pipeline and not load_pipeline_path:
        print("❌ 错误: 使用 --print-transform 需要启用 Pipeline (--no-pipeline 未设置) 或加载离线 Pipeline")
        return

    print("=" * 60)
    print("🚀 M2 实时事件流数据消费者（Micro-Batch 版本）")
    print("=" * 60)
    print(f"🔧 消费者线程数: {args.threads}")
    print(f"📦 Micro-Batch 配置:")
    print(f"   Batch Size: {batch_size} 条")
    print(f"   Batch Timeout: {batch_timeout} 秒")
    print(f"🔬 特征预处理 Pipeline: {'启用' if enable_pipeline else '禁用'}")
    if load_pipeline_path:
        print(f"📂 加载离线 Pipeline: {load_pipeline_path}")
    if load_model_path:
        print(f"🤖 加载 ML 模型: {load_model_path}")
    if print_transform:
        print(f"📊 打印转换结果: 启用")

    # 打印处理耗时配置
    if isinstance(processing_time, list):
        print(f"⏱️  处理耗时配置:")
        for i, pt in enumerate(processing_time):
            print(f"   消费者 {i+1}: {pt} 秒/条")
    else:
        print(f"⏱️  处理耗时: {processing_time} 秒/条（所有消费者相同）")

    print(f"📊 队列大小: {args.queue_size}")
    if args.output:
        print(f"📁 输出文件: {args.output}")
    print(f"\n💡 提示: 按 Ctrl+C 可随时停止程序")
    print("-" * 60)

    # 初始化优雅停机
    shutdown = GracefulShutdown()

    # 创建共享队列
    event_queue = SharedQueue(maxsize=args.queue_size).queue

    try:
        # 清空输出文件
        if args.output:
            with open(args.output, 'w', encoding='utf-8') as f:
                f.write("")  # 清空文件

        # 创建并启动消费者管理器
        manager = ConsumerManager(
            event_queue=event_queue,
            num_threads=args.threads,
            processing_time=processing_time,
            output_file=args.output,
            enable_pipeline=enable_pipeline,
            load_pipeline_path=load_pipeline_path,
            load_model_path=load_model_path,
            print_transform=print_transform,
            batch_size=batch_size,
            batch_timeout=batch_timeout
        )

        print("\n🎬 启动消费者监听线程...")
        print("-" * 60)
        manager.start(shutdown)

        # 主循环：定期打印统计信息
        iteration = 0
        while not shutdown.should_stop:
            iteration += 1

            # 打印进度（每 10 次迭代）
            if iteration % 10 == 0:
                stats = manager.get_stats()
                feat_info = f" | 特征: {stats['total_feature_vectors']:>6,}" if enable_pipeline else ""
                pred_info = ""
                if 'total_predictions' in stats and stats['total_predictions'] > 0:
                    pred_info = f" | 预测: {stats['total_predictions']:>6,} (购买率: {stats.get('buy_rate', 0):5.1f}%)"
                print(f"⏱️  [{stats['elapsed_time']:6.1f}s] "
                      f"已处理: {stats['total_processed']:>6,} 条 | "
                      f"吞吐量: {stats['throughput']:6.1f} 条/秒 | "
                      f"队列: {stats['queue_size']:3d}/{args.queue_size} | "
                      f"平均耗时: {stats['avg_processing_time']:.4f}s/条{feat_info}{pred_info}")

            time.sleep(1)

    except KeyboardInterrupt:
        print("\n\n⚠️  收到 KeyboardInterrupt，正在安全退出...")

    except Exception as e:
        print(f"\n\n❌ 发生异常: {e}")
        import traceback
        traceback.print_exc()

    finally:
        # 等待所有消费者线程完成当前任务
        print("\n" + "=" * 60)
        print("🔄 等待消费者完成当前任务...")
        print("=" * 60)

        # 设置停止标志
        shutdown.stop_requested = True

        # 等待线程结束
        manager.wait_for_completion()

        # 打印最终统计
        manager.print_stats()

        print("=" * 60)
        print("✅ 消费者已安全退出")


if __name__ == '__main__':
    main()