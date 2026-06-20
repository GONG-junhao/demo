import sys
import io

# 设置标准输出编码为 UTF-8（Windows 终端支持）
if sys.platform == 'win32':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

"""
M2 实时事件流协调器（Coordinator）
===================================
功能：
  - 在同一个进程中同时运行生产者和消费者
  - 使用共享队列连接生产者和消费者
  - 协调生产速率和消费速率
  - 支持为每个消费者配置不同的处理耗时
  - 支持扰动模型：均匀随机抖动(Jitter)和周期性突发脉冲(Burst)

使用方式：
    python 6/coordinator.py --load-model 7/model.pkl --max-seconds 100
    python 6/coordinator.py --load-model 7/model.pkl
    python 6/coordinator.py --rate 50 --threads 1 --processing-time 0.2 --max-seconds 15
    python 6/coordinator.py --disturbance-model jitter --jitter-factor 0.9
    python 6/coordinator.py --disturbance-model burst --burst-interval 4 --burst-duration 1.5 --burst-multiplier 4
示例:
  python 6/coordinator.py                           # 默认配置运行
  python coordinator.py --rate 50 --threads 8      # 快速生产，多消费者
  python coordinator.py --processing-time 0.1,0.2,0.3,0.4  # 4个消费者不同耗时
  python coordinator.py --max-seconds 60           # 运行 60 秒
  python coordinator.py --disturbance-model jitter --jitter-factor 0.5  # 50%抖动
  python coordinator.py --disturbance-model burst --burst-interval 30 --burst-duration 5 --burst-multiplier 5  # 突发模式
"""

import json
import time
import signal
import argparse
import queue
import threading
import random
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional
import pandas as pd
import numpy as np
from shared_queue import SharedQueue
from producer import EventProducer, QueueWriter, GracefulShutdown, DisturbanceModel
from monitor import HIGH_THRESHOLD, LOW_THRESHOLD
from consumer import Consumer, ConsumerManager
from monitor import create_monitor


def main():
    """主流程：协调生产者和消费者"""
    parser = argparse.ArgumentParser(
        description='M2 实时事件流协调器（生产者+消费者）',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python coordinator.py                           # 默认配置运行
  python coordinator.py --rate 50 --threads 8      # 快速生产，多消费者
  python coordinator.py --processing-time 0.1,0.2,0.3,0.4  # 4个消费者不同耗时
  python coordinator.py --max-seconds 60           # 运行 60 秒
  python coordinator.py --disturbance-model jitter --jitter-factor 0.5  # 50%抖动
  python coordinator.py --disturbance-model burst --burst-interval 30 --burst-duration 5 --burst-multiplier 5  # 突发模式
        """
    )

    # 生产者参数
    parser.add_argument('--rate', type=int, default=30,
                       help='生产速率：每秒生成的事件数（默认: 30）')
    parser.add_argument('--max-seconds', type=int, default=0,
                       help='最大运行秒数（0 表示无限运行，默认: 0）')
    parser.add_argument('--rate-variation', type=float, default=0.2,
                       help='生产速率变异系数（默认: 0.2）')

    # 扰动模型参数
    parser.add_argument('--disturbance-model', type=str, default='none',
                       choices=['none', 'jitter', 'burst'],
                       help='扰动模型类型：none=无扰动, jitter=均匀随机抖动, burst=周期性突发脉冲（默认: none）')
    parser.add_argument('--jitter-factor', type=float, default=0.0,
                       help='抖动因子，范围 [0, 0.99)，0=无抖动，0.5=±50%波动（默认: 0.0）')
    parser.add_argument('--burst-interval', type=float, default=60.0,
                       help='突发周期间隔（秒，默认: 60）')
    parser.add_argument('--burst-duration', type=float, default=5.0,
                       help='每次突发持续时间（秒，默认: 5）')
    parser.add_argument('--burst-multiplier', type=float, default=5.0,
                       help='突发期间的速率倍数（默认: 5）')

    # 消费者参数
    parser.add_argument('--threads', type=int, default=4,
                       help='消费者线程数量（默认: 4）')
    parser.add_argument('--processing-time', type=str, default='0.1',
                       help='处理每条数据的耗时（秒），可以是单个值或逗号分隔的列表（默认: 0.1）')
    parser.add_argument('--load-model', type=str, default=None,
                       help='加载 ML 模型文件路径（如 7/model.pkl，启用模型进行实时预测）')
    parser.add_argument('--scored-output', type=str, default='scored_events.csv',
                       help='打标事件输出文件路径（CSV格式，包含原始字段 + predicted_label + buy_probability，默认: scored_events.csv）')
    parser.add_argument('--batch-size', type=int, default=50,
                       help='Micro-Batch 大小：累积多少条数据后触发批量推理（默认: 50）')
    parser.add_argument('--batch-timeout', type=float, default=0.5,
                       help='Micro-Batch 超时（秒）：超时后强制推理已累积的数据（默认: 0.5）')

    # 公共参数
    parser.add_argument('--queue-size', type=int, default=1000,
                       help='队列大小（默认: 1000）')
    parser.add_argument('--data-file', type=str,
                       default='d:/vscode-demo/6/UserBehavior.csv',
                       help='数据文件路径（支持 CSV 和 Parquet 格式）')
    parser.add_argument('--output', type=str, default=None,
                       help='输出文件路径（可选）')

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

    # 创建扰动模型实例用于打印配置
    disturbance = DisturbanceModel(
        model=args.disturbance_model,
        jitter_factor=args.jitter_factor,
        burst_interval=args.burst_interval,
        burst_duration=args.burst_duration,
        burst_multiplier=args.burst_multiplier
    )

    print("=" * 80)
    print("🚀 M2 实时事件流协调器（生产者 + 消费者）")
    print("=" * 80)
    print(f"\n📦 生产者配置:")
    print(f"  生产速率: {args.rate} 条/秒")
    if args.disturbance_model == 'none':
        print(f"  扰动模型: 无 (固定间隔)")
    elif args.disturbance_model == 'jitter':
        print(f"  扰动模型: 均匀随机抖动")
        print(f"    抖动因子: {args.jitter_factor} (±{args.jitter_factor*100:.0f}% 波动)")
    elif args.disturbance_model == 'burst':
        print(f"  扰动模型: 周期性突发脉冲")
        print(f"    周期: {args.burst_interval} 秒")
        print(f"    突发持续时间: {args.burst_duration} 秒")
        print(f"    突发倍数: x{args.burst_multiplier}")

    print(f"\n🔧 消费者配置:")
    print(f"  线程数: {args.threads}")
    print(f"  📦 Micro-Batch: size={args.batch_size}, timeout={args.batch_timeout}s")
    if args.load_model:
        print(f"  🤖 ML 模型: {args.load_model} (启用实时预测)")
        print(f"  📊 打标输出: {args.scored_output} (原始字段 + predicted_label + buy_probability)")
    else:
        print(f"  🤖 ML 模型: 未加载")
        print(f"  📊 打标输出: 未启用（需要 --load-model）")

    # 打印处理耗时配置
    if isinstance(processing_time, list):
        print(f"  处理耗时配置:")
        for i, pt in enumerate(processing_time):
            print(f"    消费者 {i+1}: {pt} 秒/条")
    else:
        print(f"  处理耗时: {processing_time} 秒/条（所有消费者相同）")

    print(f"\n📊 队列配置:")
    print(f"  队列大小: {args.queue_size}")
    if args.output:
        print(f"  输出文件: {args.output}")
    if args.max_seconds > 0:
        print(f"\n⏱️  最大运行时间: {args.max_seconds} 秒")
    else:
        print(f"\n⏱️  运行模式: 持续运行（按 Ctrl+C 停止）")
    print(f"\n💡 提示: 按 Ctrl+C 可随时停止程序")
    print("-" * 80)

    # 初始化优雅停机
    shutdown = GracefulShutdown()

    # 创建共享队列（直接使用 queue.Queue 避免单例模式问题）
    event_queue = queue.Queue(maxsize=args.queue_size)

    try:
        # 清空输出文件
        if args.output:
            with open(args.output, 'w', encoding='utf-8') as f:
                f.write("")

        # 初始化生产者（流式读取，传入扰动模型）
        producer = EventProducer(args.data_file, disturbance_model=disturbance)
        writer = QueueWriter(event_queue, args.queue_size)

        # 初始化消费者管理器（默认启用特征预处理 Pipeline）
        consumer_manager = ConsumerManager(
            event_queue=event_queue,
            num_threads=args.threads,
            processing_time=processing_time,
            output_file=args.output,
            enable_pipeline=True,  # 启用特征预处理 Pipeline
            load_model_path=args.load_model,  # 传递模型路径（如果提供）
            scored_output_file=args.scored_output if args.load_model else None,  # 只有加载模型时才启用打标输出
            batch_size=args.batch_size,
            batch_timeout=args.batch_timeout
        )

        # 启动消费者线程
        print("\n🔧 启动消费者线程...")
        consumer_manager.start(shutdown)
        time.sleep(1)  # 等待消费者启动

        # 启动监控线程
        print("🔍 启动监控线程...")
        monitor = create_monitor(
            event_queue=event_queue,
            output_file="experiment_metrics.csv",
            producer_rate=args.rate,
            consumer_time=processing_time,
            n_consumers=args.threads,
            max_capacity=args.queue_size,
            sample_interval=0.5
        )
        monitor.start()

        # 生产者主循环
        start_time = time.time()
        iteration = 0
        behavior_counts = {'pv': 0, 'fav': 0, 'buy': 0, 'view': 0, 'cart': 0, 'purchase': 0}  # 支持两种行为类型

        print("\n🎬 开始生成和处理事件流...")
        print("-" * 80)

        producer_thread_active = True

        # 背压组件(c): 生产者指数退避配置
        base_delay = 1.0        # 基础延迟（秒）
        current_delay = base_delay
        max_delay = 30.0        # 最大延迟上限（秒）

        # 生产者线程
        def producer_loop():
            nonlocal iteration, behavior_counts, producer_thread_active
            nonlocal current_delay
            while not shutdown.should_stop and producer_thread_active:
                try:
                    iteration += 1

                    if args.max_seconds > 0:
                        elapsed = time.time() - start_time
                        if elapsed >= args.max_seconds:
                            print(f"\n⏰ 已达到最大运行时间 ({args.max_seconds}秒)")
                            break

                    # 获取当前扰动状态后的延迟
                    elapsed = producer.get_elapsed_time()
                    
                    # 应用扰动模型获取调整后的延迟
                    disturbed_delay = disturbance.get_delay(base_delay, elapsed)
                    
                    # 背压组件(c): 生产者指数退避（Exponential Backoff）
                    # 从监控线程获取背压状态
                    if monitor.backpressure_active:
                        backoff_delay = min(current_delay * 2, max_delay)
                        # 背压延迟与扰动延迟相乘（叠加效果）
                        final_delay = disturbed_delay * (backoff_delay / base_delay)
                        if iteration % 10 == 0:  # 定期打印退避状态
                            status = producer.get_disturbance_status()
                            print(f"🐌 生产者退避中... 扰动: {status}, 延迟: {final_delay:.2f}s")
                    else:
                        current_delay = max(current_delay / 2, base_delay)
                        final_delay = disturbed_delay

                    batch_size = int(args.rate * (base_delay / final_delay))  # 根据实际延迟调整batch_size
                    batch_size = max(1, batch_size)

                    batch = producer.generate_batch(batch_size)
                    writer.write_batch(batch)

                    for event in batch:
                        bt = event['behavior_type']
                        if bt in behavior_counts:
                            behavior_counts[bt] += 1

                    # 定期打印扰动状态
                    if iteration % 10 == 0:
                        status = producer.get_disturbance_status()
                        if args.disturbance_model != 'none':
                            print(f"⏱️  扰动状态: {status}, 延迟: {final_delay:.3f}s, Batch: {batch_size}")

                    time.sleep(final_delay)

                except Exception as e:
                    print(f"❌ 生产者异常: {e}")
                    break

        # 启动生产者线程
        producer_thread = threading.Thread(target=producer_loop, daemon=True)
        producer_thread.start()

        # 主线程：监控和统计
        last_print_time = time.time()

        while not shutdown.should_stop:
            current_time = time.time()
            elapsed = current_time - start_time

            # 检查最大运行时间
            if args.max_seconds > 0 and elapsed >= args.max_seconds:
                producer_thread_active = False
                break

            # 每 5 秒打印一次统计
            if current_time - last_print_time >= 5:
                # 生产者统计
                producer_stats = writer.get_stats()
                total_produced = producer_stats['total_written']
                total_dropped = producer_stats['dropped']

                # 消费者统计
                consumer_stats = consumer_manager.get_stats()
                total_consumed = consumer_stats['total_processed']
                throughput = consumer_stats['throughput']
                queue_size = consumer_stats['queue_size']

                dist_status = ""
                if args.disturbance_model != 'none':
                    dist_status = f" | 扰动: {producer.get_disturbance_status()}"

                print(f"\n⏱️  [{elapsed:6.1f}s] 生产: {total_produced:>6,} 条 | "
                      f"消费: {total_consumed:>6,} 条 | "
                      f"吞吐量: {throughput:6.1f} 条/秒 | "
                      f"队列: {queue_size:4d}/{args.queue_size} | "
                      f"丢弃: {total_dropped:3} 条{dist_status}")

                # 打印行为分布（只显示实际存在的行为类型）
                if total_produced > 0:
                    dist_parts = []
                    for bt, count in behavior_counts.items():
                        if count > 0:
                            dist_parts.append(f"{bt}={count/total_produced*100:5.1f}%")
                    print(f"   行为分布: {', '.join(dist_parts)}")

                # 打印消费者详情
                if len(consumer_stats['consumer_details']) > 0:
                    consumer_details = " | ".join([
                        f"C{c['consumer_id']}:{c['total_processed']}"
                        for c in consumer_stats['consumer_details']
                    ])
                    print(f"   消费者: {consumer_details}")

                print("-" * 80)
                last_print_time = current_time

            time.sleep(0.5)

        # 等待生产者线程结束
        producer_thread.join(timeout=2)

    except KeyboardInterrupt:
        print("\n\n⚠️  收到 KeyboardInterrupt，正在安全退出...")

    except Exception as e:
        print(f"\n\n❌ 发生异常: {e}")
        import traceback
        traceback.print_exc()

    finally:
        # 停止监控线程（stop() 是幂等操作，可安全调用）
        monitor.stop()

        # 清理资源
        print("\n" + "=" * 80)
        print("📊 最终统计")
        print("=" * 80)

        # 生产者统计
        producer_stats = writer.get_stats()
        print(f"\n📦 生产者统计:")
        print(f"  生成总数: {producer_stats['total_written']:,}")
        print(f"  丢弃事件: {producer_stats['dropped']:,}")

        # 行为分布
        total_produced = sum(behavior_counts.values())
        if total_produced > 0:
            print(f"\n行为分布:")
            for behavior, count in behavior_counts.items():
                pct = count / total_produced * 100
                print(f"  {behavior:12s}: {count:6,} ({pct:5.2f}%)")

        # 消费者统计
        consumer_manager.print_stats()

        # 监控统计
        monitor_summary = monitor.get_summary()
        print(f"\n📈 监控统计:")
        print(f"  总采样数: {monitor_summary['total_samples']:,}")
        print(f"  最大队列深度: {monitor_summary['max_queue_depth']}")
        print(f"  最大载荷率: {monitor_summary['max_load_pct']:.2%}")
        print(f"  监控文件: {monitor_summary['output_file']}")

        print("=" * 80)
        print("✅ 协调器已安全退出")


if __name__ == '__main__':
    main()