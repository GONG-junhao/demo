"""
M2 实时事件流处理工程 - 统一入口
================================
功能：
  - 统一的命令行入口，支持配置化启动
  - 支持三种运行模式：coordinator（完整流程）、producer（仅生产者）、consumer（仅消费者）
  - 整合所有底层模块的参数配置
  - 使用 argparse 接收命令行参数并传递给底层管道

使用方式：
  python run_pipeline.py --mode coordinator --qps 100 --queue-limit 500
  python run_pipeline.py --mode producer --rate 50 --max-seconds 60
  python run_pipeline.py --mode consumer --threads 8 --load-model ../7/model.pkl

示例:
  # 完整流程（默认）
  python run_pipeline.py --qps 100 --threads 4

  # 高吞吐量配置
  python run_pipeline.py --qps 500 --queue-limit 2000 --threads 8 --batch-size 100

  # 带扰动的配置
  python run_pipeline.py --qps 100 --disturbance-model jitter --jitter-factor 0.5

  # 突发流量测试
  python run_pipeline.py --qps 50 --disturbance-model burst --burst-interval 30 --burst-duration 5

  # 启用 ML 模型
  python run_pipeline.py --qps 100 --load-model ../7/model.pkl --scored-output scored_events.csv
"""
import sys
import io

# 设置标准输出编码为 UTF-8（Windows 终端支持）
if sys.platform == 'win32':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

import argparse
import time
import threading
import queue
import random
from typing import Dict, List, Optional, Union

from producer import EventProducer, QueueWriter, GracefulShutdown, DisturbanceModel
from consumer import ConsumerManager
from monitor import create_monitor, HIGH_THRESHOLD, LOW_THRESHOLD


def parse_args():
    """解析命令行参数"""
    parser = argparse.ArgumentParser(
        description='M2 实时事件流处理工程 - 统一入口',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  # 完整流程（默认）
  python run_pipeline.py --qps 100 --threads 4

  # 高吞吐量配置
  python run_pipeline.py --qps 500 --queue-limit 2000 --threads 8 --batch-size 100

  # 带扰动的配置
  python run_pipeline.py --qps 100 --disturbance-model jitter --jitter-factor 0.5

  # 突发流量测试
  python run_pipeline.py --qps 50 --disturbance-model burst --burst-interval 30 --burst-duration 5

  # 启用 ML 模型
  python run_pipeline.py --qps 100 --load-model ../7/model.pkl --scored-output scored_events.csv
        """
    )

    # ============ 运行模式 ============
    parser.add_argument('--mode', type=str, default='coordinator',
                       choices=['coordinator', 'producer', 'consumer'],
                       help='运行模式：coordinator=完整流程（生产者+消费者）, producer=仅生产者, consumer=仅消费者（默认: coordinator）')

    # ============ 生产者参数 ============
    producer_group = parser.add_argument_group('生产者参数（Producer）')
    producer_group.add_argument('--qps', '--rate', type=int, default=30,
                                dest='rate',
                                help='生产速率：每秒生成的事件数（默认: 30）')
    producer_group.add_argument('--max-seconds', type=int, default=0,
                                help='最大运行秒数（0 表示无限运行，默认: 0）')
    producer_group.add_argument('--rate-variation', type=float, default=0.2,
                                help='生产速率变异系数（默认: 0.2）')

    # 扰动模型参数
    disturbance_group = parser.add_argument_group('扰动模型参数（Disturbance Model）')
    disturbance_group.add_argument('--disturbance-model', type=str, default='none',
                                   choices=['none', 'jitter', 'burst'],
                                   help='扰动模型类型：none=无扰动, jitter=均匀随机抖动, burst=周期性突发脉冲（默认: none）')
    disturbance_group.add_argument('--jitter-factor', type=float, default=0.0,
                                   help='抖动因子，范围 [0, 0.99)，0=无抖动，0.5=±50%波动（默认: 0.0）')
    disturbance_group.add_argument('--burst-interval', type=float, default=60.0,
                                   help='突发周期间隔（秒，默认: 60）')
    disturbance_group.add_argument('--burst-duration', type=float, default=5.0,
                                   help='每次突发持续时间（秒，默认: 5）')
    disturbance_group.add_argument('--burst-multiplier', type=float, default=5.0,
                                   help='突发期间的速率倍数（默认: 5）')

    # ============ 消费者参数 ============
    consumer_group = parser.add_argument_group('消费者参数（Consumer）')
    consumer_group.add_argument('--threads', type=int, default=4,
                                help='消费者线程数量（默认: 4）')
    consumer_group.add_argument('--processing-time', type=str, default='0.1',
                                help='处理每条数据的耗时（秒），可以是单个值或逗号分隔的列表（默认: 0.1）')
    consumer_group.add_argument('--batch-size', type=int, default=50,
                                help='Micro-Batch 大小：累积多少条数据后触发批量推理（默认: 50）')
    consumer_group.add_argument('--batch-timeout', type=float, default=0.5,
                                help='Micro-Batch 超时（秒）：超时后强制推理已累积的数据（默认: 0.5）')

    # ============ ML 模型参数 ============
    model_group = parser.add_argument_group('ML 模型参数（Model）')
    model_group.add_argument('--load-model', type=str, default=None,
                             help='加载 ML 模型文件路径（如 ../7/model.pkl，启用模型进行实时预测）')
    model_group.add_argument('--scored-output', type=str, default='scored_events.csv',
                             help='打标事件输出文件路径（CSV格式，包含原始字段 + predicted_label + buy_probability，默认: scored_events.csv）')

    # ============ 队列和监控参数 ============
    queue_group = parser.add_argument_group('队列和监控参数（Queue & Monitor）')
    queue_group.add_argument('--queue-limit', '--queue-size', type=int, default=1000,
                             dest='queue_size',
                             help='队列大小（默认: 1000）')
    queue_group.add_argument('--monitor-interval', type=float, default=0.5,
                             help='监控采样间隔（秒，默认: 0.5）')
    queue_group.add_argument('--monitor-output', type=str, default='experiment_metrics.csv',
                             help='监控指标输出文件路径（CSV格式，默认: experiment_metrics.csv）')

    # ============ 数据和输出参数 ============
    data_group = parser.add_argument_group('数据和输出参数（Data & Output）')
    data_group.add_argument('--data-file', type=str,
                            default='d:/vscode-demo/6/UserBehavior.csv',
                            help='数据文件路径（支持 CSV 和 Parquet 格式）')
    data_group.add_argument('--output', type=str, default=None,
                            help='输出文件路径（JSON Lines 格式，可选）')

    return parser.parse_args()


def run_coordinator(args: argparse.Namespace):
    """运行完整协调器模式（生产者 + 消费者）"""
    print("=" * 80)
    print("🚀 M2 实时事件流处理工程 - Coordinator 模式")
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

    # 创建共享队列
    event_queue = queue.Queue(maxsize=args.queue_size)

    try:
        # 清空输出文件
        if args.output:
            with open(args.output, 'w', encoding='utf-8') as f:
                f.write("")

        # 创建扰动模型
        disturbance = DisturbanceModel(
            model=args.disturbance_model,
            jitter_factor=args.jitter_factor,
            burst_interval=args.burst_interval,
            burst_duration=args.burst_duration,
            burst_multiplier=args.burst_multiplier
        )

        # 初始化生产者
        producer = EventProducer(args.data_file, disturbance_model=disturbance)
        writer = QueueWriter(event_queue, args.queue_size)

        # 初始化消费者管理器
        consumer_manager = ConsumerManager(
            event_queue=event_queue,
            num_threads=args.threads,
            processing_time=processing_time,
            output_file=args.output,
            enable_pipeline=True,
            load_model_path=args.load_model,
            scored_output_file=args.scored_output if args.load_model else None,
            batch_size=args.batch_size,
            batch_timeout=args.batch_timeout
        )

        # 启动消费者线程
        print("\n🔧 启动消费者线程...")
        consumer_manager.start(shutdown)
        time.sleep(1)

        # 启动监控线程
        print(f"🔍 启动监控线程（间隔: {args.monitor_interval}s）...")
        monitor = create_monitor(
            event_queue=event_queue,
            output_file=args.monitor_output,
            producer_rate=args.rate,
            consumer_time=processing_time,
            n_consumers=args.threads,
            max_capacity=args.queue_size,
            sample_interval=args.monitor_interval
        )
        monitor.start()

        # 生产者主循环
        start_time = time.time()
        iteration = 0
        behavior_counts = {'pv': 0, 'fav': 0, 'buy': 0, 'view': 0, 'cart': 0, 'purchase': 0}

        print("\n🎬 开始生成和处理事件流...")
        print("-" * 80)

        producer_thread_active = True

        # 生产者指数退避配置
        base_delay = 1.0
        current_delay = base_delay
        max_delay = 30.0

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
                    disturbed_delay = disturbance.get_delay(base_delay, elapsed)

                    # 背压：生产者指数退避
                    if monitor.backpressure_active:
                        backoff_delay = min(current_delay * 2, max_delay)
                        final_delay = disturbed_delay * (backoff_delay / base_delay)
                        if iteration % 10 == 0:
                            status = producer.get_disturbance_status()
                            print(f"🐌 生产者退避中... 扰动: {status}, 延迟: {final_delay:.2f}s")
                    else:
                        current_delay = max(current_delay / 2, base_delay)
                        final_delay = disturbed_delay

                    batch_size = int(args.rate * (base_delay / final_delay))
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

                # 打印行为分布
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
        # 停止监控线程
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


def run_producer_only(args: argparse.Namespace):
    """仅运行生产者模式"""
    print("=" * 60)
    print("🚀 M2 实时事件流处理工程 - Producer 模式")
    print("=" * 60)
    print(f"📦 生产速率: {args.rate} 条/秒 (±{args.rate_variation*100:.0f}% 波动)")
    print(f"📊 队列大小: {args.queue_size}")
    print(f"📄 数据文件: {args.data_file}")
    if args.max_seconds > 0:
        print(f"⏱️  最大运行时间: {args.max_seconds} 秒")
    else:
        print(f"⏱️  运行模式: 持续运行（按 Ctrl+C 停止）")
    print(f"\n💡 提示: 按 Ctrl+C 可随时停止程序")
    print("-" * 60)

    shutdown = GracefulShutdown()

    try:
        # 创建生产者
        producer = EventProducer(args.data_file)
        event_queue = queue.Queue(maxsize=args.queue_size)
        writer = QueueWriter(event_queue, args.queue_size)

        start_time = time.time()
        iteration = 0
        behavior_counts = {'view': 0, 'cart': 0, 'purchase': 0, 'pv': 0, 'fav': 0, 'buy': 0}

        print(f"\n🎬 开始从文件流式读取事件...")
        print("-" * 60)

        while not shutdown.should_stop:
            iteration += 1

            # 检查是否文件已读取完毕
            if producer.file_completed:
                print(f"\n⚠️  文件已读取完毕，等待新数据或停止...")
                time.sleep(1)
                producer = EventProducer(args.data_file)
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
        print("✅ 生产者已安全退出")


def run_consumer_only(args: argparse.Namespace):
    """仅运行消费者模式"""
    import random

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

    print("=" * 60)
    print("🚀 M2 实时事件流处理工程 - Consumer 模式")
    print("=" * 60)
    print(f"🔧 消费者线程数: {args.threads}")
    print(f"📦 Micro-Batch 配置:")
    print(f"   Batch Size: {args.batch_size} 条")
    print(f"   Batch Timeout: {args.batch_timeout} 秒")
    print(f"🔬 特征预处理 Pipeline: 启用")
    if args.load_model:
        print(f"🤖 加载 ML 模型: {args.load_model}")
    if args.output:
        print(f"📁 输出文件: {args.output}")

    # 打印处理耗时配置
    if isinstance(processing_time, list):
        print(f"⏱️  处理耗时配置:")
        for i, pt in enumerate(processing_time):
            print(f"   消费者 {i+1}: {pt} 秒/条")
    else:
        print(f"⏱️  处理耗时: {processing_time} 秒/条（所有消费者相同）")

    print(f"📊 队列大小: {args.queue_size}")
    print(f"\n💡 提示: 按 Ctrl+C 可随时停止程序")
    print("-" * 60)

    # 初始化优雅停机
    shutdown = GracefulShutdown()

    # 创建共享队列
    event_queue = queue.Queue(maxsize=args.queue_size)

    try:
        # 清空输出文件
        if args.output:
            with open(args.output, 'w', encoding='utf-8') as f:
                f.write("")

        # 创建并启动消费者管理器
        manager = ConsumerManager(
            event_queue=event_queue,
            num_threads=args.threads,
            processing_time=processing_time,
            output_file=args.output,
            enable_pipeline=True,
            load_model_path=args.load_model,
            scored_output_file=args.scored_output if args.load_model else None,
            batch_size=args.batch_size,
            batch_timeout=args.batch_timeout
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
                pred_info = ""
                if 'total_predictions' in stats and stats['total_predictions'] > 0:
                    pred_info = f" | 预测: {stats['total_predictions']:>6,} (购买率: {stats.get('buy_rate', 0):5.1f}%)"
                print(f"⏱️  [{stats['elapsed_time']:6.1f}s] "
                      f"已处理: {stats['total_processed']:>6,} 条 | "
                      f"吞吐量: {stats['throughput']:6.1f} 条/秒 | "
                      f"队列: {stats['queue_size']:3d}/{args.queue_size} | "
                      f"平均耗时: {stats['avg_processing_time']:.4f}s/条{pred_info}")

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


def main():
    """主流程：解析参数并运行相应模式"""
    args = parse_args()

    # 根据模式运行相应的流程
    if args.mode == 'coordinator':
        run_coordinator(args)
    elif args.mode == 'producer':
        run_producer_only(args)
    elif args.mode == 'consumer':
        run_consumer_only(args)
    else:
        print(f"❌ 错误: 未知的运行模式: {args.mode}")
        sys.exit(1)


if __name__ == '__main__':
    main()
