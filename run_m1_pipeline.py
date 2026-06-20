
#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
M1 数据处理流水线 - 主入口文件

一键运行完整的数据处理流程：
1. Extract - 数据读取
2. Transform - 数据清洗、去重、会话识别
3. Load - 数据持久化
4. 漏斗转化分析（可选）

使用方法:
    python run_m1_pipeline.py

    或自定义输入输出路径:
    python run_m1_pipeline.py --input path/to/input.csv --output path/to/output.parquet
"""

import argparse
import sys
from pathlib import Path

from m1_pipeline import M1DataPipeline, PipelineConfig


def parse_args() -> argparse.Namespace:
    """解析命令行参数"""
    parser = argparse.ArgumentParser(
        description="M1 数据处理流水线 - 数据清洗、去重、会话识别、漏斗分析",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
    # 使用默认配置运行
    python run_m1_pipeline.py

    # 指定输入输出路径
    python run_m1_pipeline.py --input data/large_data.csv --output output/result.parquet

    # 跳过漏斗分析
    python run_m1_pipeline.py --no-funnel

    # 调整日志级别
    python run_m1_pipeline.py --log-level DEBUG
        """,
    )

    parser.add_argument(
        "-i",
        "--input",
        type=str,
        default=None,
        help="输入文件路径（CSV 或 Parquet）",
    )

    parser.add_argument(
        "-o",
        "--output",
        type=str,
        default=None,
        help="输出文件路径（Parquet）",
    )

    parser.add_argument(
        "--no-funnel",
        action="store_true",
        help="跳过漏斗转化分析",
    )

    parser.add_argument(
        "--log-level",
        type=str,
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="日志级别（默认：INFO）",
    )

    parser.add_argument(
        "--session-timeout",
        type=int,
        default=1800,
        help="会话超时时间（秒，默认：1800=30 分钟）",
    )

    parser.add_argument(
        "--num-buckets",
        type=int,
        default=100,
        help="哈希分桶数量（默认：100）",
    )

    return parser.parse_args()


def main() -> int:
    """主函数"""
    args = parse_args()

    # 创建配置
    config = PipelineConfig(
        log_level=args.log_level,
        session_timeout=args.session_timeout,
        num_hash_buckets=args.num_buckets,
    )

    # 覆盖输入输出路径
    if args.input:
        input_path = Path(args.input)
    else:
        # 默认输入路径
        input_path = config.input_dir / "large_data.csv"
        if not input_path.exists():
            # 尝试查找其他可能的输入文件
            for candidate in config.input_dir.glob("*.csv"):
                input_path = candidate
                break
            else:
                print(f"错误：未找到输入文件，请使用 --input 指定路径")
                return 1

    if args.output:
        output_path = Path(args.output)
    else:
        output_path = config.output_dir / "m1_final_clean.parquet"

    print("=" * 60)
    print(" " * 15 + "M1 数据处理流水线")
    print("=" * 60)
    print(f"输入文件：{input_path}")
    print(f"输出文件：{output_path}")
    print(f"会话超时：{args.session_timeout}秒")
    print(f"哈希分桶：{args.num_buckets}")
    print(f"日志级别：{args.log_level}")
    print(f"漏斗分析：{'跳过' if args.no_funnel else '启用'}")
    print("=" * 60)

    try:
        # 创建流水线
        pipeline = M1DataPipeline(config=config)

        # 运行完整流程
        stats = pipeline.run(
            input_path=input_path,
            output_path=output_path,
            run_funnel=not args.no_funnel,
        )

        return 0

    except FileNotFoundError as e:
        print(f"\n错误：文件未找到 - {e}")
        return 1
    except Exception as e:
        print(f"\n错误：流水线执行失败 - {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
