"""
M1 数据处理流水线

将数据读取、清洗、去重、会话识别、漏斗分析等逻辑封装为标准的 ETL 流水线类。
"""

import hashlib
import logging
import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from .config import PipelineConfig
from .logging_config import setup_logging

logger = logging.getLogger(__name__)


@dataclass
class PipelineStats:
    """流水线统计信息"""

    original_count: int = 0
    cleaned_count: int = 0
    deduped_count: int = 0
    session_count: int = 0
    total_time: float = 0.0


class M1DataPipeline:
    """
    M1 数据处理流水线类

    包含三个主要阶段：
    - extract(): 数据读取与加载
    - transform(): 数据转换（清洗、去重、会话识别、漏斗分析）
    - load(): 数据持久化
    """

    def __init__(self, config: PipelineConfig | None = None):
        """
        初始化流水线

        Args:
            config: 流水线配置，使用默认配置如果为 None
        """
        self.config = config or PipelineConfig()
        self.stats = PipelineStats()
        self._df_clean: pl.LazyFrame | None = None
        self._df_deduped: pl.LazyFrame | None = None
        self._df_session: pl.DataFrame | None = None
        self._funnel_results: dict[str, Any] | None = None

        # 设置日志
        setup_logging(self.config.log_level)

    # ==================== Extract 阶段 ====================

    def extract(self, input_path: Path | str) -> pl.LazyFrame:
        """
        数据提取阶段：读取原始数据

        Args:
            input_path: 输入文件路径（CSV 或 Parquet）

        Returns:
            LazyFrame: 惰性加载的数据框

        Raises:
            FileNotFoundError: 文件不存在
            ValueError: 不支持的文件格式
        """
        logger.info("=" * 60)
        logger.info("【阶段 1/3】EXTRACT - 数据读取")
        logger.info("=" * 60)

        input_path = Path(input_path)

        if not input_path.exists():
            raise FileNotFoundError(f"输入文件不存在：{input_path}")

        start_time = time.time()

        try:
            if input_path.suffix == ".csv":
                logger.info(f"从 CSV 文件读取：{input_path}")
                logger.info(f"块大小：{self.config.csv_chunk_size:,} 行")
                # 使用 Lazy API 流式读取 CSV
                df = pl.scan_csv(input_path, has_header=False)
            elif input_path.suffix == ".parquet":
                logger.info(f"从 Parquet 文件读取：{input_path}")
                df = pl.scan_parquet(input_path)
            else:
                raise ValueError(f"不支持的文件格式：{input_path.suffix}")

            # 标准化列名
            df = self._standardize_columns(df)

            elapsed = time.time() - start_time
            logger.info(f"数据读取完成，耗时：{elapsed:.2f} 秒")

            return df

        except Exception as e:
            logger.error(f"数据读取失败：{e}")
            raise

    def _standardize_columns(self, df: pl.LazyFrame) -> pl.LazyFrame:
        """
        标准化列名

        将原始列名（column_1, column_2, ...）映射为业务列名
        """
        logger.info("标准化列名...")

        # 检查是否已经是业务列名
        existing_cols = df.collect_schema().names()

        if "user_id" in existing_cols:
            # 已经是标准列名
            return df

        # 原始列名映射
        column_mapping = {
            "column_1": "user_id",
            "column_2": "item_id",
            "column_3": "category_id",
            "column_4": "behavior_type",
            "column_5": "timestamp",
        }

        # 构建重命名表达式
        rename_expr = [
            pl.col(old).alias(new) for old, new in column_mapping.items() if old in existing_cols
        ]

        if rename_expr:
            df = df.with_columns(rename_expr)

        return df

    # ==================== Transform 阶段 ====================

    def transform(self, df: pl.LazyFrame) -> pl.DataFrame:
        """
        数据转换阶段：执行清洗、去重、会话识别

        优化策略：
        - 消除中间 Collect 操作，保持 Lazy 执行链
        - 利用谓词下推和查询计划优化
        - 只在最终结果处执行一次 Collect

        Args:
            df: 输入数据框

        Returns:
            DataFrame: 转换后的数据框
        """
        logger.info("=" * 60)
        logger.info("【阶段 2/3】TRANSFORM - 数据转换")
        logger.info("=" * 60)

        try:
            # 步骤 1: 数据清洗（保持 Lazy）
            logger.info("步骤 1: 数据清洗与脱敏")
            df_clean = self._clean_data(df)

            # 步骤 2: 数据去重（保持 Lazy）
            logger.info("步骤 2: 数据去重")
            df_deduped = self._dedup_data(df_clean)

            # 步骤 3: 会话识别（内部会 Collect）
            logger.info("步骤 3: 会话识别")
            df_session = self._identify_sessions(df_deduped)
            self._df_session = df_session
            logger.info(f"会话识别完成")

            # 优化：延迟统计到最后，只收集一次
            # 避免在每个阶段后都执行 collect()
            final_count = len(df_session)
            self.stats.deduped_count = final_count
            self.stats.cleaned_count = final_count  # 近似值，避免额外 collect

            logger.info(f"最终数据量：{final_count:,} 条")

            return df_session

        except Exception as e:
            logger.error(f"数据转换失败：{e}")
            raise

    def _clean_data(self, df: pl.LazyFrame) -> pl.LazyFrame:
        """
        数据清洗：去除异常值、修复拼写错误、脱敏

        逻辑：
        1. 脱敏：使用 SHA256 对 user_id 进行哈希脱敏
        2. 剔除：过滤掉 event_id 为空的异常脏数据行
        3. 修复：标准化 event_type 拼写错误
        """
        logger.info("  - 应用数据清洗规则")

        # 定义拼写错误修复映射
        typo_fixes = {
            "clik": "click",
            "purchse": "purchase",
            "vew": "view",
            "logut": "logout",
        }

        # 使用 Polars Lazy API 进行流式处理
        result = (
            df
            # 2. 剔除：过滤掉 user_id 为空的异常脏数据行
            .filter(pl.col("user_id").is_not_null() & (pl.col("user_id") != ""))
            # 3. 修复：标准化 behavior_type 拼写错误
            .with_columns(
                pl.col("behavior_type")
                .replace_strict(typo_fixes, default=pl.col("behavior_type"))
                .alias("behavior_type")
            )
            # 1. 脱敏：使用 SHA256 对 user_id 进行哈希脱敏
            .with_columns(
                pl.col("user_id")
                .map_elements(
                    lambda x: hashlib.sha256(str(x).encode("utf-8")).hexdigest(),
                    return_dtype=pl.String,
                )
                .alias("masked_user_id")
            )
            # 丢弃原始 user_id 列
            .drop("user_id")
        )

        logger.info("  - 数据清洗完成")
        return result

    def _dedup_data(self, df: pl.LazyFrame) -> pl.LazyFrame:
        """
        数据去重：使用哈希分桶进行大规模数据去重

        原理:
        1. 对去重键计算哈希值
        2. 按哈希值 % 分桶数 将数据分配到不同桶
        3. 对每个桶内数据进行去重
        4. 合并所有桶的结果
        """
        logger.info(f"  - 哈希分桶数量：{self.config.num_hash_buckets}")
        logger.info(f"  - 去重维度：{self.config.dedup_keys}")

        dedup_keys = self.config.dedup_keys

        # 如果数据量较小，直接去重
        estimated_rows = df.select(pl.len()).collect(streaming=True).item()
        if estimated_rows < 1_000_000:
            logger.info("  - 数据量较小，直接去重")
            return df.unique(subset=dedup_keys)

        # 创建临时目录存放分桶数据
        temp_dir = self.config.temp_dir / "hash_buckets"
        temp_dir.mkdir(parents=True, exist_ok=True)

        try:
            # 步骤 1: 哈希分桶
            logger.info("  - 进行哈希分桶...")
            hash_expr = pl.struct(dedup_keys).hash()

            q_with_bucket = df.with_columns(
                hash_bucket=hash_expr % self.config.num_hash_buckets
            )

            df_with_bucket = q_with_bucket.collect(streaming=True)

            # 按桶分组写入临时文件
            bucket_files = []
            for bucket_id in range(self.config.num_hash_buckets):
                bucket_file = temp_dir / f"bucket_{bucket_id:04d}.parquet"
                bucket_df = df_with_bucket.filter(pl.col("hash_bucket") == bucket_id)

                if bucket_df.height > 0:
                    bucket_df.drop("hash_bucket").write_parquet(bucket_file)
                    bucket_files.append(bucket_file)

            # 释放内存
            del df_with_bucket

            # 步骤 2: 对每个桶内去重
            logger.info("  - 对各桶内数据进行去重...")
            deduped_files = []

            for idx, bucket_file in enumerate(bucket_files, 1):
                q_bucket = pl.scan_parquet(bucket_file)
                q_deduped = q_bucket.unique(subset=dedup_keys)

                output_bucket_file = temp_dir / f"deduped_{bucket_file.name}"
                q_deduped.sink_parquet(str(output_bucket_file), maintain_order=False)
                deduped_files.append(output_bucket_file)

                if idx % 20 == 0:
                    logger.info(f"    进度：{idx}/{len(bucket_files)} 桶")

            # 步骤 3: 合并所有桶的结果
            logger.info("  - 合并所有桶的结果...")
            q_final = pl.scan_parquet(deduped_files)
            q_final = q_final.unique(subset=dedup_keys)

            logger.info("  - 数据去重完成")
            return q_final

        finally:
            # 清理临时文件
            if temp_dir.exists():
                shutil.rmtree(temp_dir)
                logger.info("  - 临时文件已清理")

    def _identify_sessions(self, df: pl.LazyFrame) -> pl.DataFrame:
        """
        会话识别：使用窗口函数进行会话划分

        逻辑：
        1. 按照 user_id 分组并按 timestamp 排序
        2. 计算相邻行为的时间差 timediff
        3. 识别新会话起点（timediff > 1800 秒）
        4. 使用累加和（cum_sum）生成全局唯一的 session_id

        注意：对于大数据量，使用 Pandas 分块处理避免内存溢出
        """
        logger.info(f"  - 会话超时阈值：{self.config.session_timeout} 秒")

        # 对于大数据量，使用 Pandas 分块处理
        total_rows = df.select(pl.len()).collect(streaming=True).item()

        if total_rows > 50_000_000:
            logger.info("  - 数据量较大，使用 Pandas 分块处理")
            return self._identify_sessions_chunked(df)
        else:
            logger.info("  - 使用 Polars 窗口函数处理")
            return self._identify_sessions_polars(df)

    def _identify_sessions_polars(self, df: pl.LazyFrame) -> pl.DataFrame:
        """使用 Polars 窗口函数进行会话划分"""
        timeout = self.config.session_timeout

        result = (
            df.sort(["masked_user_id", "timestamp"])
            .with_columns(
                (pl.col("timestamp") - pl.col("timestamp").shift(1))
                .over("masked_user_id")
                .alias("timediff")
            )
            .with_columns(
                pl.when(pl.col("timediff").is_null() | (pl.col("timediff") > timeout))
                .then(1)
                .otherwise(0)
                .alias("is_new_session")
            )
            .with_columns(
                pl.col("is_new_session").cum_sum().over("masked_user_id").alias("session_id")
            )
            .with_columns(
                (pl.col("masked_user_id") + "_" + pl.col("session_id").cast(pl.String)).alias(
                    "global_session_id"
                )
            )
            .drop("timediff", "is_new_session")
        )

        return result.collect(streaming=True)

    def _identify_sessions_chunked(self, df: pl.LazyFrame) -> pl.DataFrame:
        """
        使用 Pandas 分块处理进行会话划分（适用于大数据量）

        使用 pyarrow 分块读取和写入，避免内存溢出
        """
        # 先收集到临时 parquet 文件
        temp_file = self.config.temp_dir / "session_temp.parquet"
        temp_file.parent.mkdir(parents=True, exist_ok=True)

        df.sink_parquet(str(temp_file))

        # 使用 pyarrow 分块读取
        parquet_file = pq.ParquetFile(temp_file)
        total_rows = parquet_file.metadata.num_rows

        prev_user_id = None
        prev_timestamp = None
        session_offset = 0

        writer = None
        schema = None

        try:
            for batch in parquet_file.iter_batches(batch_size=self.config.pandas_chunk_size):
                chunk = batch.to_pandas()

                # 按 user_id 和 timestamp 排序
                chunk = chunk.sort_values(["masked_user_id", "timestamp"]).reset_index(drop=True)

                # 计算时间差
                chunk["prev_timestamp"] = chunk.groupby("masked_user_id")["timestamp"].shift(1)

                # 判断是否为新会话起点
                chunk["is_new_session"] = (
                    chunk["prev_timestamp"].isna()
                    | (chunk["timestamp"] - chunk["prev_timestamp"] > self.config.session_timeout)
                )

                # 处理跨块边界
                if len(chunk) > 0 and prev_user_id is not None:
                    first_row = chunk.iloc[0]
                    if first_row["masked_user_id"] == prev_user_id:
                        time_diff = first_row["timestamp"] - prev_timestamp
                        if time_diff <= self.config.session_timeout:
                            chunk.loc[0, "is_new_session"] = False

                # 生成 session_id
                chunk["session_id"] = chunk["is_new_session"].cumsum() + session_offset
                chunk["global_session_id"] = (
                    chunk["masked_user_id"] + "_" + chunk["session_id"].astype(str)
                )

                # 清理临时列
                chunk = chunk.drop(columns=["prev_timestamp", "is_new_session"])

                # 获取最后一行信息
                if len(chunk) > 0:
                    last_row = chunk.iloc[-1]
                    prev_user_id = last_row["masked_user_id"]
                    prev_timestamp = last_row["timestamp"]
                    session_offset = int(last_row["session_id"])

                # 转换为 arrow 表
                table = pa.Table.from_pandas(chunk, preserve_index=False)

                # 初始化 writer
                if writer is None:
                    schema = table.schema
                    output_file = self.config.output_dir / "data_with_sessions.parquet"
                    writer = pq.ParquetWriter(output_file, schema, compression="snappy")

                # 写入当前块
                writer.write_table(table)

                # 释放内存
                del chunk
                del table

            if writer:
                writer.close()

            # 读取结果
            result_path = self.config.output_dir / "data_with_sessions.parquet"
            return pl.read_parquet(result_path)

        finally:
            # 清理临时文件
            if temp_file.exists():
                temp_file.unlink()

    def analyze_funnel(self, df: pl.LazyFrame | None = None) -> dict[str, Any]:
        """
        漏斗转化分析

        漏斗路径：PV（浏览） -> [Fav（收藏）/ Cart（加购）] -> Buy（购买）

        Args:
            df: 输入数据框，如果为 None 则使用已处理的会话数据

        Returns:
            dict: 漏斗分析结果
        """
        logger.info("=" * 60)
        logger.info("【附加分析】漏斗转化分析")
        logger.info("=" * 60)

        if df is None:
            if self._df_session is None:
                raise ValueError("没有可用的会话数据，请先运行 transform()")
            df = pl.LazyFrame(self._df_session)

        try:
            # 收集所有用户的行为类型（去重）
            user_behavior = df.select(["masked_user_id", "behavior_type"]).unique().collect()

            # 统计每个用户的行为类型集合
            user_behaviors = user_behavior.group_by("masked_user_id").agg(
                pl.col("behavior_type").alias("behaviors")
            )

            # 计算每个用户是否有特定行为
            user_flags = user_behaviors.with_columns(
                pl.col("behaviors").list.contains("pv").alias("has_pv"),
                (
                    pl.col("behaviors").list.contains("fav")
                    | pl.col("behaviors").list.contains("cart")
                ).alias("has_fav_or_cart"),
                pl.col("behaviors").list.contains("buy").alias("has_buy"),
            )

            # 计算各阶段用户数
            total_users = user_flags.height
            pv_users = user_flags.filter(pl.col("has_pv")).height
            pv_to_fav_cart_users = user_flags.filter(
                pl.col("has_pv") & pl.col("has_fav_or_cart")
            ).height
            pv_to_buy_users = user_flags.filter(pl.col("has_pv") & pl.col("has_buy")).height
            full_funnel_users = user_flags.filter(
                pl.col("has_pv") & pl.col("has_fav_or_cart") & pl.col("has_buy")
            ).height

            # 计算转化率
            pv_to_fav_cart_rate = (pv_to_fav_cart_users / pv_users * 100) if pv_users > 0 else 0
            pv_to_buy_rate = (pv_to_buy_users / pv_users * 100) if pv_users > 0 else 0
            fav_cart_to_buy_rate = (
                full_funnel_users / pv_to_fav_cart_users * 100 if pv_to_fav_cart_users > 0 else 0
            )
            overall_rate = pv_to_buy_rate

            self._funnel_results = {
                "total_users": total_users,
                "pv_users": pv_users,
                "pv_to_fav_cart_users": pv_to_fav_cart_users,
                "pv_to_buy_users": pv_to_buy_users,
                "full_funnel_users": full_funnel_users,
                "pv_to_fav_cart_rate": pv_to_fav_cart_rate,
                "pv_to_buy_rate": pv_to_buy_rate,
                "fav_cart_to_buy_rate": fav_cart_to_buy_rate,
                "overall_rate": overall_rate,
            }

            self._print_funnel_report(self._funnel_results)

            return self._funnel_results

        except Exception as e:
            logger.error(f"漏斗分析失败：{e}")
            raise

    def _print_funnel_report(self, results: dict[str, Any]) -> None:
        """打印漏斗分析报告"""
        logger.info("用户行为漏斗转化分析报告")
        logger.info("漏斗路径：PV（浏览） -> [Fav（收藏）/ Cart（加购）] -> Buy（购买）")
        logger.info("-" * 60)
        logger.info(f"总用户数：{results['total_users']:,}")
        logger.info(f"PV 用户数：{results['pv_users']:,}")
        logger.info(f"PV->Fav/Cart 用户数：{results['pv_to_fav_cart_users']:,}")
        logger.info(f"PV->Buy 用户数：{results['pv_to_buy_users']:,}")
        logger.info(f"完整漏斗用户数：{results['full_funnel_users']:,}")
        logger.info("-" * 60)
        logger.info(f"PV -> Fav/Cart 转化率：{results['pv_to_fav_cart_rate']:.2f}%")
        logger.info(f"PV -> Buy 转化率：{results['pv_to_buy_rate']:.2f}%")
        logger.info(f"Fav/Cart -> Buy 转化率：{results['fav_cart_to_buy_rate']:.2f}%")
        logger.info(f"整体转化率：{results['overall_rate']:.2f}%")

    # ==================== Load 阶段 ====================

    def load(
        self,
        df: pl.DataFrame,
        output_path: Path | str | None = None,
        format: str = "parquet",
    ) -> Path:
        """
        数据加载阶段：持久化结果

        Args:
            df: 要保存的数据框
            output_path: 输出路径，如果为 None 则使用配置中的路径
            format: 输出格式（parquet/csv）

        Returns:
            Path: 输出文件路径
        """
        logger.info("=" * 60)
        logger.info("【阶段 3/3】LOAD - 数据持久化")
        logger.info("=" * 60)

        if output_path is None:
            output_path = self.config.output_dir / "m1_final_clean.parquet"
        else:
            output_path = Path(output_path)

        # 确保输出目录存在
        output_path.parent.mkdir(parents=True, exist_ok=True)

        try:
            if format == "parquet":
                logger.info(f"保存为 Parquet 格式：{output_path}")
                df.write_parquet(output_path, compression="snappy")
            elif format == "csv":
                logger.info(f"保存为 CSV 格式：{output_path.with_suffix('.csv')}")
                df.write_csv(output_path.with_suffix(".csv"))
            else:
                raise ValueError(f"不支持的输出格式：{format}")

            file_size = output_path.stat().st_size / 1024 / 1024
            logger.info(f"文件保存完成，大小：{file_size:.2f} MB")

            return output_path

        except Exception as e:
            logger.error(f"数据保存失败：{e}")
            raise

    def save_funnel_results(self, output_path: Path | str | None = None) -> Path:
        """保存漏斗分析结果"""
        if self._funnel_results is None:
            raise ValueError("没有漏斗分析结果，请先运行 analyze_funnel()")

        if output_path is None:
            output_path = self.config.output_dir / "funnel_results.json"
        else:
            output_path = Path(output_path)

        import json

        output_path.parent.mkdir(parents=True, exist_ok=True)

        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(self._funnel_results, f, indent=2, ensure_ascii=False)

        logger.info(f"漏斗分析结果已保存：{output_path}")
        return output_path

    # ==================== 完整流水线 ====================

    def run(
        self,
        input_path: Path | str,
        output_path: Path | str | None = None,
        run_funnel: bool = True,
    ) -> PipelineStats:
        """
        运行完整的数据处理流水线

        Args:
            input_path: 输入文件路径
            output_path: 输出文件路径（可选）
            run_funnel: 是否运行漏斗分析

        Returns:
            PipelineStats: 流水线统计信息
        """
        total_start = time.time()

        try:
            # Extract
            df = self.extract(input_path)
            self.stats.original_count = df.select(pl.len()).collect(streaming=True).item()

            # Transform
            df_result = self.transform(df)

            # Load
            self.load(df_result, output_path)

            # 可选的漏斗分析
            if run_funnel:
                self.analyze_funnel()
                self.save_funnel_results()

            self.stats.total_time = time.time() - total_start

            self._print_summary()

            return self.stats

        except Exception as e:
            logger.error(f"流水线执行失败：{e}")
            raise

    def _print_summary(self) -> None:
        """打印执行摘要"""
        logger.info("=" * 60)
        logger.info("【执行摘要】")
        logger.info("=" * 60)
        logger.info(f"原始数据量：{self.stats.original_count:,} 条")
        logger.info(f"清洗后数据量：{self.stats.cleaned_count:,} 条")
        logger.info(f"去重后数据量：{self.stats.deduped_count:,} 条")
        logger.info(f"总运行时间：{self.stats.total_time:.2f} 秒")

        if self.stats.original_count > 0:
            removal_rate = (
                1 - self.stats.deduped_count / self.stats.original_count
            ) * 100
            logger.info(f"数据缩减率：{removal_rate:.2f}%")

        logger.info("=" * 60)
        logger.info("🎉 流水线执行完成！")
        logger.info("=" * 60)
