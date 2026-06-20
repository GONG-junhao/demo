"""
流水线配置模块

定义 M1DataPipeline 的所有可配置参数。
"""

from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class PipelineConfig:
    """
    M1 数据处理流水线配置

    Attributes:
        input_dir: 输入数据目录
        output_dir: 输出数据目录
        temp_dir: 临时文件目录
        log_level: 日志级别
        csv_chunk_size: CSV 读取块大小
        pandas_chunk_size: Pandas 分块处理大小
        num_hash_buckets: 哈希分桶数量
        session_timeout: 会话超时时间（秒）
        dedup_keys: 去重键列表
    """

    # 目录配置
    input_dir: Path = field(default_factory=lambda: Path(r"d:\vscode-demo\1"))
    output_dir: Path = field(default_factory=lambda: Path(r"d:\vscode-demo\output"))
    temp_dir: Path = field(default_factory=lambda: Path(r"d:\vscode-demo\.temp"))

    # 日志配置
    log_level: str = "INFO"

    # 数据读取配置
    csv_chunk_size: int = 500_000

    # 大数据分块处理配置
    pandas_chunk_size: int = 500_000

    # 哈希分桶去重配置
    num_hash_buckets: int = 100

    # 会话识别配置
    session_timeout: int = 1800  # 30 分钟

    # 去重维度
    dedup_keys: list[str] = field(
        default_factory=lambda: ["masked_user_id", "item_id", "behavior_type", "timestamp"]
    )

    def __post_init__(self) -> None:
        """初始化后确保目录存在"""
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.temp_dir.mkdir(parents=True, exist_ok=True)
