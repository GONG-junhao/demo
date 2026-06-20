"""
M1 数据处理流水线包

提供完整的数据 ETL 功能：
- 数据读取（Extract）
- 数据清洗、去重、会话识别（Transform）
- 数据持久化（Load）
- 漏斗转化分析（Analytics）
"""

from .config import PipelineConfig
from .logging_config import setup_logging
from .pipeline import M1DataPipeline, PipelineStats

__version__ = "1.0.0"
__all__ = [
    "M1DataPipeline",
    "PipelineConfig",
    "PipelineStats",
    "setup_logging",
]
