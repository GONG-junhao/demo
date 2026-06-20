"""
日志配置模块

为流水线提供统一的日志配置。
"""

import logging
import sys
from typing import Optional


def setup_logging(level: str = "INFO", log_file: Optional[str] = None) -> None:
    """
    设置日志配置

    Args:
        level: 日志级别（DEBUG, INFO, WARNING, ERROR, CRITICAL）
        log_file: 日志文件路径，如果为 None 则只输出到控制台
    """
    # 获取根日志记录器
    root_logger = logging.getLogger()

    # 清除现有的处理器
    root_logger.handlers.clear()

    # 设置日志级别
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    root_logger.setLevel(numeric_level)

    # 创建日志格式
    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # 创建控制台处理器
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    root_logger.addHandler(console_handler)

    # 创建文件处理器（如果指定了日志文件）
    if log_file:
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        root_logger.addHandler(file_handler)

    # 减少第三方库的日志噪音
    logging.getLogger("polars").setLevel(logging.WARNING)
    logging.getLogger("pyarrow").setLevel(logging.WARNING)
    logging.getLogger("pandas").setLevel(logging.WARNING)
