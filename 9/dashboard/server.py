"""
FastAPI 仪表盘服务
==================
提供品类分布、情感概览、评论检索等 REST API，并托管前端静态页面。

防御性设计:
  - 数据文件缺失时自动生成最小样本, 绝不崩溃
  - DuckDB 连接强制 read_only, 避免与写入进程冲突
  - /api/system-status 端点透传系统降级状态
"""

import os
import sys
import io
import logging
import warnings
from typing import Optional

# ── Windows 终端 UTF-8 ──────────────────────────────────────
if sys.platform == "win32":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8", errors="replace")

import pandas as pd
import numpy as np
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

# ── 日志 ────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("dashboard")

# ── DuckDB 安全连接 (read_only) ─────────────────────────────
def _safe_duckdb_read(db_path: str) -> "pd.DataFrame":
    """以只读模式连接 DuckDB 数据库，防止与写入进程冲突。"""
    try:
        import duckdb
        conn = duckdb.connect(database=db_path, read_only=True)
        try:
            result = conn.execute("SELECT * FROM reviews").fetchdf()
            return result
        finally:
            conn.close()
    except Exception as e:
        logger.warning("DuckDB 只读查询失败: %s", e)
        raise


# ── 最小样本生成器 (零崩溃回退) ────────────────────────────
def _build_minimal_sample() -> pd.DataFrame:
    """
    当所有数据文件均缺失时, 生成一个小型演示用样本 DataFrame。
    保证系统能正常启动, 不会因文件缺失而崩溃。
    """
    logger.warning("!! 正在生成最小演示样本——所有外部数据源不可用")
    return pd.DataFrame({
        "cat":            ["书籍", "书籍", "手机", "手机", "平板", "平板", "食品", "食品", "服装", "服装"],
        "sentiment":      ["正面", "负面", "正面", "负面", "正面", "负面", "正面", "负面", "正面", "负面"],
        "category":       ["内容质量", "物流慢", "性价比", "外观瑕疵", "电池续航", "屏幕划痕", "口感好", "包装破损", "尺码合适", "颜色偏差"],
        "review":         [
            "这本书写得非常好，内容详实结构清晰", "快递太慢了，等了一个多星期",
            "性价比真的很高，这个价位无敌", "手机壳有点瑕疵不过问题不大",
            "续航很满意，用了三天还有电", "收到发现屏幕有轻微划痕",
            "口感比想象中好很多", "包装破损了里面的东西都碎了",
            "尺码很正穿上很好看", "图片和实物颜色有点差"
        ],
    })


# ── 数据加载 (多重回退) ─────────────────────────────────────
FEATURES_PATH = os.path.join(os.path.dirname(__file__), "..", "batch_1000_features.csv")
RAW_PATH = os.path.join(os.path.dirname(__file__), "..", "online_shopping_10_cats.csv")
DUCKDB_PATH = os.path.join(os.path.dirname(__file__), "..", "analytics.db")

_data_source = ""
_data_warnings = []

# 尝试顺序: batch_1000_features → DuckDB → online_shopping_10_cats → 最小样本
try:
    if os.path.exists(FEATURES_PATH):
        df = pd.read_csv(FEATURES_PATH)
        _data_source = f"LLM增强数据 ({os.path.basename(FEATURES_PATH)})"
        logger.info("已加载 LLM 增强数据: %d 条", len(df))
    elif os.path.exists(DUCKDB_PATH):
        df = _safe_duckdb_read(DUCKDB_PATH)
        _data_source = f"DuckDB 只读 ({os.path.basename(DUCKDB_PATH)})"
        logger.info("已从 DuckDB 只读加载: %d 条", len(df))
    elif os.path.exists(RAW_PATH):
        df = pd.read_csv(RAW_PATH)
        _data_source = f"原始数据 ({os.path.basename(RAW_PATH)})"
        if "sentiment" not in df.columns and "label" in df.columns:
            df["sentiment"] = df["label"].map({1: "正面", 0: "负面"})
        logger.info("已加载原始数据（回退模式）: %d 条", len(df))
    else:
        # 零崩溃回退: 所有文件都不存在 → 自动生成最小样本
        df = _build_minimal_sample()
        _data_source = "内置演示样本"
        _data_warnings.append("所有外部数据文件均缺失, 当前为内置最小演示样本。"
                              "请将 batch_1000_features.csv 或 online_shopping_10_cats.csv "
                              "放入 9/ 目录以加载真实数据。")
        logger.warning("!! 所有数据文件缺失, 已回退至内置最小演示样本")
except Exception as e:
    # 最终安全网: 即使上述路径都出错也不崩溃
    logger.error("数据加载异常: %s, 回退至最小样本", e)
    df = _build_minimal_sample()
    _data_source = "内置演示样本（异常回退）"
    _data_warnings.append(f"数据加载失败: {e}")


# ── 大模型 API Key 检测 ─────────────────────────────────────
_LLM_KEY_ENV_NAMES = [
    "SILICONFLOW_API_KEY",
    "DASHSCOPE_API_KEY",
    "OPENAI_API_KEY",
]

_llm_active = False
_llm_provider = ""
_llm_warning = ""

for _key_name in _LLM_KEY_ENV_NAMES:
    _val = os.environ.get(_key_name, "")
    if _val and _val not in ("", "sk-your-key-here", "your-api-key-here"):
        _llm_active = True
        _llm_provider = _key_name
        break

if not _llm_active:
    _llm_warning = (
        "大模型 API Key 未配置。"
        "请设置环境变量 SILICONFLOW_API_KEY (或其他兼容 Key) 以启用 LLM 特征提取。"
        "当前大模型功能已降级为内置规则库计算。"
    )
    logger.warning("⚠ 大模型 API Key 缺失! 请设置 SILICONFLOW_API_KEY 环境变量")
    logger.warning("⚠ LLM 功能已降级为内置规则库")
else:
    logger.info("大模型已就绪: %s", _llm_provider)


# ── FastAPI 应用 ────────────────────────────────────────────
app = FastAPI(title="大数据分析看板 API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── 通用过滤逻辑 ────────────────────────────────────────────
def _apply_filters(
    cat: Optional[str] = None,
    sentiment: Optional[str] = None,
    query: Optional[str] = None,
) -> pd.DataFrame:
    """按品类 / 情感 / 正则关键词筛选数据子集"""
    filtered = df
    if cat:
        filtered = filtered[filtered["cat"] == cat]
    if sentiment:
        filtered = filtered[filtered["sentiment"] == sentiment]
    if query:
        reviews = filtered["review"].fillna("")
        try:
            mask = reviews.str.contains(query, case=False, na=False, regex=True)
        except Exception:
            mask = reviews.str.contains(query, case=False, na=False, regex=False)
        filtered = filtered[mask]
    return filtered


# ═══════════════════════════════════════════════════════════
# 接口 -1: 系统状态 (透传降级信息给前端)
# ═══════════════════════════════════════════════════════════
@app.get("/api/system-status")
def get_system_status():
    """
    返回当前系统运行状态及降级标记。
    前端据此展示横幅提示用户当前功能的可用性。
    """
    return {
        "status": "ok",
        "data_source": _data_source,
        "total_records": len(df),
        "llm_active": _llm_active,
        "llm_provider": _llm_provider if _llm_active else None,
        "llm_warning": _llm_warning if not _llm_active else None,
        "data_warnings": _data_warnings,
        "degraded": not _llm_active or len(_data_warnings) > 0,
    }


# ═══════════════════════════════════════════════════════════
# 接口 0: 健康检查
# ═══════════════════════════════════════════════════════════
@app.get("/api/health")
def health_check():
    return {
        "status": "ok",
        "message": "服务运行正常",
        "records": len(df),
        "data_source": _data_source,
    }


# ═══════════════════════════════════════════════════════════
# 接口 A: 品类分布统计
# ═══════════════════════════════════════════════════════════
@app.get("/api/category-distribution")
def get_category_distribution(
    sentiment: str = Query(None, description="按情感筛选，如'正面'、'负面'")
):
    filtered = _apply_filters(sentiment=sentiment)
    stats = filtered["cat"].value_counts()
    return {
        "categories": stats.index.tolist(),
        "counts": stats.values.tolist(),
    }


# ═══════════════════════════════════════════════════════════
# 接口 B: 情感分析概览
# ═══════════════════════════════════════════════════════════
@app.get("/api/sentiment-overview")
def get_sentiment_overview(
    cat: str = Query(None, description="按品类筛选")
):
    filtered = _apply_filters(cat=cat)
    pivot = filtered.groupby(["cat", "sentiment"]).size().unstack(fill_value=0)
    result = []
    for cat_name in pivot.index:
        item = {"category": cat_name}
        for col in pivot.columns:
            item[col] = int(pivot.loc[cat_name, col])
        result.append(item)
    return {"data": result}


# ═══════════════════════════════════════════════════════════
# 接口 C: 评论检索 (带正则)
# ═══════════════════════════════════════════════════════════
@app.get("/api/reviews")
def get_reviews(
    cat: str = Query(None),
    sentiment: str = Query(None),
    query: str = Query(None, description="正则关键词检索"),
    limit: int = Query(20, ge=1, le=200),
):
    filtered = _apply_filters(cat=cat, sentiment=sentiment, query=query)
    records = filtered.head(limit).to_dict(orient="records")
    return {"total": len(filtered), "data": records}


# ═══════════════════════════════════════════════════════════
# 接口 D: 品类下钻
# ═══════════════════════════════════════════════════════════
@app.get("/api/sub-category-stats")
def get_sub_category_stats(
    cat: str = Query(..., description="品类名称"),
):
    subset = df[df["cat"] == cat]
    cat_counts = subset["category"].value_counts()
    sub_data = [{"name": k, "value": int(v)} for k, v in cat_counts.items()]
    return {"category": cat, "subData": sub_data}


# ═══════════════════════════════════════════════════════════
# 静态文件 + SPA fallback (必须写在所有路由最后)
# ═══════════════════════════════════════════════════════════
app.mount("/", StaticFiles(directory="frontend", html=True), name="frontend")
