import os
import sys
import json
import time
import asyncio
import httpx
import pandas as pd
from openai import AsyncOpenAI
from openai import RateLimitError, APIConnectionError, InternalServerError, APITimeoutError
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from tqdm.asyncio import tqdm_asyncio

# ── 安全读取密钥 ──────────────────────────────────────────
api_key = os.getenv("SILICONFLOW_API_KEY")
if not api_key:
    print("错误: 环境变量 SILICONFLOW_API_KEY 未设置")
    sys.exit(1)

client = AsyncOpenAI(
    api_key=api_key,
    base_url="https://api.siliconflow.cn/v1",
    timeout=httpx.Timeout(30.0, connect=10.0)
)

# ── Prompt 模板 ───────────────────────────────────────────
SYSTEM_PROMPT = """你是专业的电商数据流清洗组件。你的唯一职责是从用户评价文本中提取结构化特征，输出严格的 JSON 对象。

字段约束:
- sentiment: 情感倾向，仅限 [正面, 负面, 中性] 之一
- category: 问题归属，仅限 [物流, 质量, 价格, 服务, 综合] 之一
- summary: 核心诉求概括，严格 ≤15 个汉字，不得包含标点符号

请仅返回一个纯净的 JSON 对象，绝不要包含诸如"好的"、"这是你的JSON"等任何额外解释性文本，也不要包含 Markdown 代码块标记。"""

USER_TEMPLATE = "评价内容:\n{review}"


# ── 异步核心函数 + Tenacity 指数退避 ──────────────────────
@retry(
    stop=stop_after_attempt(10),
    wait=wait_exponential(multiplier=1, min=2, max=60),
    retry=retry_if_exception_type((
        RateLimitError,
        APIConnectionError,
        InternalServerError,
        APITimeoutError
    ))
)
async def extract_features(text: str, sem: asyncio.Semaphore, counter: list) -> dict:
    """从单条评价中提取特征，API 级错误由 Tenacity 自动重试。"""
    async with sem:
        counter[0] += 1
        if counter[0] == 1:
            print(f"[调试] 首个请求已发出 (模型若冷启动, 需等待30-60s)...")
        response = await client.chat.completions.create(
            model="deepseek-ai/DeepSeek-V4-Pro",
            messages=[
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": USER_TEMPLATE.format(review=text)}
            ],
            response_format={"type": "json_object"},
            max_tokens=200,
            extra_body={"enable_thinking": False}
        )
    raw = response.choices[0].message.content
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return {
            "sentiment": "error",
            "category": "error",
            "summary": "JSON解析失败",
            "_raw": raw[:200]
        }
    return data


# ── 主流程 ────────────────────────────────────────────────
async def main():
    sem = asyncio.Semaphore(20)  

    df = pd.read_csv("d:/vscode-demo/9/online_shopping_10_cats.csv")

    # 分层采样: 每个 label 各取 500 条，跨类别均匀分布
    raw_subset = pd.concat([
        df[df["label"] == 0].sample(n=500, random_state=42),
        df[df["label"] == 1].sample(n=500, random_state=42),
    ]).sample(frac=1, random_state=42).reset_index(drop=True)  # 打乱顺序

    raw_subset = raw_subset.copy()
    texts = raw_subset["review"].tolist()

    print(f"待处理: {len(texts)} 条, 并发上限: 20")
    print("=" * 60)

    counter = [0]  # 用 list 传引用，追踪首个请求

    async def process_one(idx: int, review: str):
        t_item = time.perf_counter()
        try:
            features = await extract_features(review, sem, counter)
        except Exception:
            features = {"sentiment": "error", "category": "error", "summary": "重试耗尽"}
        features["_elapsed"] = round(time.perf_counter() - t_item, 2)
        features["_idx"] = idx
        return features

    t_start = time.perf_counter()
    tasks = [process_one(i, r) for i, r in enumerate(texts)]
    results = await tqdm_asyncio.gather(*tasks, desc="抽取中")

    t_total = time.perf_counter() - t_start

    # 按原始顺序重排
    results.sort(key=lambda x: x["_idx"])
    for r in results:
        r.pop("_idx", None)

    # ── 统计 ─────────────────────────────────────────
    ok_count = sum(1 for r in results if r["sentiment"] != "error")
    err_count = len(results) - ok_count

    print("-" * 60)
    print(f"完成: {len(results)} 条 | 成功: {ok_count} | 异常: {err_count}")
    print(f"总耗时: {t_total:.2f}s | 平均: {t_total/len(results):.2f}s/条")
    print(f"实际吞吐: {len(results)/t_total:.1f} 条/s")

    # ── Step 1: 水平拼接 ────────────────────────────
    feature_df = pd.DataFrame(results)
    feature_df = feature_df[["sentiment", "category", "summary"]]
    augmented = pd.concat(
        [raw_subset.reset_index(drop=True), feature_df], axis=1
    )

    # ── Step 2: 持久化落盘 ──────────────────────────
    output_path = "d:/vscode-demo/9/batch_1000_features.csv"
    augmented.to_csv(output_path, index=False, encoding="utf-8-sig")
    print(f"\n已写入: {output_path}")

    # ── Step 3: 质量校验 ────────────────────────────
    print("\n" + "=" * 60)
    print(f"形状: {augmented.shape[0]} 行 × {augmented.shape[1]} 列")
    print(f"列名: {list(augmented.columns)}")
    print(f"缺失值:\n{augmented.isnull().sum()}")
    print(f"\n前 5 条预览:")
    print(augmented.head(5).to_string(max_colwidth=30))


if __name__ == "__main__":
    asyncio.run(main())
