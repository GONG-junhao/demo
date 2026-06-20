"""快速诊断脚本：测试模型连通性。30s 内出结果。"""
import os, sys, time
from openai import OpenAI

api_key = os.getenv("SILICONFLOW_API_KEY")
if not api_key:
    print("SILICONFLOW_API_KEY 未设置")
    sys.exit(1)

client = OpenAI(api_key=api_key, base_url="https://api.siliconflow.cn/v1")

# 测试几个可能的免费模型名
candidates = [
    "Qwen/Qwen3.5-4B",
    "Qwen/Qwen2.5-7B-Instruct",
    "Qwen/QwQ-32B",
    "deepseek-ai/DeepSeek-V2-Chat",
]

for model in candidates:
    print(f"测试 {model} ... ", end="", flush=True)
    try:
        t0 = time.time()
        resp = client.chat.completions.create(
            model=model,
            messages=[{"role": "user", "content": "回复:OK"}],
            max_tokens=10,
            timeout=20
        )
        elapsed = time.time() - t0
        content = resp.choices[0].message.content.strip()
        print(f"成功 ({elapsed:.1f}s) → {content}")
    except Exception as e:
        print(f"失败 → {type(e).__name__}: {str(e)[:80]}")
