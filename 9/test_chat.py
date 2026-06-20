import os
import sys
from openai import OpenAI

api_key = os.getenv("SILICONFLOW_API_KEY")
if not api_key:
    print("错误: 环境变量 SILICONFLOW_API_KEY 未设置。")
    print("请先设置密钥后重试，例如:")
    print('  PowerShell: $env:SILICONFLOW_API_KEY = "你的密钥"')
    print('  cmd:        set SILICONFLOW_API_KEY=你的密钥')
    sys.exit(1)

client = OpenAI(
    api_key=api_key,
    base_url="https://api.siliconflow.cn/v1"
)

response = client.chat.completions.create(
    model="deepseek-ai/DeepSeek-V4-Flash",
    messages=[
        {"role": "user", "content": "你好，请回复测试成功。"}
    ]
)

print(response.choices[0].message.content)
