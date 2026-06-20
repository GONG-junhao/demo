
import polars as pl
import random
import string
import json
from datetime import datetime, timedelta

random.seed(42)
NUM_ROWS = 1_000_000
OUTPUT_FILE = 'large_data.csv'

EVENT_TYPES = ['login', 'click', 'purchase', 'logout', 'view']
EVENT_TYPOS = {'click': 'clik', 'purchase': 'purchse', 'view': 'vew'}

def gen_event_id():
    return '' if random.random() < 0.001 else ''.join(random.choices(string.ascii_lowercase + string.digits, k=32))

def gen_user_id():
    return random.choice(['-1', 'guest', 'unknown', '0']) if random.random() < 0.01 else f'user_{random.randint(1000, 99999)}'

def gen_action_time():
    base = datetime(2024, 1, 1) + timedelta(days=random.randint(0, 365), hours=random.randint(0, 23), minutes=random.randint(0, 59), seconds=random.randint(0, 59))
    return base.isoformat() if random.random() < 0.5 else str(int(base.timestamp() * 1000))

def gen_event_type():
    evt = random.choice(EVENT_TYPES)
    return EVENT_TYPOS.get(evt, evt) if random.random() < 0.02 and evt in EVENT_TYPOS else evt

def gen_device_info():
    return json.dumps({
        'os': random.choice(['iOS', 'Android', 'Windows', 'macOS', 'Linux']),
        'browser': random.choice(['Chrome', 'Safari', 'Firefox', 'Edge']),
        'screen': f"{random.choice([1920, 1440, 1366])}x{random.choice([1080, 900, 768])}",
        'device_id': ''.join(random.choices(string.hexdigits.lower(), k=16))
    })

def gen_metadata():
    return random.choice(['正常备注', '换行\n内容', '制表符\t内容', '特殊@#$字符', '多行\n第二行\n第三行', '带引号\"test\"', '混合\n\t&*', ''])

print(f'开始生成 {NUM_ROWS:,} 行数据...')
data = {
    'event_id': [gen_event_id() for _ in range(NUM_ROWS)],
    'user_id': [gen_user_id() for _ in range(NUM_ROWS)],
    'action_time': [gen_action_time() for _ in range(NUM_ROWS)],
    'event_type': [gen_event_type() for _ in range(NUM_ROWS)],
    'device_info': [gen_device_info() for _ in range(NUM_ROWS)],
    'metadata': [gen_metadata() for _ in range(NUM_ROWS)]
}

print('创建 DataFrame 并保存...')
pl.DataFrame(data).write_csv(OUTPUT_FILE)
print(f'完成！已生成 {OUTPUT_FILE}')
