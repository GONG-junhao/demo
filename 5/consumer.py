"""
M2 实时事件流消费者（Consumer）
================================
功能：
  - 持续监听 streaming_logs.jsonl 文件末尾追加的内容（类似 tail -f）
  - 统计每 10 秒滑动窗口内的新增点击数（view）和购买数（purchase）
  - 在控制台打印滑动窗口的小计
  - 支持 Ctrl+C 优雅退出

使用方式：
  python consumer.py [--file streaming_logs.jsonl] [--window 10]

按 Ctrl+C 可随时停止程序
"""

import json
import time
import signal
import argparse
import os
from datetime import datetime
from typing import Dict, List
from collections import defaultdict


# ============================================================
# 1. 全局状态与控制
# ============================================================

class GracefulShutdown:
    """优雅停机控制器"""
    def __init__(self):
        self.stop_requested = False
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        print("\n\n⚠️  收到停止信号，正在安全退出...")
        self.stop_requested = True
    
    @property
    def should_stop(self):
        return self.stop_requested


# ============================================================
# 2. 滑动窗口统计器
# ============================================================

class SlidingWindowStats:
    """
    滑动窗口统计器
    ---------------
    维护一个时间窗口内的事件计数，支持动态添加和自动过期
    """
    
    def __init__(self, window_seconds: int = 10):
        """
        Parameters
        ----------
        window_seconds : int
            滑动窗口大小（秒）
        """
        self.window_seconds = window_seconds
        # 存储 (timestamp, behavior_type) 元组
        self.events: List[tuple] = []
    
    def add_event(self, timestamp: float, behavior_type: str):
        """
        添加事件到窗口
        
        Parameters
        ----------
        timestamp : float
            事件发生的时间戳
        behavior_type : str
            行为类型（view/cart/purchase）
        """
        self.events.append((timestamp, behavior_type))
        self._clean_expired(timestamp)
    
    def _clean_expired(self, current_time: float):
        """清理过期事件"""
        cutoff_time = current_time - self.window_seconds
        # 移除窗口外的事件
        self.events = [
            (ts, behavior) 
            for ts, behavior in self.events 
            if ts > cutoff_time
        ]
    
    def get_stats(self) -> Dict[str, int]:
        """
        获取当前窗口内的统计
        
        Returns
        -------
        Dict[str, int]
            各行为类型的计数
        """
        stats = defaultdict(int)
        for _, behavior in self.events:
            stats[behavior] += 1
        return dict(stats)
    
    def get_summary(self) -> str:
        """
        获取格式化的统计摘要
        
        Returns
        -------
        str
            格式化的统计字符串
        """
        stats = self.get_stats()
        view_count = stats.get('view', 0)
        cart_count = stats.get('cart', 0)
        purchase_count = stats.get('purchase', 0)
        total = sum(stats.values())
        
        return (f"📊 滑动窗口统计（最近 {self.window_seconds} 秒）\n"
                f"  👁️  点击 (view):     {view_count:>6,} 次\n"
                f"  🛒 加购 (cart):     {cart_count:>6,} 次\n"
                f"  💰 购买 (purchase): {purchase_count:>6,} 次\n"
                f"  📦 总计:            {total:>6,} 条")


# ============================================================
# 3. 文件监听器（tail -f 实现）
# ============================================================

class FileTailer:
    """
    文件尾部监听器
    ---------------
    模拟 Linux 的 tail -f 命令，持续读取文件新追加的内容
    """
    
    def __init__(self, file_path: str, poll_interval: float = 0.1):
        """
        Parameters
        ----------
        file_path : str
            要监听的文件路径
        poll_interval : float
            轮询间隔（秒）
        """
        self.file_path = file_path
        self.poll_interval = poll_interval
        self.file_handle = None
        self.current_position = 0
    
    def open(self):
        """打开文件并定位到末尾"""
        if not os.path.exists(self.file_path):
            raise FileNotFoundError(f"文件不存在: {self.file_path}")
        
        self.file_handle = open(self.file_path, 'r', encoding='utf-8')
        
        # 定位到文件末尾（初始不读取历史数据）
        self.file_handle.seek(0, 2)  # 2 = SEEK_END
        self.current_position = self.file_handle.tell()
        
        print(f"📂 已打开文件: {self.file_path}")
        print(f"📍 当前位置: {self.current_position:,} 字节")
    
    def read_new_lines(self) -> List[str]:
        """
        读取新追加的行
        
        Returns
        -------
        List[str]
            新行的列表
        """
        new_lines = []
        
        # 移动到最后读取的位置
        self.file_handle.seek(self.current_position)
        
        # 读取新内容
        new_content = self.file_handle.read()
        
        if new_content:
            # 按行分割
            lines = new_content.split('\n')
            # 最后一个元素可能是空字符串（如果以换行结尾）
            for line in lines:
                if line.strip():
                    new_lines.append(line)
            
            # 更新位置
            self.current_position = self.file_handle.tell()
        
        return new_lines
    
    def close(self):
        """关闭文件"""
        if self.file_handle:
            self.file_handle.close()
            print(f"\n✅ 文件已关闭")


# ============================================================
# 4. 主流程
# ============================================================

def main():
    """主流程：启动消费者监听脚本"""
    
    # 解析命令行参数
    parser = argparse.ArgumentParser(
        description='M2 实时事件流消费者（Consumer）',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python consumer.py                              # 监听默认文件
  python consumer.py --file streaming_logs.jsonl  # 指定文件
  python consumer.py --window 10                  # 10 秒滑动窗口
        """
    )
    parser.add_argument('--file', type=str, 
                       default='d:/vscode-demo/5/streaming_logs.jsonl',
                       help='要监听的 JSONL 文件路径')
    parser.add_argument('--window', type=int, default=10,
                       help='滑动窗口大小（秒），默认: 10')
    
    args = parser.parse_args()
    
    print("=" * 60)
    print("👁️  M2 实时事件流消费者（Consumer）")
    print("=" * 60)
    print(f"\n📂 监听文件: {args.file}")
    print(f"⏱️  滑动窗口: {args.window} 秒")
    print(f"\n💡 提示: 按 Ctrl+C 可随时停止程序")
    print("-" * 60)
    
    # 初始化优雅停机
    shutdown = GracefulShutdown()
    
    try:
        # 检查文件是否存在
        if not os.path.exists(args.file):
            print(f"\n❌ 错误: 文件不存在 {args.file}")
            print(f"💡 请先运行 producer.py 生成数据")
            return
        
        # 初始化组件
        tailer = FileTailer(args.file, poll_interval=0.1)
        stats = SlidingWindowStats(window_seconds=args.window)
        
        # 打开文件
        tailer.open()
        
        # 记录统计
        total_processed = 0
        total_errors = 0
        start_time = time.time()
        last_print_time = time.time()
        
        print("\n🎬 开始监听文件变化...")
        print("-" * 60)
        
        # 主循环
        while not shutdown.should_stop:
            # 读取新行
            new_lines = tailer.read_new_lines()
            
            if new_lines:
                current_time = time.time()
                
                for line in new_lines:
                    try:
                        # 解析 JSON
                        event = json.loads(line)
                        
                        # 提取关键信息
                        behavior_type = event.get('behavior_type', 'unknown')
                        event_time = event.get('event_time', '')
                        
                        # 添加到滑动窗口
                        stats.add_event(current_time, behavior_type)
                        
                        total_processed += 1
                        
                    except json.JSONDecodeError as e:
                        total_errors += 1
                        if total_errors <= 5:  # 只显示前 5 个错误
                            print(f"\n⚠️  JSON 解析错误: {e}")
                            print(f"   原始行: {line[:100]}...")
                    except Exception as e:
                        total_errors += 1
                        if total_errors <= 5:
                            print(f"\n❌ 处理错误: {e}")
                
                # 每 2 秒打印一次统计
                if current_time - last_print_time >= 2:
                    elapsed = current_time - start_time
                    print(f"\n⏱️  [{elapsed:6.1f}s] "
                          f"已处理: {total_processed:>6,} 条 | "
                          f"错误: {total_errors:>3} 条")
                    print(stats.get_summary())
                    print("-" * 60)
                    last_print_time = current_time
            
            # 短暂休眠（避免 CPU 占用过高）
            time.sleep(tailer.poll_interval)
    
    except KeyboardInterrupt:
        print("\n\n⚠️  收到 KeyboardInterrupt，正在安全退出...")
    
    except Exception as e:
        print(f"\n\n❌ 发生异常: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        # 清理资源
        print("\n" + "=" * 60)
        print("📊 最终统计")
        print("=" * 60)
        
        elapsed = time.time() - start_time
        print(f"运行时间: {elapsed:.1f} 秒")
        print(f"总处理事件数: {total_processed:,}")
        print(f"总错误数: {total_errors}")
        
        if total_processed > 0:
            print(f"\n{stats.get_summary()}")
        
        tailer.close()
        print("=" * 60)
        print("✅ 程序已安全退出")


if __name__ == '__main__':
    main()
