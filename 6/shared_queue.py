"""
共享队列模块
===========
用于在生产者和消费者之间共享队列对象
"""

import queue
import threading


class SharedQueue:
    """线程安全的共享队列"""

    _instance = None
    _lock = threading.Lock()

    def __new__(cls, maxsize=1000):
        """单例模式，确保只有一个队列实例"""
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._queue = queue.Queue(maxsize=maxsize)
        return cls._instance

    @property
    def queue(self):
        """获取底层队列对象"""
        return self._queue

    def put(self, item, block=True, timeout=None):
        """写入队列"""
        return self._queue.put(item, block=block, timeout=timeout)

    def get(self, block=True, timeout=None):
        """从队列获取"""
        return self._queue.get(block=block, timeout=timeout)

    def task_done(self):
        """标记任务完成"""
        self._queue.task_done()

    def qsize(self):
        """获取队列大小"""
        return self._queue.qsize()

    def empty(self):
        """检查队列是否为空"""
        return self._queue.empty()

    def full(self):
        """检查队列是否已满"""
        return self._queue.full()


# 创建全局共享队列实例
# 背压组件(a): 有界队列，maxsize=100，当队列达到上限时，.put() 将自动阻塞生产者
shared_queue = SharedQueue(maxsize=100)
