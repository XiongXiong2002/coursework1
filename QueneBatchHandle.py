import asyncio
import os
import json
import time

class writein_error(RuntimeError):
    pass


class batch_handle:
    def __init__(self,max_batch =5, max_wait = 0.1,max_queue_size=100,counter =0,log_id=0):
        
        self.max_batch = max_batch
        self.max_wait = max_wait
        self.queue = asyncio.Queue(maxsize=max_queue_size)
        self._task = None
        self.stop_event = asyncio.Event()
        self.error_triggered = False

        self.counter = counter  # 用于测试，记录处理了多少批次
        self._write_lock = asyncio.Lock()
        self.log_dir   = "logs"
        self._file      = None
        
        self.fsync_interval = 0.2  # 200ms
        self._last_fsync = 0.0
        self.fail_writein_count = 0


        self.log_id = log_id  # 用于区分不同实例的日志文件
      

    async def handler(self, batch):
       
        async with self._write_lock:
            await asyncio.to_thread(self._handle_batch_sync, batch)

    def _handle_batch_sync(self, batch):
        current_counter = self.counter

        # 若 snapshot 后切过 log，这里会自动打开新文件
        if self._file is None:
            os.makedirs(self.log_dir, exist_ok=True)
            self._file = open(
                os.path.join(self.log_dir, f"log_{self.log_id}.jsonl"),
                "a",
                encoding="utf-8"
            )

        start_pos = None
        try:
            # 记录本批开始前的文件位置
            start_pos = self._file.tell()

            # 整批一次性写入
            lines = []
            for item in batch:
                rec = dict(item) if isinstance(item, dict) else {"value": item}
                rec["counter"] = self.counter
                self.counter += 1
                lines.append(json.dumps(rec, ensure_ascii=False) + "\n")

            self._file.write("".join(lines))
            self._file.flush()

            now = time.monotonic()
            if now - self._last_fsync >= self.fsync_interval:
                os.fsync(self._file.fileno())
                self._last_fsync = now

        except Exception as e:
            # 失败就回滚文件到本批开始前
            try:
                if start_pos is not None and self._file is not None:
                    self._file.flush()
                    self._file.seek(start_pos)
                    self._file.truncate()
            except Exception:
                # 回滚失败则关闭句柄，防止继续污染
                try:
                    if self._file is not None:
                        self._file.close()
                except Exception:
                    pass
                self._file = None

            # 回滚 counter
            self.counter = current_counter

            # 直接报错（进入 error state 由上层处理）
            raise writein_error("Log write failed.") from e


    def force_fsync(self):
        if self._file is None:
            return
        try:
            self._file.flush()
            os.fsync(self._file.fileno())
            self._last_fsync = time.monotonic()
        except Exception as e:
            raise writein_error("Force fsync failed.") from e


    async def queue_item(self, item):
        if self.error_triggered:
            raise asyncio.QueueFull("Queue is in error state, cannot accept new items.")
        try:
            self.queue.put_nowait(item)
        except asyncio.QueueFull as e:
            self.error_triggered = True
            raise writein_error("Queue is full, cannot accept new items.") from e

    async def stop(self):
        self.stop_event.set()
        if self._task:
            await self._task
            self._task = None

   

    async def take_list(self):
        items = []

        # 只对“第一条”做一次等待；等不到说明此刻没数据
        try:
            first = await asyncio.wait_for(self.queue.get(), timeout=self.max_wait)
        except asyncio.TimeoutError:
            return items

        items.append(first)
       

        # 之后尽量非阻塞地把本轮能取到的吸干
        for _ in range(self.max_batch - 1):
            try:
                items.append(self.queue.get_nowait())
                
            except asyncio.QueueEmpty:
                break

        return items

    def _drain_nowait_all(self):
   
        items = []
        while True:
            try:
                items.append(self.queue.get_nowait())
               
            except asyncio.QueueEmpty:
                break
        return items
    
    async def run_loop(self):
        try:
            while not self.stop_event.is_set():
                batch = await self.take_list()
                if not batch:
                    continue

                try:
                    await self.handler(batch)
                except Exception as e:
                    # 写入出问题就进入 error state + 停机，让上游立刻感知（queue_item 会拒收）
                    self.error_triggered = True
                    raise writein_error("Error occurred while handling batch.") from e
                for _ in batch:
                    self.queue.task_done()

        except asyncio.CancelledError:
            # 允许被取消，用于快速停机；下面仍会尽量 drain
            pass

        # 停机前尽量把队列里剩余的都写完；若写失败，同样进入 error state
        remaining_items = self._drain_nowait_all()
        if remaining_items:
            try:
                await self.handler(remaining_items)
            except Exception:
                self.error_triggered = True
                raise
            for _ in remaining_items:
                self.queue.task_done()

    async def start(self):
       if self._task is None:
           self.stop_event.clear()
           self._task = asyncio.create_task(self.run_loop())
            

    