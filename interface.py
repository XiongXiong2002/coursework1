from QueneBatchHandle import batch_handle, writein_error
from SnapshotHandle import snapshot_handler
import asyncio


class Persistence_Module:
    def __init__(self, table, max_batch=10, max_wait=0.1, max_queue_size=1000, counter=0, log_id=0):
        self.table = table

        self.logger = batch_handle(
            max_batch=max_batch,
            max_wait=max_wait,
            max_queue_size=max_queue_size,
            counter=counter,
            log_id=log_id
        )

        self.snapshotter = snapshot_handler(self.logger, table=table)

        # snapshot loop 控制
        self.snapshot_stop = asyncio.Event()
        self._snapshot_task: asyncio.Task | None = None

        self._started = False

    async def start(self, enable_snapshot_loop=True, snapshot_threshold=500, poll_interval=0.05):
        """
        运行期启动：先 start logger，再按需启动 snapshot loop。
        """
        if self._started:
            return

        await self.logger.start()

        if enable_snapshot_loop:
            self.snapshot_stop.clear()
            self._snapshot_task = asyncio.create_task(
                self.snapshot_loop_by_count(threshold=snapshot_threshold, poll_interval=poll_interval)
            )

        self._started = True

    async def stop(self, final_snapshot=False):
        """
        停机：先停 snapshot loop，再停 logger，最后可选做一次 snapshot。
        """
        if not self._started:
            return

        await self._stop_snapshot_loop()

        await self.logger.stop()

        if final_snapshot:
            # 手动强一致点：失败就上抛让统合层知道
            await self.snapshotter.take_snapshot()

        self._started = False

    async def append(self, rec: dict):
        """
        对外唯一写入口：写不进去就直接上抛（让统合层暂停/停机）。
        """
        await self.logger.queue_item(rec)

    async def snapshot_once(self):
        """
        手动 snapshot：失败上抛。
        """
        await self.snapshotter.take_snapshot()

    async def snapshot_loop_by_count(self, threshold=500, poll_interval=0.05):
        """
        定期快照（按 counter 增量触发）。定期快照失败不让循环死掉。
        """
        last_snapshot_counter = 0
        try:
            while not self.snapshot_stop.is_set():
                await asyncio.sleep(poll_interval)
                current = self.logger.counter
                if current - last_snapshot_counter >= threshold:
                    try:
                        await self.snapshotter.take_snapshot()
                        last_snapshot_counter = current
                    except Exception:
                        raise writein_error("Snapshot loop failed.") from None
        except asyncio.CancelledError:
            pass

    async def _stop_snapshot_loop(self):
        if self._snapshot_task is None:
            return
        self.snapshot_stop.set()
        task = self._snapshot_task
        self._snapshot_task = None
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception:
        # task already failed (e.g., writein_error) — ignore during cleanup
            pass