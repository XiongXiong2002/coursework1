import os
import json
import asyncio
import time
from QueneBatchHandle import batch_handle

class writein_error(RuntimeError):
    pass

class snapshot_handler:
    def __init__(self, logger, table):
        self.logger = logger
        self.table = table
        self.snapshot_path = "snapshots/snapshot.json"

    async def take_snapshot(self):
        await asyncio.to_thread(self._take_snapshot_sync)

    def _take_snapshot_sync(self):
        try:
            self.logger.force_fsync()
        except Exception as e:
            raise writein_error("Cannot take snapshot because log fsync failed.") from e


        os.makedirs(os.path.dirname(self.snapshot_path), exist_ok=True)

        snapshot_obj = {
            "ts": time.time(),
            "id": self.logger.log_id,
            "table": self.table
        }

        # 原子覆盖写（防止写一半损坏）
        tmp_path = self.snapshot_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(snapshot_obj, f, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())

        os.replace(tmp_path, self.snapshot_path)

        self.logger._file.close()
        self.logger._file = None
        self.logger.log_id += 1
