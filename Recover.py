import os
import json


class Recover:
    def __init__(self, snapshot_path="snapshots/snapshot.json", log_dir="logs"):
        self.snapshot_path = snapshot_path
        self.log_dir = log_dir
        self.event_map = {}

    def update(self, table, rec):
        data = dict(rec)
        data.pop("event_id", None)
        data.pop("counter", None)
        user = data.pop("user_id", None)
        if user is None:
            return

        # 如果 table 是 dict：用这种方式更新
        # （若你 table 是自定义类，再改回 table.update(user, data)）
        table[user] = data

    def recover(self):
        if not os.path.exists(self.snapshot_path):
            raise RuntimeError("Snapshot file does not exist.")

        with open(self.snapshot_path, "r", encoding="utf-8") as f:
            current_snapshot = json.load(f)

        current_log_id = int(current_snapshot["id"])
        max_counter = None

        log_path = os.path.join(self.log_dir, f"log_{current_log_id}.jsonl")

        # 扫 log：边重放 table，边聚合事件状态，边取 max_counter
        #注意这里不清楚table和信息的结构，如果有需要就自己改
        if os.path.exists(log_path):
            with open(log_path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except json.JSONDecodeError:
                        continue

                    # counter: 取最大值，而不是覆盖
                    c = rec.get("counter")
                    if isinstance(c, int):
                        max_counter = c if (max_counter is None or c > max_counter) else max_counter

                    eid = rec.get("event_id")
                    if eid is None:
                        continue
                    uid = rec.get("user_id")

                    state = self.event_map.setdefault(
                        eid,
                        {
                            "uid": uid,
                            "has1": False,
                            "has2": False,
                            "alert_needed": None,
                            "has3": False
                        }
                    )

                    t = rec.get("type")
                    if t == 1:
                        state["has1"] = True
                        self.update(current_snapshot["table"], rec)
                    elif t == 2:
                        state["has2"] = True
                        an = rec.get("alert_needed")
                        state["alert_needed"] = an if isinstance(an, bool) else state["alert_needed"]
                    elif t == 3:
                        state["has3"] = True

        # 读完整个 log 之后再生成名单
        need_detect = []
        need_alert = []

        for eid, state in self.event_map.items():
            if state["has3"]:
                continue
            if state["has2"]:
                if state["alert_needed"] is True:
                    need_alert.append((eid, state.get("uid")))
            else:
                if state["has1"]:
                    need_detect.append((eid, state.get("uid")))

        next_counter = (max_counter + 1) if isinstance(max_counter, int) else 0
        return current_log_id, next_counter, need_detect, need_alert
