"""归档作业的核心状态机。

设计要点
========
* 每个作业有两个本地执行器线程（worker 0 / worker 1），各自领取“段任务”后
  在锁外完成 gzip 压缩，再持锁回报。
* 段状态：PENDING → RUNNING → DONE（有结果，等下一轮）→ ASSEMBLED。
* 限额作业（上传时填了字节上限）：
  1. 先给每段派一次**快档（gzip level 1）**，每段压成一个独立 gzip 成员；
  2. 已接收的快档成员字节合计**超过上限**后，才能派**高档（gzip level 9）**；
     每段最多试一次高档；
  3. 同一段两档结果都有时，选**实际字节数较小**的成员（平局取快档）；
  4. 所有段都有结果且按选择规则合计 <= 上限时，停止派发新的高档，
     按原段序把选中成员拼成归档，拼好后才开放下载；
  5. 每段都试过两档仍超限时，作业失败，显示最小可达字节数，拒绝下载。
* 作废回报（迟到 attempt、重复回报、补做后放行的旧回报）不进入结果集，
  不计入任何大小统计。
* 暂扣/补做/放行针对**快档回报**：暂扣挂起下一次快档回报；补做让另一个
  执行器重做快档；放行旧回报时若已过期则丢弃且不计大小。
* 每段一个独立 gzip 成员，按原段序拼接；解压后与原日志逐字节一致。
"""

from __future__ import annotations

import gzip
import os
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

# 段大小固定 64 KiB，最后一段允许不足。
CHUNK_SIZE = 64 * 1024
# 页面事件日志保留条数。
EVENT_LOG_MAX = 1000
WORKER_COUNT = 2

LOW_LEVEL = 1   # 快档
HIGH_LEVEL = 9  # 高档
LOW = "low"
HIGH = "high"
LEVELS = (LOW, HIGH)

PENDING = "PENDING"
RUNNING = "RUNNING"
DONE = "DONE"
ASSEMBLED = "ASSEMBLED"
EXHAUSTED = "EXHAUSTED"


def level_number(level: str) -> int:
    return HIGH_LEVEL if level == HIGH else LOW_LEVEL


def level_label(level: str) -> str:
    return "高档 gzip9" if level == HIGH else "快档 gzip1"


@dataclass
class Variant:
    """某段某一档已接收的结果（只保存当前有效结果）。"""

    level: str
    attempt: int
    worker: int
    path: str
    size: int
    received_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict:
        return {
            "level": self.level,
            "attempt": self.attempt,
            "worker": self.worker,
            "size": self.size,
            "received_at": self.received_at,
        }


@dataclass
class Chunk:
    idx: int
    state: str = PENDING
    attempt: int = 0                 # 最近一次派工的 attempt
    level: Optional[str] = None      # 最近一次派工的档位
    last_worker: Optional[int] = None
    results: dict = field(default_factory=dict)  # level -> Variant
    chosen: Optional[str] = None     # 两档都有后确定；收尾时单档段取快档
    high_tried: bool = False         # 是否派发过高档（每段最多一次）
    high_done: bool = False          # 是否实际完成过高档压缩
    redo: bool = False               # 是否由人工补做打回（只由另一个执行器接手）
    assembled: bool = False
    received_at: Optional[float] = None

    def to_dict(self) -> dict:
        return {
            "idx": self.idx,
            "state": self.state,
            "attempt": self.attempt,
            "level": self.level,
            "last_worker": self.last_worker,
            "results": {k: v.to_dict() for k, v in sorted(self.results.items())},
            "low_size": self.results[LOW].size if LOW in self.results else None,
            "high_size": (self.results[HIGH].size
                          if HIGH in self.results else None),
            "chosen": self.chosen,
            "chosen_size": (self.results[self.chosen].size
                            if self.chosen else None),
            "high_tried": self.high_tried,
            "high_done": self.high_done,
            "redo": self.redo,
            "assembled": self.assembled,
            "received_at": self.received_at,
        }


@dataclass
class HeldRecord:
    """被暂扣、尚未应用的完成回报（按 (段号, 档位) 绑定）。"""

    idx: int
    level: str
    attempt: int  # 占位时为当时的 attempt；回报到达后回填实际 attempt
    worker: int
    member_path: str
    created_at: float = field(default_factory=time.time)
    superseded: bool = False  # 该段已触发补做，旧 attempt 不再拦截
    applied: bool = False     # True 表示放行后被接收；False 表示丢弃
    size: int = 0

    def to_dict(self) -> dict:
        return {
            "idx": self.idx,
            "level": self.level,
            "attempt": self.attempt,
            "worker": self.worker,
            "created_at": self.created_at,
            "superseded": self.superseded,
            "applied": self.applied,
            "arrived": bool(self.member_path),
            "size": self.size,
        }


class Job:
    def __init__(self, job_id: str, upload_path: str, original_name: str,
                 data_dir: str, size_limit: Optional[int] = None,
                 slow_delays: Optional[dict] = None):
        self.job_id = job_id
        self.upload_path = upload_path
        self.original_name = original_name
        self.size_limit: Optional[int] = (
            None if size_limit is None else int(size_limit))
        self.dir = os.path.join(data_dir, job_id)
        os.makedirs(self.dir, exist_ok=True)

        self.chunks_dir = os.path.join(self.dir, "chunks")
        os.makedirs(self.chunks_dir, exist_ok=True)
        self.parts_dir = os.path.join(self.dir, "parts")
        os.makedirs(self.parts_dir, exist_ok=True)
        self.archive_path = os.path.join(self.dir, "archive.gz")
        self._archive_building = os.path.join(self.dir, "archive.building.gz")

        self._split_input()

        self.chunks: list[Chunk] = [Chunk(i) for i in range(self.total_chunks)]
        # key: (idx, level)；目前只对快档设卡。
        self.held: dict[tuple[int, str], HeldRecord] = {}
        self.next_attempt = 0
        self.next_to_write = 0  # 收尾拼接进度（逐段写入时更新）

        # 已接收的快档成员字节合计（只含当前有效、未被作废的回报）。
        self.low_total = 0
        self.min_reachable: Optional[int] = None
        self.failure_reason: Optional[str] = None

        # 空文件没有任何段，直接进入完成态（下载得到空归档）。
        self.status = "DONE" if self.total_chunks == 0 else "RUNNING"
        self.error: Optional[str] = None
        self.created_at = time.time()
        self.finished_at: Optional[float] = None

        # 测试钩子：chunk idx -> 额外压缩耗时秒数。
        self.slow_delays = dict(slow_delays or {})

        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.events: deque = deque(maxlen=EVENT_LOG_MAX)
        self._stop = threading.Event()
        self.workers: list[threading.Thread] = []

    # ------------------------------------------------------------------ 初始化
    def _split_input(self) -> None:
        total = 0
        idx = 0
        with open(self.upload_path, "rb") as src:
            while True:
                data = src.read(CHUNK_SIZE)
                if not data:
                    break
                with open(self._chunk_input_path(idx), "wb") as dst:
                    dst.write(data)
                total += 1
                idx += 1
        self.total_chunks = total
        self.input_size = os.path.getsize(self.upload_path)
        if total == 0:
            open(self.archive_path, "wb").close()

    def _chunk_input_path(self, idx: int) -> str:
        return os.path.join(self.chunks_dir, f"chunk_{idx:06d}.raw")

    def _part_path(self, idx: int, attempt: int, level: str) -> str:
        return os.path.join(
            self.parts_dir, f"part_{idx:06d}_a{attempt:03d}_{level}.gz")

    # ------------------------------------------------------------------ 事件
    def log(self, kind: str, message: str) -> None:
        with self.lock:
            self.events.append({"at": time.time(), "kind": kind, "message": message})

    # ------------------------------------------------------------------ 统计
    def _over_limit_locked(self) -> bool:
        """已接收快档合计是否超过上限（无限额时恒 False）。"""
        return (self.size_limit is not None
                and self.low_total > self.size_limit)

    def _selected_size_locked(self, chunk: Chunk) -> Optional[int]:
        """该段当前选中的字节数：已定选取选中档，否则取已有结果的最小者。"""
        if chunk.chosen is not None:
            return chunk.results[chunk.chosen].size
        if chunk.results:
            return min(v.size for v in chunk.results.values())
        return None

    def _selected_total_locked(self) -> int:
        return sum(s for s in (self._selected_size_locked(c)
                               for c in self.chunks) if s is not None)

    def _all_low_received_locked(self) -> bool:
        return all(LOW in c.results for c in self.chunks)

    def _all_high_tried_locked(self) -> bool:
        return all(c.high_tried for c in self.chunks)

    def _any_running_locked(self) -> bool:
        return any(c.state == RUNNING for c in self.chunks)

    def _qualified_locked(self) -> bool:
        """所有段都有结果，且已选合计达标（无限额时只看结果是否齐）。"""
        if not self._all_low_received_locked():
            return False
        if self.size_limit is None:
            return True
        return self._selected_total_locked() <= self.size_limit

    # ------------------------------------------------------------------ 调度
    def _high_allowed_locked(self) -> bool:
        """当前是否允许（继续）派发高档。

        * 上限必须有意义（未设上限时不做高档）；
        * 已接收的快档成员合计必须**超过**上限；
        * 一旦“已选合计”（每段目前取较小者）+ 尚未派高档段的“最小可能
          收益”都提示已达标，立即停止派发新的高档（在途高档允许做完）。
          由于未升级段的快档已包含在已选合计里，达标后派高档只会再降字节，
          因此达标即可停止，不必等所有段都试过高档。
        """
        if self.size_limit is None:
            return False
        if not self._over_limit_locked():
            return False
        return not self._qualified_locked()

    def _normal_candidates_locked(self) -> list[tuple[Chunk, str]]:
        """可新派的 (段, 档位)。快档优先；高档仅在门槛满足时派。"""
        high_allowed = self._high_allowed_locked()
        out: list[tuple[Chunk, str]] = []
        for c in self.chunks:
            if c.state in (RUNNING, ASSEMBLED, EXHAUSTED):
                continue
            if LOW not in c.results:
                out.append((c, LOW))
                continue
            if high_allowed and not c.high_tried:
                out.append((c, HIGH))
        return out

    def _buffered_count_locked(self) -> int:
        """已有快档结果但尚未完工的段数（页面展示用）。"""
        return sum(1 for c in self.chunks
                   if LOW in c.results and c.state != ASSEMBLED)

    def claim_work(self, worker_id: int) -> Optional[dict]:
        """执行器领任务；None 表示当前无活可干。"""
        with self.cond:
            if self.status != "RUNNING":
                return None

            candidates = self._normal_candidates_locked()
            if not candidates:
                return None

            redo = [p for p in candidates if p[0].redo]
            fresh = [p for p in candidates if not p[0].redo]
            redo.sort(key=lambda p: p[0].idx)
            fresh.sort(key=lambda p: p[0].idx)
            # 补做段优先，且只由“另一个”执行器领取。
            pick = next((p for p in redo if p[0].last_worker != worker_id), None)
            if pick is None:
                pick = fresh[0] if fresh else None
            if pick is None:
                return None

            chunk, level = pick
            is_redo = chunk.redo
            self.next_attempt += 1
            attempt = self.next_attempt
            chunk.attempt = attempt
            chunk.level = level
            chunk.state = RUNNING
            chunk.last_worker = worker_id
            chunk.redo = False
            if level == HIGH:
                chunk.high_tried = True

            action = "补做" if is_redo else "派工"
            detail = ""
            if level == HIGH:
                detail = (f"，此时已接收快档合计 {self.low_total} B "
                          f"> 上限 {self.size_limit} B")
            self.log("dispatch",
                     f"执行器 {worker_id} {action}段 {chunk.idx} "
                     f"{level_label(level)}（attempt {attempt}）{detail}")
            return {
                "idx": chunk.idx,
                "attempt": attempt,
                "level": level,
                "gzip_level": level_number(level),
                "input_path": self._chunk_input_path(chunk.idx),
                "part_path": self._part_path(chunk.idx, attempt, level),
                "slow_delay": self.slow_delays.get(chunk.idx, 0),
            }

    # ------------------------------------------------------------------ 回报
    def submit_report(self, idx: int, attempt: int, level: str, worker_id: int,
                      member_path: str) -> dict:
        """执行器完成压缩后回报；只有与在途 attempt 完全匹配才接收。"""
        with self.cond:
            if idx < 0 or idx >= len(self.chunks):
                return {"accepted": False, "reason": "未知段号", "counted": False}
            if level not in LEVELS:
                return {"accepted": False, "reason": "未知档位", "counted": False}
            chunk = self.chunks[idx]
            if (chunk.attempt != attempt or chunk.level != level
                    or chunk.state != RUNNING):
                if (level == HIGH and HIGH not in chunk.results
                        and not (chunk.state == RUNNING
                                 and chunk.level == HIGH)):
                    # 该次高档已作废且没有别的高档在途：不把它算作“已试过”，
                    # 让调度器可以重派，避免误判为“两档都试过”而提前失败。
                    chunk.high_tried = False
                self.log("stale",
                         f"执行器 {worker_id} 段 {idx} {level_label(level)} "
                         f"attempt {attempt} 迟到/作废"
                         f"（当前 attempt {chunk.attempt} "
                         f"{chunk.level or '-'} {chunk.state}），"
                         f"拒绝写入且不计入大小")
                self._safe_remove(member_path)
                return {"accepted": False, "reason": "迟到结果：attempt 已过期",
                        "counted": False}
            if level in chunk.results:
                self.log("duplicate",
                         f"执行器 {worker_id} 段 {idx} {level_label(level)} "
                         f"重复回报，拒绝重复写入且不计入大小")
                self._safe_remove(member_path)
                return {"accepted": False, "reason": "该档已接收，禁止重复写入",
                        "counted": False}
            if not os.path.exists(member_path):
                # 结果文件缺失：不接收、不计大小，把段退回待派以免永久卡住。
                chunk.state = PENDING
                chunk.attempt = 0
                chunk.level = None
                if level == HIGH:
                    chunk.high_tried = False
                self.log("error",
                         f"执行器 {worker_id} 段 {idx} {level_label(level)} "
                         f"结果文件缺失，已退回待派且不计入大小")
                self.cond.notify_all()
                return {"accepted": False, "reason": "压缩结果文件不存在",
                        "counted": False}

            size = os.path.getsize(member_path)
            chunk.results[level] = Variant(
                level=level, attempt=attempt, worker=worker_id,
                path=member_path, size=size)
            chunk.received_at = time.time()
            chunk.state = DONE
            if level == LOW:
                self.low_total += size
            else:
                chunk.high_done = True
            self.log("receive",
                     f"执行器 {worker_id} 段 {idx} {level_label(level)} 完成，"
                     f"{size} 字节，已接收（attempt {attempt}）")

            self._resolve_chunk_locked(chunk)
            self._evaluate_locked()
            self.cond.notify_all()
            return {"accepted": True, "reason": "已接收", "counted": True,
                    "size": size}

    def _resolve_chunk_locked(self, chunk: Chunk) -> None:
        """两档结果都到齐后选实际字节数较小者（平局取快档）。"""
        if chunk.chosen is not None or len(chunk.results) < len(LEVELS):
            return
        low, high = chunk.results[LOW], chunk.results[HIGH]
        chosen = LOW if low.size <= high.size else HIGH
        dropped = HIGH if chosen == LOW else LOW
        chunk.chosen = chosen
        self._safe_remove(chunk.results[dropped].path)
        self.log("choose",
                 f"段 {chunk.idx} 两档结果：快档 {low.size} B，高档 {high.size} B，"
                 f"选{'快' if chosen == LOW else '高'}档（"
                 f"{chunk.results[chosen].size} B）")

    # ------------------------------------------------------------------ 收尾
    def _evaluate_locked(self) -> None:
        """判定完成 / 超限失败；有在途任务时先等它回报。

        只有“无在途任务 + 每段都有快档结果”时才可能得出结论：
        * 达标 → 拼接归档（调度器同时停止派新高档）；
        * 每段两档都试过仍超限 → 失败并展示最小可达字节数。
        """
        if self.status != "RUNNING":
            return
        if self._any_running_locked():
            return
        if not self._all_low_received_locked():
            return

        total = self._selected_total_locked()
        if self._qualified_locked():
            self._finalize_locked(total)
            return

        if not self._over_limit_locked():
            return
        if not self._all_high_tried_locked():
            # 还有段没试过高档：唤醒在等通知的执行器继续派工。
            self.cond.notify_all()
            return
        self._fail_locked(total)

    def _finalize_locked(self, total: int) -> None:
        """按原段序拼接每段选中成员，原子落成正式归档后开放下载。"""
        for c in self.chunks:
            if c.chosen is None:
                if LOW in c.results:
                    c.chosen = LOW
                elif HIGH in c.results:
                    c.chosen = HIGH
        with open(self._archive_building, "wb") as archive:
            for c in self.chunks:
                with open(c.results[c.chosen].path, "rb") as part:
                    while True:
                        block = part.read(1024 * 1024)
                        if not block:
                            break
                        archive.write(block)
                c.assembled = True
                c.state = ASSEMBLED
                self.next_to_write = c.idx + 1
            archive.flush()
            os.fsync(archive.fileno())
        os.replace(self._archive_building, self.archive_path)
        self.status = "DONE"
        self.finished_at = time.time()
        limit_text = ("不限" if self.size_limit is None
                      else f"≤ 上限 {self.size_limit} B")
        self.log("done",
                 f"全部 {len(self.chunks)} 段就绪，已选成员合计 {total} B "
                 f"{limit_text}，按原段序拼接完成，归档可下载")
        self.cond.notify_all()

    def _fail_locked(self, min_bytes: int) -> None:
        self.min_reachable = min_bytes
        self.status = "FAILED"
        self.failure_reason = (
            f"每段都已试过快档 gzip1 与高档 gzip9，最小可达 {min_bytes} 字节"
            f"仍超过上限 {self.size_limit} 字节，拒绝下载")
        self.error = self.failure_reason
        for c in self.chunks:
            if c.state != ASSEMBLED:
                c.state = EXHAUSTED
        self._safe_remove(self._archive_building)
        self._safe_remove(self.archive_path)
        self.finished_at = time.time()
        self.log("fail",
                 f"超限：最小可达 {min_bytes} B > 上限 {self.size_limit} B，"
                 f"不生成归档，拒绝下载")
        self.cond.notify_all()

    # --------------------------------------------------------- 暂扣 / 补做 / 放行
    def hold_chunk(self, idx: int, level: str = LOW) -> dict:
        """暂扣某段快档回报：回报到达后先挂起，不接收、不计大小。"""
        with self.cond:
            if idx < 0 or idx >= len(self.chunks):
                return {"ok": False, "reason": "未知段号"}
            if level != LOW:
                return {"ok": False, "reason": "只能暂扣快档（gzip 1 级）回报"}
            if self.status != "RUNNING":
                return {"ok": False, "reason": "作业已结束，无法暂扣"}
            chunk = self.chunks[idx]
            if LOW in chunk.results:
                return {"ok": False, "reason": "快档结果已接收，无法暂扣"}
            rec = self.held.get((idx, LOW))
            if rec is not None and not rec.superseded:
                return {"ok": False, "reason": "该段快档回报已处于暂扣状态"}
            self.held[(idx, LOW)] = HeldRecord(
                idx=idx, level=LOW, attempt=chunk.attempt, worker=-1,
                member_path="")
            self.log("hold",
                     f"人工暂扣段 {idx} 快档（gzip1，attempt {chunk.attempt}）"
                     f"的完成回报")
            self.cond.notify_all()
            return {"ok": True}

    def park_report_if_held(self, idx: int, attempt: int, level: str,
                            worker_id: int, member_path: str) -> Optional[dict]:
        """回报路径上调用：若该段该档被暂扣，则把回报挂起。

        只有**当前在途 attempt**（段处于 RUNNING 且 attempt/档位一致）的回报
        才会被暂扣；迟到/作废的旧回报不拦截，交给 ``submit_report`` 按
        “迟到结果”拒绝，避免旧回报顶掉真正该扣住的新结果。

        返回非 None 表示已被暂扣（调用方不应继续接收流程）。
        暂扣后触发过补做的旧回报（superseded）同样不拦。
        """
        with self.cond:
            rec = self.held.get((idx, level))
            if rec is None or rec.superseded:
                return None
            chunk = self.chunks[idx]
            if (chunk.state != RUNNING or chunk.attempt != attempt
                    or chunk.level != level):
                return None
            size = os.path.getsize(member_path) if os.path.exists(member_path) else 0
            rec.attempt = attempt
            rec.worker = worker_id
            rec.member_path = member_path
            rec.size = size
            self.log("held",
                     f"执行器 {worker_id} 段 {idx} {level_label(level)} 回报到达，"
                     f"已暂扣（{size} B，attempt {attempt}），不计入大小")
            self.cond.notify_all()
            return {"accepted": False, "reason": "回报被暂扣，等待人工放行",
                    "counted": False}

    def redo_chunk(self, idx: int) -> dict:
        """补做某段快档：当前 attempt 作废，段回到待派快档状态。

        已接收的快档结果、已拼入归档的段不再派工（与原页面语义一致）。
        作废的旧回报文件删除且不计入任何大小统计；暂扣记录标记 superseded，
        之后放行时按迟到结果丢弃。
        """
        with self.cond:
            if idx < 0 or idx >= len(self.chunks):
                return {"ok": False, "reason": "未知段号"}
            if self.status != "RUNNING":
                return {"ok": False, "reason": "作业已结束，无法补做"}
            chunk = self.chunks[idx]
            if chunk.assembled or chunk.state == ASSEMBLED:
                return {"ok": False, "reason": "已拼入归档的段不再派工"}
            if LOW in chunk.results:
                return {"ok": False, "reason": "快档结果已接收，不再派工"}
            if HIGH in chunk.results:
                return {"ok": False, "reason": "该段已有高档结果，不再补做快档"}

            old_attempt = chunk.attempt
            old_level = chunk.level
            for key, rec in self.held.items():
                if key[0] == idx and not rec.superseded:
                    # 已到达的旧回报保留，放行时按迟到结果丢弃；未到达的
                    # 回报到达后也走迟到拒绝；两者都不计大小。
                    rec.superseded = True
            chunk.state = PENDING
            chunk.attempt = 0
            chunk.level = None
            chunk.redo = True
            # 高档只在快档结果已接收后才派发，而本分支要求尚无快档结果，
            # 因此这里不存在在途高档；high_tried 保持 False 即可。
            self.log("redo",
                     f"段 {idx} 触发快档补做，旧 attempt {old_attempt}"
                     f"（{old_level or '-'}）作废且不计入大小，等待空闲执行器接手")
            self.cond.notify_all()
            return {"ok": True}

    def release_report(self, idx: int, level: str = LOW) -> dict:
        """放行一条被暂扣的快档回报。

        * 若该段已被补做/接收：旧回报丢弃，不计入大小。
        * 若该段仍在等这份结果：正常接收并参与选择。
        """
        with self.cond:
            rec = self.held.pop((idx, level), None)
            if rec is None:
                return {"ok": False, "reason": "找不到该暂扣回报"}
            chunk = self.chunks[idx]
            stale = (rec.superseded
                     or chunk.attempt != rec.attempt
                     or chunk.level != level
                     or level in chunk.results
                     or chunk.state in (ASSEMBLED, EXHAUSTED)
                     or self.status != "RUNNING")
            if stale or not rec.member_path:
                rec.applied = False
                self._safe_remove(rec.member_path)
                self.log("stale",
                         f"放行段 {idx} {level_label(level)} 旧 attempt "
                         f"{rec.attempt} 回报：该档已由新 attempt "
                         f"{chunk.attempt} 完成（或回报尚未到达），"
                         f"旧结果丢弃且不计入大小")
                return {"ok": True, "applied": False, "counted": False}
            result = self.submit_report(idx, rec.attempt, level, rec.worker,
                                        rec.member_path)
            rec.applied = bool(result.get("accepted"))
            return {"ok": True, "applied": rec.applied, "result": result}

    # ------------------------------------------------------------------ 工具
    @staticmethod
    def _safe_remove(path: str) -> None:
        try:
            if path:
                os.remove(path)
        except OSError:
            pass

    def set_slow(self, idx: int, seconds: float) -> dict:
        with self.lock:
            if idx < 0 or idx >= len(self.chunks):
                return {"ok": False, "reason": "未知段号"}
            self.slow_delays[idx] = max(0.0, float(seconds))
            self.log("debug", f"设置段 {idx} 压缩延迟 {seconds}s（测试钩子）")
            return {"ok": True}

    def snapshot(self) -> dict:
        with self.lock:
            low_done = sum(1 for c in self.chunks if LOW in c.results)
            high_done = sum(1 for c in self.chunks if c.high_done)
            chosen_high = sum(1 for c in self.chunks if c.chosen == HIGH)
            chosen_low = sum(1 for c in self.chunks if c.chosen == LOW)
            selected_total = self._selected_total_locked()
            return {
                "job_id": self.job_id,
                "original_name": self.original_name,
                "status": self.status,
                "error": self.error,
                "failure_reason": self.failure_reason,
                "min_reachable": self.min_reachable,
                "size_limit": self.size_limit,
                "limit_set": self.size_limit is not None,
                "low_total": self.low_total,
                "low_done_count": low_done,
                "high_done_count": high_done,
                "chosen_high_count": chosen_high,
                "selected_total": selected_total,
                "selected_by_level": {LOW: chosen_low, HIGH: chosen_high},
                "over_limit": self._over_limit_locked(),
                "total_chunks": len(self.chunks),
                "next_to_write": self.next_to_write,
                "buffered": self._buffered_count_locked(),
                "max_buffered": len(self.chunks),
                "input_size": self.input_size,
                "assembled_bytes": (self.input_size if self.status == DONE
                                    else 0),
                "progress": ((low_done / len(self.chunks))
                             if self.chunks else 1.0),
                "chunks": [c.to_dict() for c in self.chunks],
                "held": [r.to_dict() for r in sorted(
                    self.held.values(), key=lambda r: (r.idx, r.level))],
                "events": list(self.events),
                "workers": [
                    {"id": t.name, "alive": t.is_alive()} for t in self.workers
                ],
                "download_ready": self.status == "DONE",
            }

    def wait_event(self, timeout: float = 15.0) -> None:
        with self.cond:
            self.cond.wait(timeout=timeout)

    def request_stop(self) -> None:
        self._stop.set()
        with self.cond:
            self.cond.notify_all()


class JobRegistry:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self._jobs: dict[str, Job] = {}
        self._lock = threading.Lock()

    def create(self, upload_path: str, original_name: str,
               size_limit: Optional[int] = None,
               slow_delays: Optional[dict] = None) -> Job:
        job_id = uuid.uuid4().hex[:12]
        with self._lock:
            job = Job(job_id, upload_path, original_name, self.data_dir,
                      size_limit=size_limit, slow_delays=slow_delays)
            self._jobs[job_id] = job
        if job.total_chunks == 0:
            job.log("info", "空文件：0 个段，直接生成空归档")
            return job
        for wid in range(WORKER_COUNT):
            t = threading.Thread(target=_worker_loop, args=(job, wid),
                                 name=f"worker-{wid}", daemon=True)
            job.workers.append(t)
            t.start()
        limit_text = ("不限" if size_limit is None else f"{int(size_limit)} B")
        job.log("info",
                f"作业创建：{job.total_chunks} 段（每段 {CHUNK_SIZE // 1024} KiB，"
                f"末段可不足），归档上限 {limit_text}，{WORKER_COUNT} 个执行器；"
                f"先压快档 gzip1，快档合计超限后才升级高档 gzip9")
        return job

    def get(self, job_id: str) -> Optional[Job]:
        return self._jobs.get(job_id)

    def all(self) -> list[Job]:
        return list(self._jobs.values())


def _do_compress(task: dict) -> None:
    """锁外执行：把一段原始数据按指定档位压成一个独立 gzip 成员。"""
    delay = task.get("slow_delay") or 0
    if delay:
        time.sleep(delay)
    with open(task["input_path"], "rb") as src:
        data = src.read()
    # mtime=0 让产物确定化；每个 part 带完整 gzip 头/尾，是独立成员。
    with open(task["part_path"], "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0,
                           compresslevel=task["gzip_level"]) as gz:
            gz.write(data)


def _worker_loop(job: Job, worker_id: int) -> None:
    while not job._stop.is_set():
        with job.cond:
            if job.status != "RUNNING":
                return
        task = job.claim_work(worker_id)
        if task is None:
            with job.cond:
                if job.status != "RUNNING":
                    return
                job.cond.wait(timeout=0.5)
            continue

        idx, attempt, level = task["idx"], task["attempt"], task["level"]
        try:
            _do_compress(task)
        except Exception as exc:  # pragma: no cover - 压缩失败兜底
            job.log("error", f"执行器 {worker_id} 压缩段 {idx} 失败：{exc}")
            with job.cond:
                chunk = job.chunks[idx]
                if chunk.attempt == attempt and chunk.state == RUNNING:
                    if chunk.level == HIGH:
                        # 高档压缩失败：允许后续重试一次（仍受上限与门槛约束）。
                        chunk.high_tried = False
                    chunk.state = PENDING
                    chunk.attempt = 0
                    chunk.level = None
                    job.cond.notify_all()
            continue

        # 回报：先查暂扣，再走正常接收；过期/重复都在锁内判定。
        parked = job.park_report_if_held(idx, attempt, level, worker_id,
                                         task["part_path"])
        if parked is not None:
            continue
        job.submit_report(idx, attempt, level, worker_id, task["part_path"])
