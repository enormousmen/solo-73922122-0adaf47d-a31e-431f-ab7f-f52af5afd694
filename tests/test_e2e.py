"""端到端实测脚本（不依赖 pytest，直接 python 运行）。

覆盖：
  1. 不限额基础流程：双执行器 → 按序拼接 → 解压逐字节还原 → 成员数 == 段数。
  2. 快档达标：已接收快档合计 <= 上限 → 不派高档，直接拼接 + 可下载。
  3. 高档达标：快档超限 → 派高档，每段取较小者后达标；停止派高档的行为；
     解压还原。
  4. 超限：每段两档都试过仍超限 → FAILED，展示最小可达字节数，下载被拒。
  5. 暂扣 → 补做 → 放行：快档回报被扣/被作废时不计入大小，最终归档正确。
  6. 作废回报不计入大小 + 接口守卫（下载门控、已拼接段拒绝再派工、404）。
  7. 切段边界：末段不足 64 KiB 的精确切段与逐字节还原。

运行：python -I tests/test_e2e.py
"""

from __future__ import annotations

import gzip
import os
import shutil
import sys
import tempfile
import time
import zlib

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.model import CHUNK_SIZE, JobRegistry  # noqa: E402
from app.web import app  # noqa: E402

FAILURES: list[str] = []

LINE = (b"2026-11-28T12:00:00Z INFO service=api request_id=%08d "
        b"status=200 latency_ms=12 path=/v1/items\n")


def check(cond: bool, msg: str) -> None:
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {msg}")
    if not cond:
        FAILURES.append(msg)


def wait_until(predicate, timeout: float = 20.0, interval: float = 0.02) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def make_temp_registry() -> tuple[JobRegistry, str]:
    tmp = tempfile.mkdtemp(prefix="arch-test-")
    return JobRegistry(tmp), tmp


def count_gzip_members(path: str) -> int:
    """用 zlib 多成员解压统计 gzip 成员数（每个成员独立 gzip 头/尾）。"""
    with open(path, "rb") as f:
        data = f.read()
    count = 0
    unused = data
    while unused:
        if unused[:2] != b"\x1f\x8b":
            raise AssertionError(f"位置 {len(data) - len(unused)} 不是 gzip 成员头")
        d = zlib.decompressobj(wbits=31)
        d.decompress(unused)
        unused = d.unused_data
        count += 1
    return count


def make_log(path: str, chunks: int, last_len: int = CHUNK_SIZE - 123) -> bytes:
    """生成指定段数的确定性文本日志；前 N-1 段严格 64 KiB，末段可不足。"""
    payload = bytearray()
    for i in range(max(chunks - 1, 0)):
        line_block = b"".join(LINE % (i * 2000 + j) for j in range(2000))
        payload += line_block[:CHUNK_SIZE]
    if chunks:
        tail = b"".join(LINE % (900000 + j) for j in range(2000))
        payload += tail[:last_len]
    with open(path, "wb") as f:
        f.write(payload)
    return bytes(payload)


def expected_sizes(payload: bytes, chunks: int):
    """独立计算每段两档的 gzip 字节数（与实现使用同一压缩参数）。"""
    out = []
    for i in range(chunks):
        piece = payload[i * CHUNK_SIZE:(i + 1) * CHUNK_SIZE]
        out.append((len(gzip.compress(piece, 1)), len(gzip.compress(piece, 9))))
    return out


# ---------------------------------------------------------------- 1. 基础流程
def test_basic_flow() -> None:
    print("\n=== 测试 1：不限额基础流程（双执行器/拼接/还原/成员数）===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in1.log")
        original = make_log(src, chunks=7)
        job = reg.create(src, "in1.log")
        check(wait_until(lambda: job.status == "DONE"), "作业在超时内完成")
        snap = job.snapshot()
        check(snap["total_chunks"] == 7, "切成 7 段")
        check(all(c["state"] == "ASSEMBLED" for c in snap["chunks"]),
              "所有段均为 ASSEMBLED")
        check(snap["high_done_count"] == 0, "不限额作业不做高档压缩")
        check(snap["selected_total"] == snap["low_total"],
              "已选合计 == 已接收快档合计")
        members = count_gzip_members(job.archive_path)
        check(members == 7, f"gzip 成员数 == 段数（{members} == 7）")
        with gzip.open(job.archive_path, "rb") as gz:
            check(gz.read() == original, "解压后逐字节还原原日志")
        workers = {c["last_worker"] for c in snap["chunks"]}
        check(workers == {0, 1}, f"两个执行器都参与了压缩（{workers}）")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------------------------------- 2. 快档达标
def test_low_pass_qualifies() -> None:
    print("\n=== 测试 2：快档达标（合计 <= 上限，不升级高档）===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in2.log")
        original = make_log(src, chunks=6)
        sizes = expected_sizes(original, 6)
        low_total = sum(l for l, _ in sizes)
        limit = low_total + 1000  # 快档合计明显达标
        job = reg.create(src, "in2.log", size_limit=limit)
        check(wait_until(lambda: job.status == "DONE"), "作业完成")
        snap = job.snapshot()
        check(snap["status"] == "DONE" and snap["download_ready"],
              "达标后开放下载")
        check(snap["low_total"] == low_total,
              f"已接收快档合计 {snap['low_total']} == 独立计算 {low_total}")
        check(snap["high_done_count"] == 0, "快档已达标：没有任何段做高档")
        check(snap["selected_total"] == low_total and low_total <= limit,
              "已选成员合计 <= 上限")
        check(len(snap["events"]) >= 0, "事件流可读")
        no_high_dispatch = not any(
            e["kind"] == "dispatch" and "高档" in e["message"]
            for e in snap["events"])
        check(no_high_dispatch, "事件流中没有高档派工")
        with gzip.open(job.archive_path, "rb") as gz:
            check(gz.read() == original, "解压后逐字节还原")
        check(count_gzip_members(job.archive_path) == 6, "6 个 gzip 成员")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------------------------------- 3. 高档达标
def test_high_pass_qualifies() -> None:
    print("\n=== 测试 3：高档达标（快档超限 → 升级 gzip9 → 选较小者达标）===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in3.log")
        original = make_log(src, chunks=8)
        sizes = expected_sizes(original, 8)
        low_total = sum(l for l, _ in sizes)
        min_total = sum(min(l, h) for l, h in sizes)
        check(min_total < low_total, "测试数据：高档合计确实小于快档合计")
        # 取一个只能靠“部分段升档”才能达标的上限。
        limit = (min_total + low_total) // 2
        check(min_total <= limit < low_total, f"上限 {limit} 介于两档合计之间")

        job = reg.create(src, "in3.log", size_limit=limit)
        check(wait_until(lambda: job.status == "DONE"), "作业完成")

        snap = job.snapshot()
        check(snap["status"] == "DONE" and snap["download_ready"], "达标可下载")
        check(snap["low_total"] == low_total,
              f"已接收快档合计 {snap['low_total']} == 独立计算 {low_total}")
        check(snap["low_done_count"] == 8, "所有段都有快档结果")
        high_done = snap["high_done_count"]
        check(0 < high_done < 8,
              f"实际做过高档的段数为 {high_done}：既升级过又提前停止（< 8）")
        check(snap["selected_total"] <= limit,
              f"已选合计 {snap['selected_total']} <= 上限 {limit}")

        # 每段的选择必须等于两档中的较小者（平局取快档）。
        choice_ok = True
        expect_total = 0
        for c, (low, high) in zip(snap["chunks"], sizes):
            if c["high_size"] is None:
                expect = "low"
            else:
                expect = "low" if low <= high else "high"
            if c["chosen"] != expect:
                choice_ok = False
            expect_total += min(low, high) if c["high_size"] is not None else low
        check(choice_ok, "每段都选了实际字节数较小的档位")
        check(expect_total == snap["selected_total"],
              f"已选合计 {snap['selected_total']} == 各段较小者独立求和 {expect_total}")
        # 高档派工总数 <= 段数（每段最多试一次）。
        high_dispatches = [e for e in snap["events"]
                           if e["kind"] == "dispatch" and "高档" in e["message"]]
        check(len(high_dispatches) == high_done,
              f"高档派工次数 {len(high_dispatches)} == 高档完成段数 {high_done}")
        check(all("已接收快档合计" in e["message"]
                  and ">" in e["message"].split("已接收快档合计", 1)[1]
                  for e in high_dispatches),
              "每次高档派工都发生在已接收快档合计超过上限之后")
        check(len({c["idx"] for c in snap["chunks"] if c["high_tried"]}) == high_done,
              "每段最多派一次高档（做过高档的段互不重复）")
        check(snap["selected_total"] + sum(
            (c["low_size"] - c["chosen_size"])
            for c in snap["chunks"] if c["chosen"] == "low"
            and c["high_size"] is not None) >= min_total,
            "停止派高档后仍满足“最小可达”下界约束")
        with gzip.open(job.archive_path, "rb") as gz:
            check(gz.read() == original, "解压后逐字节还原")
        check(count_gzip_members(job.archive_path) == 8, "8 个 gzip 成员")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------------------------------- 4. 超限
def test_over_limit_fails() -> None:
    print("\n=== 测试 4：超限（每段两档都试过仍超限 → 拒绝下载）===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in4.log")
        original = make_log(src, chunks=6)
        sizes = expected_sizes(original, 6)
        min_total = sum(min(l, h) for l, h in sizes)
        limit = min_total - 1  # 无论如何都达不到
        job = reg.create(src, "in4.log", size_limit=limit)
        check(wait_until(lambda: job.status in ("DONE", "FAILED")), "作业给出结论")
        snap = job.snapshot()
        check(snap["status"] == "FAILED", "作业状态为 FAILED")
        check(snap["download_ready"] is False, "download_ready=false")
        check(snap["high_done_count"] == 6, "每段都实际做过高档压缩（6 段）")
        check(snap["min_reachable"] == min_total,
              f"最小可达字节数 {snap['min_reachable']} == 独立计算 {min_total}")
        check(snap["min_reachable"] > limit, "最小可达仍超过上限")
        check(not os.path.exists(job.archive_path), "没有生成归档文件")
        check("最小可达" in (snap["failure_reason"] or ""),
              "失败原因包含最小可达字节数")
        check(any(e["kind"] == "fail" for e in snap["events"]),
              "事件流记录了 fail")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------- 5. 暂扣 -> 补做 -> 放行（不计大小）
def test_hold_redo_release() -> None:
    print("\n=== 测试 5：暂扣快档回报 → 补做 → 放行旧回报（不计大小）===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in5.log")
        original = make_log(src, chunks=6)
        sizes = expected_sizes(original, 6)
        low_total = sum(l for l, _ in sizes)
        # 段 0 压缩很慢，保证有时间在它 RUNNING 时设卡。
        job = reg.create(src, "in5.log", size_limit=low_total + 1000,
                         slow_delays={0: 2.0})
        check(wait_until(lambda: job.chunks[0].state == "RUNNING"),
              "段 0 已被某个执行器领取并执行")
        first_worker = job.chunks[0].last_worker
        check(job.hold_chunk(0)["ok"], "对段 0 设置暂扣")

        check(wait_until(lambda: job.held.get((0, "low")) is not None
                         and job.held[(0, "low")].member_path),
              "快档回报到达并被暂扣")
        held_size = job.held[(0, "low")].size
        held_attempt = job.held[(0, "low")].attempt
        check(held_size > 0, f"被扣回报记录实际字节数（{held_size} B）")
        check(job.chunks[0].state == "RUNNING",
              "暂扣期间段 0 不算已接收，不计入 low_total")
        received_others = sum(
            c.results["low"].size for c in job.chunks
            if c.idx != 0 and "low" in c.results)
        check(job.low_total == received_others,
              f"low_total 为 {job.low_total}，不含被扣的 {held_size} B，"
              f"且等于其余已接收段合计 {received_others}")
        check(job.redo_chunk(0)["ok"], "触发段 0 快档补做")
        check(job.held[(0, "low")].superseded, "旧暂扣回报标记为 superseded")
        check(wait_until(lambda: job.chunks[0].state in ("DONE", "ASSEMBLED")
                         and job.chunks[0].attempt != held_attempt),
              "补做快档结果被接收（新 attempt）")
        redo_worker = job.chunks[0].last_worker
        check(redo_worker != first_worker,
              f"补做由另一个执行器完成（{first_worker} -> {redo_worker}）")
        check(wait_until(lambda: job.status == "DONE"), "补做后作业完成")
        snap = job.snapshot()
        check(snap["low_total"] == low_total,
              f"最终已接收快档合计 {snap['low_total']} == 独立计算 {low_total}"
              f"（作废回报 {held_size} B 未计入）")

        before_mtime = os.path.getmtime(job.archive_path)
        rel = job.release_report(0)
        check(rel["ok"] and rel.get("applied") is False,
              "放行旧回报：作为迟到结果丢弃（applied=False）")
        check(rel.get("counted") is False, "放行旧回报不计入大小（counted=False）")
        check(job.low_total == low_total, "丢弃后 low_total 未变化")
        with gzip.open(job.archive_path, "rb") as gz:
            check(gz.read() == original, "归档未被旧回报覆盖，逐字节还原")
        check(os.path.getmtime(job.archive_path) == before_mtime,
              "丢弃迟到结果时归档文件未被写入")
        check(any(e["kind"] == "stale" for e in job.snapshot()["events"]),
              "事件流记录了迟到结果拒绝（stale）")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ------------------------------- 6. HTTP 接口守卫 + 作废回报不计入大小
def test_api_guards_and_http() -> None:
    print("\n=== 测试 6：HTTP 接口（上限表单/下载门控/已拼接拒绝/404）===")
    tmp = tempfile.mkdtemp(prefix="arch-web-")
    app.config["TESTING"] = True
    from app import web as webmod
    old_reg = webmod.registry
    webmod.registry = JobRegistry(tmp)
    client = app.test_client()
    try:
        payload = make_log(os.path.join(tmp, "src.log"), chunks=3)
        low_total = sum(l for l, _ in expected_sizes(payload, 3))
        with open(os.path.join(tmp, "src.log"), "rb") as f:
            resp = client.post("/jobs", data={"logfile": (f, "service.log"),
                                              "size_limit": str(low_total + 10)},
                               content_type="multipart/form-data",
                               follow_redirects=False)
        check(resp.status_code in (302, 303), f"上传重定向到作业页（{resp.status_code}）")
        job_id = resp.headers["Location"].rstrip("/").split("/")[-1]
        job = webmod.registry.get(job_id)
        check(job.size_limit == low_total + 10, "表单里的字节上限被采纳")
        check(wait_until(lambda: job.status == "DONE"), "作业完成")

        dl = client.get(f"/jobs/{job_id}/download")
        check(dl.status_code == 200, "全部拼好且达标后允许下载")
        check(gzip.decompress(dl.data) == payload, "HTTP 下载内容解压后逐字节一致")

        # 已 ASSEMBLED 的段：暂扣/补做都必须被拒。
        r1 = client.post(f"/api/jobs/{job_id}/chunks/0/hold")
        r2 = client.post(f"/api/jobs/{job_id}/chunks/0/redo")
        check(r1.status_code == 409 and r2.status_code == 409,
              "已拼接段拒绝暂扣与再派工（409）")

        st = client.get(f"/api/jobs/{job_id}").get_json()
        for key in ("selected_total", "high_done_count", "low_total",
                    "size_limit", "download_ready", "chunks", "held", "events",
                    "min_reachable", "failure_reason"):
            check(key in st, f"状态接口包含字段 {key}")
        check(st["download_ready"] is True and st["selected_total"] == low_total,
              "download_ready=true 且已选合计等于快档合计")
        check(client.get("/api/jobs/nope").status_code == 404, "未知作业返回 404")

        # 超限作业：下载必须 409。
        over_src = os.path.join(tmp, "src2.log")
        over_payload = make_log(over_src, chunks=3)
        min_total = sum(min(l, h) for l, h in expected_sizes(over_payload, 3))
        with open(over_src, "rb") as f:
            resp2 = client.post("/jobs", data={"logfile": (f, "over.log"),
                                               "size_limit": str(min_total - 1)},
                                content_type="multipart/form-data",
                                follow_redirects=False)
        job2_id = resp2.headers["Location"].rstrip("/").split("/")[-1]
        job2 = webmod.registry.get(job2_id)
        check(wait_until(lambda: job2.status == "FAILED"), "超限作业 FAILED")
        dr = client.get(f"/jobs/{job2_id}/download")
        check(dr.status_code == 409, "超限作业拒绝下载（409）")
        page = client.get(f"/jobs/{job2_id}").data.decode()
        check("最小可达" in page, "作业页展示最小可达字节数")

        # 非法上限被拒绝。
        with open(os.path.join(tmp, "src.log"), "rb") as f:
            bad = client.post("/jobs", data={"logfile": (f, "bad.log"),
                                             "size_limit": "-5"},
                              content_type="multipart/form-data")
        check(bad.status_code == 400, "负数上限被拒绝（400）")
    finally:
        webmod.registry = old_reg
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------- 7. 末段不足 64 KiB 的精确切段校验
def test_chunk_sizes() -> None:
    print("\n=== 测试 7：64 KiB 切段边界与末段不足 ===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in7.log")
        size = CHUNK_SIZE * 3 + 12345
        with open(src, "wb") as f:
            f.write(bytes((i % 251 for i in range(size))))
        job = reg.create(src, "in7.log", size_limit=size)
        check(wait_until(lambda: job.status in ("DONE", "FAILED")), "作业给出结论")
        raw_sizes = [os.path.getsize(job._chunk_input_path(i))
                     for i in range(job.total_chunks)]
        check(raw_sizes == [CHUNK_SIZE, CHUNK_SIZE, CHUNK_SIZE, 12345],
              f"切段大小正确，末段不足 64 KiB（{raw_sizes}）")
        check(job.total_chunks == 4, "段数 = 3 整段 + 1 末段 = 4")
        if job.status == "DONE":
            with gzip.open(job.archive_path, "rb") as gz:
                check(gz.read() == bytes((i % 251 for i in range(size))),
                      "二进制内容逐字节还原")
        else:
            check(job.min_reachable is not None, "超限时给出最小可达字节数")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    test_basic_flow()
    test_low_pass_qualifies()
    test_high_pass_qualifies()
    test_over_limit_fails()
    test_hold_redo_release()
    test_api_guards_and_http()
    test_chunk_sizes()
    print("\n" + "=" * 60)
    if FAILURES:
        print(f"存在 {len(FAILURES)} 个失败项：")
        for m in FAILURES:
            print(" -", m)
        sys.exit(1)
    print("全部实测通过 ✔")
