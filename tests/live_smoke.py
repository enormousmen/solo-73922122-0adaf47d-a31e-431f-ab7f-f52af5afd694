"""真实 HTTP 冒烟：快档达标 / 高档达标 / 超限 / 暂扣→补做→放行。

仅用于手动验证；需先把服务跑起来（默认 http://127.0.0.1:8000）：
    DATA_DIR=/tmp/arch-live python -m app.web

用法：python -I tests/live_smoke.py [BASE_URL]
"""

import gzip
import json
import re
import sys
import time
import urllib.error
import urllib.request
import uuid
import zlib

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
CHUNK = 64 * 1024
LINE = (b"2026-11-28T12:00:00Z INFO service=api request_id=%08d "
        b"status=200 latency_ms=12 path=/v1/items\n")


def http(method, path, data=None, headers=None):
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers=headers or {})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def multipart(path, filename, fields):
    boundary = "----b" + uuid.uuid4().hex
    with open(path, "rb") as f:
        content = f.read()
    lines = [f"--{boundary}\r\n".encode(),
             f'Content-Disposition: form-data; name="logfile"; '
             f'filename="{filename}"\r\n'.encode(),
             b"Content-Type: application/octet-stream\r\n\r\n", content, b"\r\n"]
    for name, value in fields.items():
        lines += [f"--{boundary}\r\n".encode(),
                  f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode(),
                  str(value).encode(), b"\r\n"]
    lines.append(f"--{boundary}--\r\n".encode())
    return b"".join(lines), {
        "Content-Type": f"multipart/form-data; boundary={boundary}"}


def upload(payload, name, size_limit=None, slow=None):
    src = "/tmp/arch-live-input.log"
    with open(src, "wb") as f:
        f.write(payload)
    fields = {}
    if size_limit is not None:
        fields["size_limit"] = size_limit
    if slow is not None:
        fields["slow"] = slow
    body, headers = multipart(src, name, fields)
    code, _ = http("POST", "/jobs", body, headers)
    assert code == 200, code
    return latest_id()


def latest_id():
    html = http("GET", "/")[1].decode()
    return re.findall(r"/jobs/([0-9a-f]{12})", html)[0]


def status(job):
    return json.loads(http("GET", f"/api/jobs/{job}")[1])


def wait(pred, timeout=30.0, label=""):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(0.05)
    raise AssertionError(f"timeout waiting for {label}")


def make_payload(chunks, last_len=12345):
    out = bytearray()
    for i in range(chunks - 1):
        block = b"".join(LINE % (i * 2000 + j) for j in range(2000))
        out += block[:CHUNK]
    tail = b"".join(LINE % (900000 + j) for j in range(2000))
    out += tail[:last_len]
    return bytes(out)


def gzip_sizes(payload, chunks):
    pieces = [payload[i * CHUNK:(i + 1) * CHUNK] for i in range(chunks)]
    return [(len(gzip.compress(p, 1)), len(gzip.compress(p, 9)))
            for p in pieces]


def check_archive(job, payload, chunks):
    code, archive = http("GET", f"/jobs/{job}/download")
    assert code == 200, code
    assert gzip.decompress(archive) == payload, "byte-identical"
    n, unused = 0, archive
    while unused:
        d = zlib.decompressobj(31)
        d.decompress(unused)
        unused = d.unused_data
        n += 1
    assert n == chunks, (n, chunks)
    print(f"  download OK: {len(archive)} B gzip, {n} members, 解压逐字节一致")


def main():
    # ---------------- 1. 快档达标
    payload = make_payload(6)
    sizes = gzip_sizes(payload, 6)
    low_total = sum(l for l, _ in sizes)
    job = upload(payload, "quick.log", size_limit=low_total + 1000)
    wait(lambda: status(job)["status"] == "DONE", label="quick done")
    st = status(job)
    assert st["high_done_count"] == 0, st["high_done_count"]
    assert st["selected_total"] == low_total, (st["selected_total"], low_total)
    print(f"1) 快档达标 job={job} low_total={low_total} "
          f"selected={st['selected_total']} high={st['high_done_count']}")
    check_archive(job, payload, 6)

    # ---------------- 2. 高档达标
    payload2 = make_payload(8)
    sizes2 = gzip_sizes(payload2, 8)
    low2 = sum(l for l, _ in sizes2)
    min2 = sum(min(l, h) for l, h in sizes2)
    limit2 = (min2 + low2) // 2
    job2 = upload(payload2, "high.log", size_limit=limit2)
    wait(lambda: status(job2)["status"] == "DONE", label="high done")
    st2 = status(job2)
    assert st2["selected_total"] <= limit2, (st2["selected_total"], limit2)
    assert st2["low_total"] > limit2, "快档合计超限才有高档"
    assert 0 < st2["high_done_count"] < 8, st2["high_done_count"]
    assert all(c["chosen"] in ("low", "high") for c in st2["chunks"])
    print(f"2) 高档达标 job={job2} limit={limit2} low={low2} min={min2} "
          f"selected={st2['selected_total']} high_done={st2['high_done_count']}")
    check_archive(job2, payload2, 8)

    # ---------------- 3. 超限
    payload3 = make_payload(5)
    sizes3 = gzip_sizes(payload3, 5)
    min3 = sum(min(l, h) for l, h in sizes3)
    limit3 = min3 - 1
    job3 = upload(payload3, "over.log", size_limit=limit3)
    wait(lambda: status(job3)["status"] == "FAILED", label="over failed")
    st3 = status(job3)
    assert st3["min_reachable"] == min3, (st3["min_reachable"], min3)
    assert st3["download_ready"] is False
    code, _ = http("GET", f"/jobs/{job3}/download")
    assert code == 409, code
    print(f"3) 超限 job={job3} limit={limit3} min={st3['min_reachable']} "
          f"high_done={st3['high_done_count']} → FAILED, 下载 409")

    # ---------------- 4. 暂扣 / 补做 / 放行
    payload4 = make_payload(5)
    sizes4 = gzip_sizes(payload4, 5)
    low4 = sum(l for l, _ in sizes4)
    job4 = upload(payload4, "hold.log", size_limit=low4 + 1000, slow="0:2")
    wait(lambda: status(job4)["chunks"][0]["state"] == "RUNNING",
         label="chunk0 running")
    worker0 = status(job4)["chunks"][0]["last_worker"]
    assert http("POST", f"/api/jobs/{job4}/chunks/0/hold")[0] == 200
    wait(lambda: any(h["idx"] == 0 and h["arrived"] for h in status(job4)["held"]),
         label="held arrived")
    assert status(job4)["low_total"] == low4 - sizes4[0][0]
    assert http("POST", f"/api/jobs/{job4}/chunks/0/redo")[0] == 200
    wait(lambda: status(job4)["status"] == "DONE", label="hold job done")
    st4 = status(job4)
    chunk0 = st4["chunks"][0]
    held0 = next(h for h in st4["held"] if h["idx"] == 0)
    assert st4["low_total"] == low4, (st4["low_total"], low4)
    assert chunk0["last_worker"] != worker0, (chunk0["last_worker"], worker0)
    code, rel = http("POST", f"/api/jobs/{job4}/chunks/0/release")
    relj = json.loads(rel)
    assert code == 200 and relj["applied"] is False and relj["counted"] is False
    print(f"4) 暂扣→补做→放行 job={job4} 旧回报 {held0['size']} B 被丢弃，"
          f"low_total 仍为 {st4['low_total']}")
    check_archive(job4, payload4, 5)

    print("LIVE SMOKE PASS")


if __name__ == "__main__":
    main()
