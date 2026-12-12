"""投喂作业：扫页、记账、隔离。

页尾校验位错写入口径（walseg-03 定稿，禁止改口，乙路径）：
- 引擎恒严检，不向调用方提供宽松开关；
- 页脚 CRC 翻转页一律单独抽入隔离廊持久化封存，禁升正式段卷；
- 同批校验全过的合规页照常升入正式段卷；
- 隔离廊与正式卷分册记账：段卷只记升格好页，坏页账在隔离廊。
"""

from __future__ import annotations

import secrets
from dataclasses import dataclass

from walseg.store.repos import IngestRepo, JournalRepo, QuarantineRepo, SegmentRepo, VolumeRepo
from walseg.store.sqlite_store import SqliteStore
from walseg.wal.constants import PAGE_SIZE
from walseg.wal.page_codec import summarize_records
from walseg.wal.segment_scan import scan_segment_bytes


@dataclass(slots=True)
class IngestOutcome:
    job_key: str
    good_pages: int
    bad_pages: int
    state: str


class QuotaExceeded(Exception):
    """事务内配额复核未过：整批回滚，零落账。"""


class IngestPipeline:
    def __init__(self, store: SqliteStore) -> None:
        self.store = store
        self.jobs = IngestRepo(store)
        self.volumes = VolumeRepo(store)
        self.segments = SegmentRepo(store)
        self.journal = JournalRepo(store)
        self.quarantine = QuarantineRepo(store)

    def run(
        self,
        operator_id: int,
        vol_key: str,
        source_name: str,
        raw: bytes,
    ) -> IngestOutcome:
        # 口径唯一：引擎恒严检。校验翻转页在此即被判出，绝无升格通道。
        rows = scan_segment_bytes(raw, strict_crc=True)
        good = 0
        bad = 0
        max_epoch = 0
        max_lsn = 0
        for row in rows:
            if self._promotable(row):
                good += 1
                header = row.page.header
                max_epoch = max(max_epoch, header.epoch)
                max_lsn = max(max_lsn, header.lsn)
            else:
                bad += 1
        page_count = good + bad

        with self.store.transaction():
            volume = self.volumes.by_key(vol_key)
            if volume is None:
                raise ValueError("段卷不存在")
            volume_id = int(volume["id"])
            # 事务内按好页复核配额，堵住预检与落账之间的并发缝隙。
            if int(volume["used_pages"]) + good > int(volume["quota_pages"]):
                raise QuotaExceeded("段卷配额将超限")

            job_key = f"ing-{secrets.token_hex(6)}"
            job_id = self.jobs.create_job(job_key, operator_id, volume_id, source_name)
            for row in rows:
                if self._promotable(row):
                    header = row.page.header
                    preview = summarize_records(row.page.records)
                    self.jobs.add_page_row(job_id, row.index, header.lsn, "accept", None, preview)
                else:
                    code = self._reject_code(row)
                    self.jobs.add_page_row(job_id, row.index, None, "reject", code, [])
                    chunk = raw[row.offset : row.offset + PAGE_SIZE]
                    if len(chunk) != PAGE_SIZE:
                        chunk = b""
                    self.quarantine.add(volume_id, row.index, code, chunk.hex())

            state = "done" if bad == 0 else "done_with_rejects"
            self.jobs.finish_job(job_id, state, good, bad)
            # 分册记账：正式卷只涨好页，坏页账在隔离廊。
            self.volumes.bump_used_pages(volume_id, good)
            if good > 0:
                self.segments.upsert_segment(
                    volume_id,
                    seg_no=max_epoch or 1,
                    epoch=max_epoch or 1,
                    path_label=source_name,
                    byte_size=good * PAGE_SIZE,
                    page_count=good,
                    formal_status="formal" if bad == 0 else "mixed",
                )
            self.journal.append(
                volume_id, max_epoch or 1, max_lsn, "ingest", f"{source_name}:{good}/{page_count}"
            )
        return IngestOutcome(job_key=job_key, good_pages=good, bad_pages=bad, state=state)

    @staticmethod
    def _promotable(row) -> bool:
        # 升格硬门槛：解码通过且页脚 CRC 复核为真，二者缺一即隔离。
        return bool(row.ok and row.page is not None and row.page.crc_ok)

    @staticmethod
    def _reject_code(row) -> str:
        if row.code:
            return row.code
        if row.page is not None and not row.page.crc_ok:
            return "CRC_FLIP"
        return "UNKNOWN"
