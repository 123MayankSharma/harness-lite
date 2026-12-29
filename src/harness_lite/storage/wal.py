"""Page-Table Write-Ahead Log (WAL) — append-only binary source of truth.

Layout:
- Fixed-size logical pages (default 64 KiB) packed into bounded segment files.
- 32-byte Page Header (`HLWP`) + sequential 24-byte Record Frames (`HLR1`) with CRC32 checksums.
- Supports multi-page spanning records for payloads > (page_size - 56 bytes).
- Maintains a persistent `page_table.idx` (atomically replaced) and reconstructs it
  automatically from segment files if missing or torn.
- Synchronous `fsync()` on landmark events; torn-tail truncation on startup recovery.
- `InMemoryPageTableWAL` shares identical framing/page-table mechanics with zero disk writes.
"""

from __future__ import annotations

import bisect
import json
import os
import struct
import sys
import threading
import zlib
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterator, Literal, Protocol

from harness_lite.domain.errors import WALCorruptionError, WALReadError
from harness_lite.domain.events import EventEnvelope

DEFAULT_PAGE_SIZE = 65_536  # 64 KiB
DEFAULT_MAX_PAGES_PER_SEGMENT = 1024  # 64 MiB per segment

PAGE_MAGIC = b"HLWP"
PAGE_VERSION = 1
PAGE_HEADER_FMT = "<4sHHQQII"
PAGE_HEADER_SIZE = struct.calcsize(PAGE_HEADER_FMT)  # 32 bytes

FLAG_PAGE_SEALED = 1 << 0
FLAG_PAGE_ARCHIVED = 1 << 1
FLAG_PAGE_CONTINUATION = 1 << 2

REC_MAGIC = b"HLR1"
REC_HEADER_FMT = "<4sQIHHI"
REC_HEADER_SIZE = struct.calcsize(REC_HEADER_FMT)  # 24 bytes

REC_TYPE_EVENT = 1
REC_TYPE_MULTI_HEAD = 3
REC_TYPE_CONTINUATION = 4

FLAG_REC_LANDMARK = 1 << 0
FLAG_REC_MULTI_SPAN = 1 << 1


def _crc32(data: bytes | bytearray | memoryview) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


@dataclass(slots=True)
class PageTableEntry:
    page_id: int
    segment_id: int
    file_offset: int
    page_size: int
    first_lsn: int
    last_lsn: int
    record_count: int
    used_bytes: int
    state: Literal["ACTIVE", "SEALED", "ARCHIVED"]
    checksum: int
    span_pages: int = 1
    is_continuation: bool = False

    def to_dict(self) -> dict[str, object]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> PageTableEntry:
        return cls(
            page_id=int(data["page_id"]),  # type: ignore[arg-type]
            segment_id=int(data["segment_id"]),  # type: ignore[arg-type]
            file_offset=int(data["file_offset"]),  # type: ignore[arg-type]
            page_size=int(data["page_size"]),  # type: ignore[arg-type]
            first_lsn=int(data["first_lsn"]),  # type: ignore[arg-type]
            last_lsn=int(data["last_lsn"]),  # type: ignore[arg-type]
            record_count=int(data["record_count"]),  # type: ignore[arg-type]
            used_bytes=int(data["used_bytes"]),  # type: ignore[arg-type]
            state=str(data["state"]),  # type: ignore[assignment]
            checksum=int(data["checksum"]),  # type: ignore[arg-type]
            span_pages=int(data.get("span_pages", 1)),  # type: ignore[arg-type]
            is_continuation=bool(data.get("is_continuation", False)),
        )


@dataclass(frozen=True, slots=True)
class AppendResult:
    lsn: int
    page_id: int
    byte_offset: int
    envelope: EventEnvelope


class _SegmentBackend(Protocol):
    def read_page(self, segment_id: int, file_offset: int, page_size: int) -> bytes: ...
    def write_page(
        self, segment_id: int, file_offset: int, data: bytes, *, fsync: bool
    ) -> None: ...
    def truncate_segment(self, segment_id: int, new_size: int) -> None: ...
    def remove_segment(self, segment_id: int) -> None: ...
    def list_segment_ids(self) -> list[int]: ...
    def segment_size(self, segment_id: int) -> int: ...
    def sync_all(self) -> None: ...
    def load_page_table_index(self) -> list[PageTableEntry] | None: ...
    def save_page_table_index(self, entries: list[PageTableEntry]) -> None: ...
    def close(self) -> None: ...


class _DiskSegmentBackend:
    """File-backed WAL segment storage with exclusive writer lock and atomic index saves."""

    def __init__(self, wal_dir: Path) -> None:
        self._dir = wal_dir
        self._dir.mkdir(parents=True, exist_ok=True)
        self._lock_path = self._dir / "wal.lock"
        self._index_path = self._dir / "page_table.idx"
        self._lock_fd: int | None = None
        self._fds: dict[int, int] = {}
        self._acquire_lock()

    def _acquire_lock(self) -> None:
        flags = os.O_CREAT | os.O_RDWR
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        fd = os.open(str(self._lock_path), flags, 0o600)
        try:
            # Ensure file has at least 1 byte for Windows msvcrt.locking
            if os.fstat(fd).st_size == 0:
                os.write(fd, b"1")
                os.lseek(fd, 0, os.SEEK_SET)
            if sys.platform == "win32":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            raise WALReadError(
                f"WAL directory {self._dir} is already locked by another writer: {exc}"
            ) from exc
        self._lock_fd = fd

    def _seg_path(self, segment_id: int) -> Path:
        return self._dir / f"wal_{segment_id:06d}.seg"

    def _get_fd(self, segment_id: int) -> int:
        fd = self._fds.get(segment_id)
        if fd is not None:
            return fd
        path = self._seg_path(segment_id)
        flags = os.O_CREAT | os.O_RDWR
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        fd = os.open(str(path), flags, 0o600)
        self._fds[segment_id] = fd
        return fd

    def read_page(self, segment_id: int, file_offset: int, page_size: int) -> bytes:
        fd = self._get_fd(segment_id)
        os.lseek(fd, file_offset, os.SEEK_SET)
        chunks: list[bytes] = []
        remaining = page_size
        while remaining > 0:
            buf = os.read(fd, remaining)
            if not buf:
                break
            chunks.append(buf)
            remaining -= len(buf)
        return b"".join(chunks)

    def write_page(
        self, segment_id: int, file_offset: int, data: bytes, *, fsync: bool
    ) -> None:
        fd = self._get_fd(segment_id)
        os.lseek(fd, file_offset, os.SEEK_SET)
        view = memoryview(data)
        written = 0
        while written < len(data):
            n = os.write(fd, view[written:])
            if n <= 0:
                raise OSError("Short write to WAL segment")
            written += n
        if fsync:
            os.fsync(fd)

    def truncate_segment(self, segment_id: int, new_size: int) -> None:
        fd = self._get_fd(segment_id)
        os.ftruncate(fd, new_size)
        os.fsync(fd)

    def remove_segment(self, segment_id: int) -> None:
        fd = self._fds.pop(segment_id, None)
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
        path = self._seg_path(segment_id)
        if path.exists():
            path.unlink()

    def list_segment_ids(self) -> list[int]:
        ids: list[int] = []
        for p in self._dir.glob("wal_*.seg"):
            stem = p.stem
            if stem.startswith("wal_") and stem[4:].isdigit():
                ids.append(int(stem[4:]))
        return sorted(ids)

    def segment_size(self, segment_id: int) -> int:
        path = self._seg_path(segment_id)
        return path.stat().st_size if path.exists() else 0

    def sync_all(self) -> None:
        for fd in self._fds.values():
            os.fsync(fd)

    def load_page_table_index(self) -> list[PageTableEntry] | None:
        if not self._index_path.exists():
            return None
        try:
            raw = self._index_path.read_text(encoding="utf-8")
            doc = json.loads(raw)
            if not isinstance(doc, dict) or doc.get("version") != PAGE_VERSION:
                return None
            entries = doc.get("entries")
            if not isinstance(entries, list):
                return None
            return [PageTableEntry.from_dict(e) for e in entries]
        except Exception:
            return None

    def save_page_table_index(self, entries: list[PageTableEntry]) -> None:
        tmp = self._dir / "page_table.idx.tmp"
        payload = json.dumps(
            {
                "version": PAGE_VERSION,
                "entries": [e.to_dict() for e in entries],
            },
            separators=(",", ":"),
        )
        tmp.write_text(payload, encoding="utf-8")
        with open(tmp, "rb+") as fh:
            os.fsync(fh.fileno())
        os.replace(tmp, self._index_path)

    def close(self) -> None:
        for fd in list(self._fds.values()):
            try:
                os.fsync(fd)
            except OSError:
                pass
            try:
                os.close(fd)
            except OSError:
                pass
        self._fds.clear()
        if self._lock_fd is not None:
            try:
                if sys.platform == "win32":
                    import msvcrt

                    os.lseek(self._lock_fd, 0, os.SEEK_SET)
                    msvcrt.locking(self._lock_fd, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(self._lock_fd)
            except OSError:
                pass
            self._lock_fd = None


class _MemorySegmentBackend:
    """In-memory segment backend for `--in-memory` mode and unit testing (zero disk writes)."""

    def __init__(self) -> None:
        self._segments: dict[int, bytearray] = {}
        self._index: list[PageTableEntry] | None = None

    def read_page(self, segment_id: int, file_offset: int, page_size: int) -> bytes:
        seg = self._segments.get(segment_id)
        if seg is None or file_offset >= len(seg):
            return b""
        return bytes(seg[file_offset : file_offset + page_size])

    def write_page(
        self, segment_id: int, file_offset: int, data: bytes, *, fsync: bool
    ) -> None:
        seg = self._segments.setdefault(segment_id, bytearray())
        end = file_offset + len(data)
        if end > len(seg):
            seg.extend(b"\x00" * (end - len(seg)))
        seg[file_offset:end] = data

    def truncate_segment(self, segment_id: int, new_size: int) -> None:
        seg = self._segments.get(segment_id)
        if seg is not None and new_size < len(seg):
            del seg[new_size:]

    def remove_segment(self, segment_id: int) -> None:
        self._segments.pop(segment_id, None)

    def list_segment_ids(self) -> list[int]:
        return sorted(self._segments.keys())

    def segment_size(self, segment_id: int) -> int:
        seg = self._segments.get(segment_id)
        return len(seg) if seg is not None else 0

    def sync_all(self) -> None:
        return None

    def load_page_table_index(self) -> list[PageTableEntry] | None:
        if self._index is None:
            return None
        return [PageTableEntry.from_dict(e.to_dict()) for e in self._index]

    def save_page_table_index(self, entries: list[PageTableEntry]) -> None:
        self._index = [PageTableEntry.from_dict(e.to_dict()) for e in entries]

    def close(self) -> None:
        return None


def _pack_page_header(
    *,
    flags: int,
    page_id: int,
    first_lsn: int,
    used_bytes: int,
    body_bytes: bytes | bytearray | memoryview,
) -> tuple[bytes, int]:
    """Build 32-byte page header with CRC32 over header[0..28] + body_bytes."""
    hdr_no_crc = struct.pack(
        "<4sHHQQI",
        PAGE_MAGIC,
        PAGE_VERSION,
        flags,
        page_id,
        first_lsn,
        used_bytes,
    )
    crc = _crc32(hdr_no_crc + bytes(body_bytes))
    return hdr_no_crc + struct.pack("<I", crc), crc


def _unpack_page_header(raw: bytes) -> tuple[bytes, int, int, int, int, int, int]:
    if len(raw) < PAGE_HEADER_SIZE:
        raise WALCorruptionError("Page shorter than 32-byte header")
    return struct.unpack(PAGE_HEADER_FMT, raw[:PAGE_HEADER_SIZE])


def _pack_record_header(
    *,
    lsn: int,
    payload_len: int,
    rec_type: int,
    flags: int,
    crc_data: bytes,
) -> bytes:
    prefix = struct.pack("<4sQIHH", REC_MAGIC, lsn, payload_len, rec_type, flags)
    crc = _crc32(prefix + crc_data)
    return prefix + struct.pack("<I", crc)


class PageTableWAL:
    """Append-only binary WAL indexed by a fixed-page Page Table."""

    def __init__(
        self,
        wal_dir: Path | None,
        *,
        page_size: int = DEFAULT_PAGE_SIZE,
        max_pages_per_segment: int = DEFAULT_MAX_PAGES_PER_SEGMENT,
        _backend: _SegmentBackend | None = None,
    ) -> None:
        if page_size < 1024:
            raise ValueError("page_size must be at least 1024 bytes")
        if max_pages_per_segment < 1:
            raise ValueError("max_pages_per_segment must be >= 1")
        self.page_size = page_size
        self.max_pages_per_segment = max_pages_per_segment
        self._lock = threading.RLock()
        self._closed = False
        if _backend is not None:
            self._backend = _backend
        elif wal_dir is not None:
            self._backend = _DiskSegmentBackend(wal_dir)
        else:
            self._backend = _MemorySegmentBackend()

        self._pages: dict[int, PageTableEntry] = {}
        self._head_pages: list[PageTableEntry] = []  # Sorted by first_lsn for O(log P) lookup
        self._head_first_lsns: list[int] = []
        self._next_lsn: int = 1
        self._next_page_id: int = 0
        self._current_segment_id: int = 1
        self._pages_in_current_segment: int = 0
        self._active_page_id: int | None = None
        self._active_buf: bytearray | None = None
        self.recovered_truncated_records: int = 0

        try:
            self._recover_on_open()
        except BaseException:
            self._backend.close()
            raise

    @property
    def last_lsn(self) -> int:
        return self._next_lsn - 1

    def page_table_entries(self) -> list[PageTableEntry]:
        with self._lock:
            return [self._pages[pid] for pid in sorted(self._pages)]

    def _rebuild_lsn_index(self) -> None:
        heads = [
            e
            for _, e in sorted(self._pages.items())
            if not e.is_continuation and e.record_count > 0 and e.first_lsn > 0
        ]
        heads.sort(key=lambda e: e.first_lsn)
        self._head_pages = heads
        self._head_first_lsns = [e.first_lsn for e in heads]

    def _recover_on_open(self) -> None:
        """Load or reconstruct Page Table and recover/truncate any torn tail writes."""
        seg_ids = self._backend.list_segment_ids()
        if not seg_ids:
            self._backend.save_page_table_index([])
            return

        # Always validate physical segments against index (or reconstruct if index missing/corrupt)
        rebuilt: dict[int, PageTableEntry] = {}
        loaded_idx = self._backend.load_page_table_index()
        archived_ids = (
            {e.page_id for e in loaded_idx if e.state == "ARCHIVED"}
            if loaded_idx is not None
            else set()
        )

        # Scan all physical pages across segments in physical order
        raw_pages_by_id: dict[int, tuple[int, int, bytes]] = {}
        for seg_id in seg_ids:
            seg_len = self._backend.segment_size(seg_id)
            remainder = seg_len % self.page_size
            if remainder != 0:
                # Truncate partial unaligned page write at segment tail
                self._backend.truncate_segment(seg_id, seg_len - remainder)
                self.recovered_truncated_records += 1
                seg_len -= remainder
            num_slots = seg_len // self.page_size
            for slot in range(num_slots):
                off = slot * self.page_size
                raw = self._backend.read_page(seg_id, off, self.page_size)
                if len(raw) < PAGE_HEADER_SIZE or raw[:4] != PAGE_MAGIC:
                    if raw.strip(b"\x00"):
                        self.recovered_truncated_records += 1
                    continue
                magic, ver, flags, page_id, first_lsn, used_bytes, page_crc = _unpack_page_header(raw)
                if magic != PAGE_MAGIC or ver != PAGE_VERSION:
                    self.recovered_truncated_records += 1
                    continue
                raw_pages_by_id[page_id] = (seg_id, off, raw)

        if not raw_pages_by_id:
            for seg_id in seg_ids:
                self._backend.remove_segment(seg_id)
            self._backend.save_page_table_index([])
            return

        sorted_pids = sorted(raw_pages_by_id.keys())
        idx = 0
        max_lsn_seen = 0
        last_valid_pid: int | None = None
        last_valid_seg = 1
        last_valid_slot = -1
        tail_truncated = False

        while idx < len(sorted_pids):
            pid = sorted_pids[idx]
            seg_id, off, raw = raw_pages_by_id[pid]
            _, _, flags, _, first_lsn, used_bytes, page_crc = _unpack_page_header(raw)
            is_sealed = bool(flags & FLAG_PAGE_SEALED)
            is_cont = bool(flags & FLAG_PAGE_CONTINUATION)
            is_tail_page = idx == len(sorted_pids) - 1

            if is_cont:
                # Orphan continuation page without valid head — truncate tail from here
                self.recovered_truncated_records += 1
                tail_truncated = True
                break

            # Verify sealed non-tail page header CRC to detect silent historical bit-rot
            if is_sealed and not is_tail_page and used_bytes <= self.page_size:
                if raw[PAGE_HEADER_SIZE : PAGE_HEADER_SIZE + 4] == REC_MAGIC:
                    _, _, _, first_rtype, _, _ = struct.unpack(
                        REC_HEADER_FMT, raw[PAGE_HEADER_SIZE : PAGE_HEADER_SIZE + REC_HEADER_SIZE]
                    )
                else:
                    first_rtype = -1
                expected_page_crc = _crc32(raw[:28] + raw[PAGE_HEADER_SIZE:used_bytes])
                if expected_page_crc != page_crc and first_rtype != REC_TYPE_MULTI_HEAD:
                    raise WALCorruptionError(
                        f"Historical sealed WAL page {pid} failed page CRC check"
                    )

            # Parse records sequentially inside this page
            pos = PAGE_HEADER_SIZE
            valid_end = PAGE_HEADER_SIZE
            page_first_lsn = 0
            page_last_lsn = 0
            rec_count = 0
            multi_span_handled = False
            torn_found = False

            while pos + REC_HEADER_SIZE <= self.page_size:
                if raw[pos : pos + 4] == b"\x00\x00\x00\x00":
                    break
                if raw[pos : pos + 4] != REC_MAGIC:
                    if is_sealed and not is_tail_page:
                        raise WALCorruptionError(
                            f"Corrupted record magic in sealed historical page {pid} at offset {pos}"
                        )
                    torn_found = True
                    self.recovered_truncated_records += 1
                    break
                _, rec_lsn, payload_len, rec_type, rec_flags, rec_crc = struct.unpack(
                    REC_HEADER_FMT, raw[pos : pos + REC_HEADER_SIZE]
                )

                if rec_type == REC_TYPE_EVENT:
                    rec_end = pos + REC_HEADER_SIZE + payload_len
                    if rec_end > self.page_size:
                        if is_sealed and not is_tail_page:
                            raise WALCorruptionError(
                                f"Oversized corrupt frame in sealed page {pid} (lsn={rec_lsn})"
                            )
                        torn_found = True
                        self.recovered_truncated_records += 1
                        break
                    payload = raw[pos + REC_HEADER_SIZE : rec_end]
                    expected_crc = _crc32(raw[pos : pos + 20] + payload)
                    if expected_crc != rec_crc:
                        if is_sealed and not is_tail_page:
                            raise WALCorruptionError(
                                f"CRC mismatch in sealed historical page {pid} (lsn={rec_lsn})"
                            )
                        torn_found = True
                        self.recovered_truncated_records += 1
                        break
                    if page_first_lsn == 0:
                        page_first_lsn = rec_lsn
                    page_last_lsn = rec_lsn
                    rec_count += 1
                    valid_end = rec_end
                    pos = rec_end

                elif rec_type == REC_TYPE_MULTI_HEAD:
                    # Collect chunk 0 + continuation pages
                    chunk0_max = self.page_size - (pos + REC_HEADER_SIZE)
                    chunk0_len = min(payload_len, chunk0_max)
                    chunks = [raw[pos + REC_HEADER_SIZE : pos + REC_HEADER_SIZE + chunk0_len]]
                    collected = chunk0_len
                    cont_entries: list[tuple[int, int, int, int, int]] = []
                    scan_i = idx + 1
                    span_ok = True

                    while collected < payload_len:
                        if scan_i >= len(sorted_pids):
                            span_ok = False
                            break
                        cpid = sorted_pids[scan_i]
                        if cpid != pid + (scan_i - idx):
                            span_ok = False
                            break
                        cseg, coff, craw = raw_pages_by_id[cpid]
                        _, _, cflags, _, _, _, _ = _unpack_page_header(craw)
                        if not (cflags & FLAG_PAGE_CONTINUATION):
                            span_ok = False
                            break
                        if craw[PAGE_HEADER_SIZE : PAGE_HEADER_SIZE + 4] != REC_MAGIC:
                            span_ok = False
                            break
                        _, clsn, clen, ctype, _, ccrc = struct.unpack(
                            REC_HEADER_FMT,
                            craw[PAGE_HEADER_SIZE : PAGE_HEADER_SIZE + REC_HEADER_SIZE],
                        )
                        cend = PAGE_HEADER_SIZE + REC_HEADER_SIZE + clen
                        if ctype != REC_TYPE_CONTINUATION or clsn != rec_lsn or cend > self.page_size:
                            span_ok = False
                            break
                        cpayload = craw[PAGE_HEADER_SIZE + REC_HEADER_SIZE : cend]
                        if _crc32(craw[PAGE_HEADER_SIZE : PAGE_HEADER_SIZE + 20] + cpayload) != ccrc:
                            span_ok = False
                            break
                        chunks.append(cpayload)
                        collected += clen
                        cont_entries.append((cpid, cseg, coff, cend, _crc32(craw[:28] + craw[32:cend])))
                        scan_i += 1

                    full_payload = b"".join(chunks)
                    if not span_ok or len(full_payload) != payload_len:
                        # Only treat as recoverable torn write if this multi-page record is at the tail
                        if scan_i < len(sorted_pids) and not (
                            _unpack_page_header(raw_pages_by_id[sorted_pids[scan_i]][2])[2]
                            & FLAG_PAGE_CONTINUATION
                        ):
                            raise WALCorruptionError(
                                f"Corrupted historical multi-page record at page {pid} (lsn={rec_lsn})"
                            )
                        torn_found = True
                        tail_truncated = True
                        self.recovered_truncated_records += 1
                        break
                    if _crc32(raw[pos : pos + 20] + full_payload) != rec_crc:
                        if scan_i < len(sorted_pids):
                            raise WALCorruptionError(
                                f"CRC mismatch on historical multi-page record at page {pid} (lsn={rec_lsn})"
                            )
                        torn_found = True
                        tail_truncated = True
                        self.recovered_truncated_records += 1
                        break

                    # Valid multi-page span!
                    span_pages = 1 + len(cont_entries)
                    head_used = pos + REC_HEADER_SIZE + chunk0_len
                    head_hdr, head_crc = _pack_page_header(
                        flags=FLAG_PAGE_SEALED,
                        page_id=pid,
                        first_lsn=rec_lsn,
                        used_bytes=head_used,
                        body_bytes=raw[PAGE_HEADER_SIZE:head_used],
                    )
                    rebuilt[pid] = PageTableEntry(
                        page_id=pid,
                        segment_id=seg_id,
                        file_offset=off,
                        page_size=self.page_size,
                        first_lsn=rec_lsn,
                        last_lsn=rec_lsn,
                        record_count=1,
                        used_bytes=head_used,
                        state="ARCHIVED" if pid in archived_ids else "SEALED",
                        checksum=head_crc,
                        span_pages=span_pages,
                        is_continuation=False,
                    )
                    for cpid, cseg, coff, cend, ccrc_val in cont_entries:
                        rebuilt[cpid] = PageTableEntry(
                            page_id=cpid,
                            segment_id=cseg,
                            file_offset=coff,
                            page_size=self.page_size,
                            first_lsn=rec_lsn,
                            last_lsn=rec_lsn,
                            record_count=0,
                            used_bytes=cend,
                            state="ARCHIVED" if cpid in archived_ids else "SEALED",
                            checksum=ccrc_val,
                            span_pages=0,
                            is_continuation=True,
                        )
                        last_valid_pid = cpid
                        last_valid_seg = cseg
                        last_valid_slot = coff // self.page_size
                    if not cont_entries:
                        last_valid_pid = pid
                        last_valid_seg = seg_id
                        last_valid_slot = off // self.page_size
                    max_lsn_seen = max(max_lsn_seen, rec_lsn)
                    idx = scan_i
                    multi_span_handled = True
                    break
                else:
                    if is_sealed and not is_tail_page:
                        raise WALCorruptionError(
                            f"Unknown record type {rec_type} in sealed page {pid}"
                        )
                    torn_found = True
                    self.recovered_truncated_records += 1
                    break

            if multi_span_handled:
                continue

            if tail_truncated:
                break

            if torn_found:
                # Truncate & zero-pad page tail back to last valid record boundary
                repaired = bytearray(self.page_size)
                repaired[PAGE_HEADER_SIZE:valid_end] = raw[PAGE_HEADER_SIZE:valid_end]
                new_flags = FLAG_PAGE_SEALED if (is_sealed and rec_count > 0) else 0
                hdr, new_crc = _pack_page_header(
                    flags=new_flags,
                    page_id=pid,
                    first_lsn=page_first_lsn,
                    used_bytes=valid_end,
                    body_bytes=repaired[PAGE_HEADER_SIZE:valid_end],
                )
                repaired[:PAGE_HEADER_SIZE] = hdr
                self._backend.write_page(seg_id, off, bytes(repaired), fsync=True)
                raw = bytes(repaired)
                used_bytes = valid_end
                page_crc = new_crc
                if rec_count == 0:
                    tail_truncated = True
                    break

            if rec_count == 0:
                idx += 1
                continue

            # Only the final non-sealed page remains ACTIVE
            is_last_page = idx == len(sorted_pids) - 1
            page_state: Literal["ACTIVE", "SEALED", "ARCHIVED"]
            if pid in archived_ids:
                page_state = "ARCHIVED"
            elif is_sealed or not is_last_page:
                page_state = "SEALED"
                if not is_sealed:
                    repaired = bytearray(raw)
                    hdr, page_crc = _pack_page_header(
                        flags=FLAG_PAGE_SEALED,
                        page_id=pid,
                        first_lsn=page_first_lsn,
                        used_bytes=valid_end,
                        body_bytes=repaired[PAGE_HEADER_SIZE:valid_end],
                    )
                    repaired[:PAGE_HEADER_SIZE] = hdr
                    self._backend.write_page(seg_id, off, bytes(repaired), fsync=True)
            else:
                page_state = "ACTIVE"
                self._active_page_id = pid
                self._active_buf = bytearray(raw)

            rebuilt[pid] = PageTableEntry(
                page_id=pid,
                segment_id=seg_id,
                file_offset=off,
                page_size=self.page_size,
                first_lsn=page_first_lsn,
                last_lsn=page_last_lsn,
                record_count=rec_count,
                used_bytes=valid_end,
                state=page_state,
                checksum=page_crc,
                span_pages=1,
                is_continuation=False,
            )
            max_lsn_seen = max(max_lsn_seen, page_last_lsn)
            last_valid_pid = pid
            last_valid_seg = seg_id
            last_valid_slot = off // self.page_size
            idx += 1

        # Physically truncate/remove any zombie tail pages past last_valid_pid so they never resurface
        if tail_truncated:
            if last_valid_pid is None:
                for s_id in seg_ids:
                    self._backend.remove_segment(s_id)
            else:
                self._backend.truncate_segment(
                    last_valid_seg, (last_valid_slot + 1) * self.page_size
                )
                for s_id in seg_ids:
                    if s_id > last_valid_seg:
                        self._backend.remove_segment(s_id)

        self._pages = rebuilt
        self._rebuild_lsn_index()
        self._next_lsn = max_lsn_seen + 1
        if last_valid_pid is not None:
            self._next_page_id = last_valid_pid + 1
            self._current_segment_id = last_valid_seg
            self._pages_in_current_segment = last_valid_slot + 1
        else:
            self._next_page_id = 0
            self._current_segment_id = 1
            self._pages_in_current_segment = 0

        self._pages = rebuilt
        self._rebuild_lsn_index()
        self._next_lsn = max_lsn_seen + 1
        if last_valid_pid is not None:
            self._next_page_id = last_valid_pid + 1
            self._current_segment_id = last_valid_seg
            self._pages_in_current_segment = last_valid_slot + 1
        self._backend.save_page_table_index(self.page_table_entries())

    def _allocate_page_slot(self) -> tuple[int, int, int]:
        if self._pages_in_current_segment >= self.max_pages_per_segment:
            self._current_segment_id += 1
            self._pages_in_current_segment = 0
        page_id = self._next_page_id
        self._next_page_id += 1
        seg_id = self._current_segment_id
        file_offset = self._pages_in_current_segment * self.page_size
        self._pages_in_current_segment += 1
        return page_id, seg_id, file_offset

    def _seal_active_page(self, *, fsync: bool = True) -> None:
        if self._active_page_id is None or self._active_buf is None:
            return
        entry = self._pages[self._active_page_id]
        hdr, crc = _pack_page_header(
            flags=FLAG_PAGE_SEALED,
            page_id=entry.page_id,
            first_lsn=entry.first_lsn,
            used_bytes=entry.used_bytes,
            body_bytes=self._active_buf[PAGE_HEADER_SIZE : entry.used_bytes],
        )
        self._active_buf[:PAGE_HEADER_SIZE] = hdr
        self._backend.write_page(
            entry.segment_id, entry.file_offset, bytes(self._active_buf), fsync=fsync
        )
        entry.state = "SEALED"
        entry.checksum = crc
        self._active_page_id = None
        self._active_buf = None
        self._backend.save_page_table_index(self.page_table_entries())

    def append(self, envelope: EventEnvelope, *, force_fsync: bool | None = None) -> AppendResult:
        """Append an EventEnvelope to the WAL, assigning a monotonic LSN."""
        with self._lock:
            if self._closed:
                raise WALReadError("Cannot append to closed WAL")

            lsn = self._next_lsn
            assigned = envelope.model_copy(update={"wal_lsn": lsn})
            payload = assigned.model_dump_json().encode("utf-8")
            should_fsync = assigned.is_landmark if force_fsync is None else force_fsync
            rec_flags = FLAG_REC_LANDMARK if assigned.is_landmark else 0

            max_single_payload = self.page_size - PAGE_HEADER_SIZE - REC_HEADER_SIZE
            if len(payload) > max_single_payload:
                result = self._append_multi_page(assigned, payload, rec_flags, fsync=should_fsync)
            else:
                result = self._append_single_page(assigned, payload, rec_flags, fsync=should_fsync)

            self._next_lsn = lsn + 1
            return result

    def _append_single_page(
        self,
        envelope: EventEnvelope,
        payload: bytes,
        rec_flags: int,
        *,
        fsync: bool,
    ) -> AppendResult:
        rec_size = REC_HEADER_SIZE + len(payload)

        # Roll over active page if it cannot hold this record
        if self._active_page_id is not None:
            cur_entry = self._pages[self._active_page_id]
            if cur_entry.used_bytes + rec_size > self.page_size:
                self._seal_active_page(fsync=True)

        if self._active_page_id is None:
            page_id, seg_id, file_offset = self._allocate_page_slot()
            self._active_page_id = page_id
            self._active_buf = bytearray(self.page_size)
            entry = PageTableEntry(
                page_id=page_id,
                segment_id=seg_id,
                file_offset=file_offset,
                page_size=self.page_size,
                first_lsn=envelope.wal_lsn or 0,
                last_lsn=envelope.wal_lsn or 0,
                record_count=0,
                used_bytes=PAGE_HEADER_SIZE,
                state="ACTIVE",
                checksum=0,
                span_pages=1,
                is_continuation=False,
            )
            self._pages[page_id] = entry
            self._head_pages.append(entry)
            self._head_first_lsns.append(entry.first_lsn)
        else:
            entry = self._pages[self._active_page_id]

        assert self._active_buf is not None
        byte_offset = entry.used_bytes
        rec_hdr = _pack_record_header(
            lsn=envelope.wal_lsn or 0,
            payload_len=len(payload),
            rec_type=REC_TYPE_EVENT,
            flags=rec_flags,
            crc_data=payload,
        )
        self._active_buf[byte_offset : byte_offset + REC_HEADER_SIZE] = rec_hdr
        self._active_buf[
            byte_offset + REC_HEADER_SIZE : byte_offset + rec_size
        ] = payload

        entry.used_bytes += rec_size
        entry.record_count += 1
        entry.last_lsn = envelope.wal_lsn or 0

        page_hdr, page_crc = _pack_page_header(
            flags=0,
            page_id=entry.page_id,
            first_lsn=entry.first_lsn,
            used_bytes=entry.used_bytes,
            body_bytes=self._active_buf[PAGE_HEADER_SIZE : entry.used_bytes],
        )
        self._active_buf[:PAGE_HEADER_SIZE] = page_hdr
        entry.checksum = page_crc

        self._backend.write_page(
            entry.segment_id, entry.file_offset, bytes(self._active_buf), fsync=fsync
        )
        if fsync:
            self._backend.save_page_table_index(self.page_table_entries())

        return AppendResult(
            lsn=envelope.wal_lsn or 0,
            page_id=entry.page_id,
            byte_offset=byte_offset,
            envelope=envelope,
        )

    def _append_multi_page(
        self,
        envelope: EventEnvelope,
        payload: bytes,
        rec_flags: int,
        *,
        fsync: bool,
    ) -> AppendResult:
        # Seal active page first so multi-page record starts cleanly at offset 32
        if self._active_page_id is not None:
            self._seal_active_page(fsync=True)

        chunk_cap = self.page_size - PAGE_HEADER_SIZE - REC_HEADER_SIZE
        chunks = [payload[i : i + chunk_cap] for i in range(0, len(payload), chunk_cap)]
        span_pages = len(chunks)
        lsn = envelope.wal_lsn or 0

        head_page_id = -1
        for i, chunk in enumerate(chunks):
            page_id, seg_id, file_offset = self._allocate_page_slot()
            buf = bytearray(self.page_size)
            if i == 0:
                head_page_id = page_id
                rec_hdr = _pack_record_header(
                    lsn=lsn,
                    payload_len=len(payload),  # Full payload length + full payload CRC
                    rec_type=REC_TYPE_MULTI_HEAD,
                    flags=rec_flags | FLAG_REC_MULTI_SPAN,
                    crc_data=payload,
                )
                page_flags = FLAG_PAGE_SEALED
            else:
                rec_hdr = _pack_record_header(
                    lsn=lsn,
                    payload_len=len(chunk),
                    rec_type=REC_TYPE_CONTINUATION,
                    flags=rec_flags | FLAG_REC_MULTI_SPAN,
                    crc_data=chunk,
                )
                page_flags = FLAG_PAGE_SEALED | FLAG_PAGE_CONTINUATION

            used = PAGE_HEADER_SIZE + REC_HEADER_SIZE + len(chunk)
            buf[PAGE_HEADER_SIZE : PAGE_HEADER_SIZE + REC_HEADER_SIZE] = rec_hdr
            buf[PAGE_HEADER_SIZE + REC_HEADER_SIZE : used] = chunk
            page_hdr, page_crc = _pack_page_header(
                flags=page_flags,
                page_id=page_id,
                first_lsn=lsn,
                used_bytes=used,
                body_bytes=buf[PAGE_HEADER_SIZE:used],
            )
            buf[:PAGE_HEADER_SIZE] = page_hdr
            # Only fsync on the final chunk page (makes partial multi-page crash atomic on recovery)
            self._backend.write_page(
                seg_id, file_offset, bytes(buf), fsync=(fsync and i == span_pages - 1)
            )
            entry = PageTableEntry(
                page_id=page_id,
                segment_id=seg_id,
                file_offset=file_offset,
                page_size=self.page_size,
                first_lsn=lsn,
                last_lsn=lsn,
                record_count=1 if i == 0 else 0,
                used_bytes=used,
                state="SEALED",
                checksum=page_crc,
                span_pages=span_pages if i == 0 else 0,
                is_continuation=(i > 0),
            )
            self._pages[page_id] = entry
            if i == 0:
                self._head_pages.append(entry)
                self._head_first_lsns.append(lsn)

        self._backend.save_page_table_index(self.page_table_entries())
        return AppendResult(
            lsn=lsn,
            page_id=head_page_id,
            byte_offset=PAGE_HEADER_SIZE,
            envelope=envelope,
        )

    def _read_records_in_head_page(self, entry: PageTableEntry) -> list[EventEnvelope]:
        raw = self._backend.read_page(entry.segment_id, entry.file_offset, entry.page_size)
        if len(raw) < PAGE_HEADER_SIZE or raw[:4] != PAGE_MAGIC:
            raise WALCorruptionError(f"Corrupt or missing WAL page {entry.page_id}")

        results: list[EventEnvelope] = []
        pos = PAGE_HEADER_SIZE
        limit = min(entry.used_bytes, len(raw))

        while pos + REC_HEADER_SIZE <= limit:
            magic, lsn, payload_len, rec_type, _flags, rec_crc = struct.unpack(
                REC_HEADER_FMT, raw[pos : pos + REC_HEADER_SIZE]
            )
            if magic != REC_MAGIC:
                raise WALCorruptionError(
                    f"Bad record magic on page {entry.page_id} at offset {pos}"
                )
            if rec_type == REC_TYPE_EVENT:
                rec_end = pos + REC_HEADER_SIZE + payload_len
                payload = raw[pos + REC_HEADER_SIZE : rec_end]
                if _crc32(raw[pos : pos + 20] + payload) != rec_crc:
                    raise WALCorruptionError(f"CRC mismatch on LSN {lsn} (page {entry.page_id})")
                results.append(EventEnvelope.model_validate_json(payload))
                pos = rec_end
            elif rec_type == REC_TYPE_MULTI_HEAD:
                chunk0_len = limit - (pos + REC_HEADER_SIZE)
                chunks = [raw[pos + REC_HEADER_SIZE : limit]]
                for offset_idx in range(1, entry.span_pages):
                    centry = self._pages.get(entry.page_id + offset_idx)
                    if centry is None:
                        raise WALCorruptionError(
                            f"Missing continuation page {entry.page_id + offset_idx} for LSN {lsn}"
                        )
                    craw = self._backend.read_page(
                        centry.segment_id, centry.file_offset, centry.page_size
                    )
                    _, clsn, clen, ctype, _, ccrc = struct.unpack(
                        REC_HEADER_FMT,
                        craw[PAGE_HEADER_SIZE : PAGE_HEADER_SIZE + REC_HEADER_SIZE],
                    )
                    if ctype != REC_TYPE_CONTINUATION or clsn != lsn:
                        raise WALCorruptionError(
                            f"Invalid continuation frame on page {centry.page_id}"
                        )
                    cpayload = craw[
                        PAGE_HEADER_SIZE + REC_HEADER_SIZE : PAGE_HEADER_SIZE + REC_HEADER_SIZE + clen
                    ]
                    if _crc32(craw[PAGE_HEADER_SIZE : PAGE_HEADER_SIZE + 20] + cpayload) != ccrc:
                        raise WALCorruptionError(
                            f"CRC mismatch on continuation page {centry.page_id}"
                        )
                    chunks.append(cpayload)
                full_payload = b"".join(chunks)
                if len(full_payload) != payload_len or _crc32(raw[pos : pos + 20] + full_payload) != rec_crc:
                    raise WALCorruptionError(f"Multi-page CRC/length mismatch for LSN {lsn}")
                results.append(EventEnvelope.model_validate_json(full_payload))
                break
            else:
                raise WALCorruptionError(f"Unexpected record type {rec_type} on page {entry.page_id}")

        return results

    def get_by_lsn(self, lsn: int) -> EventEnvelope | None:
        """O(log P) binary-search lookup in the Page Table followed by a single page read."""
        with self._lock:
            if lsn <= 0 or not self._head_first_lsns:
                return None
            idx = bisect.bisect_right(self._head_first_lsns, lsn) - 1
            if idx < 0:
                return None
            entry = self._head_pages[idx]
            if lsn > entry.last_lsn:
                return None
            for env in self._read_records_in_head_page(entry):
                if env.wal_lsn == lsn:
                    return env
            return None

    def iter_from_lsn(self, start_lsn: int = 1) -> Iterator[EventEnvelope]:
        """Iterate records starting directly at the page containing `start_lsn`."""
        with self._lock:
            if not self._head_first_lsns:
                return
            start_idx = max(0, bisect.bisect_right(self._head_first_lsns, start_lsn) - 1)
            entries_snapshot = list(self._head_pages[start_idx:])

        for entry in entries_snapshot:
            if entry.last_lsn < start_lsn:
                continue
            with self._lock:
                records = self._read_records_in_head_page(entry)
            for rec in records:
                if (rec.wal_lsn or 0) >= start_lsn:
                    yield rec

    def archive_sealed_pages_before(self, up_to_lsn: int) -> int:
        """Mark sealed pages completely older than `up_to_lsn` as ARCHIVED in the Page Table."""
        with self._lock:
            archived = 0
            for entry in self._pages.values():
                if entry.state == "SEALED" and entry.last_lsn <= up_to_lsn:
                    entry.state = "ARCHIVED"
                    archived += 1
            if archived > 0:
                self._backend.save_page_table_index(self.page_table_entries())
            return archived

    def flush(self) -> None:
        with self._lock:
            if not self._closed:
                self._backend.sync_all()
                self._backend.save_page_table_index(self.page_table_entries())

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._backend.sync_all()
                self._backend.save_page_table_index(self.page_table_entries())
                self._backend.close()
                self._closed = True


class InMemoryPageTableWAL(PageTableWAL):
    """RAM-backed Page-Table WAL for `--in-memory` sessions and tests (zero disk writes)."""

    def __init__(
        self,
        *,
        page_size: int = DEFAULT_PAGE_SIZE,
        max_pages_per_segment: int = DEFAULT_MAX_PAGES_PER_SEGMENT,
    ) -> None:
        super().__init__(
            None,
            page_size=page_size,
            max_pages_per_segment=max_pages_per_segment,
            _backend=_MemorySegmentBackend(),
        )
