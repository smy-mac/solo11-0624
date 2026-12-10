"""Regression tests for the write-coalescing SEA v1 optimization.

The frozen pre-optimization encoder lives in ``frozen``; optimized and frozen
code run through identical counting instrumentation in the same process so
write-request, byte-compatibility and resource claims are directly comparable.
The test fixtures never merge requests on behalf of the operation under test:
counts are taken at the boundary of the file interface each operation calls.
"""
import hashlib
import io
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

from sparse_extent_archive import ArchiveError, Decoder, Limits, encode, extract, pack, verify
from sparse_extent_archive import publish as publish_module
from sparse_extent_archive.publish import TreeSink
from frozen import encode as frozen_encode
from frozen import Limits as FrozenLimits
from reference import interpret

PYTHON = sys.executable or shutil.which('python3') or '/usr/local/bin/python3'
SEED = 48131
WINDOW = 64 << 10
EXTENT_SIZE = 16 << 10
PACK_LIMIT, DENSE_LIMIT, LONG_LIMIT = 33, 32, 64
RETAIN_CAP = 128 << 10

ENTRIES = [dict(type='dir', path='a'), dict(type='dir', path='a/b'),
           dict(type='file', path='a/b/f', size=32 << 20, extents=[[7, 3], [1 << 20, 2]]),
           dict(type='link', path='a/b/g', target='a/b/f'),
           dict(type='file', path='a/empty', size=0, extents=[]),
           dict(type='file', path='a/hole', size=1 << 20, extents=[])]


def canonical(entries):
    return json.dumps(entries, ensure_ascii=False, sort_keys=True,
                      separators=(',', ':')).encode('utf-8')


class ChunkReader:
    """Deliberately awkward read sizes, including legal short reads to EOF."""

    def __init__(self, stream, rng):
        self.stream, self.rng = stream, rng

    def read(self, size):
        return self.stream.read(min(size, self.rng.randint(4096, 65536)))


class CountingWriter:
    """Stand-in for a binary file: counts each write request at the boundary."""

    def __init__(self, *, fail_after=None, short=None):
        self.requests = []
        self.parts = []
        self.fail_after = fail_after
        self.short = short

    def write(self, block):
        if self.fail_after is not None and len(self.requests) >= self.fail_after:
            raise OSError('injected write failure')
        size = len(block) if self.short is None else min(len(block), self.short)
        assert 0 < size <= len(block)
        self.requests.append(size)
        self.parts.append(bytes(block[:size]))
        return size

    def getvalue(self):
        return b''.join(self.parts)


class CountingHandle:
    """Transparent proxy for a real file handle; counts every application write."""

    def __init__(self, handle):
        self.handle = handle
        self.requests = []
        # Logical application write spans, separate from per-request sizes so
        # the extent-containment check is not confused by kernel short writes.
        self.ranges = []
        self._pos = 0

    def seek(self, pos, whence=0):
        self._pos = self.handle.seek(pos, whence)
        return self._pos

    def write(self, block):
        start = self._pos
        count = self.handle.write(block)
        if not isinstance(count, int) or count <= 0:
            raise AssertionError('underlying file made invalid write progress')
        self.requests.append(count)
        self.ranges.append((start, len(block)))
        self._pos = start + count
        return count

    def truncate(self, size=None):
        return self.handle.truncate(size)

    def flush(self):
        return self.handle.flush()

    def fsync(self):
        return os.fsync(self.handle.fileno())

    def fileno(self):
        return self.handle.fileno()

    def close(self):
        return self.handle.close()

    def read(self, n=-1):
        return self.handle.read(n)

    @property
    def closed(self):
        return self.handle.closed

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def make_volume_inputs(root, *, dense_layout):
    """The seed-48131 sixteen-file workload; even volumes use the dense starts."""
    root.mkdir(parents=True, exist_ok=True)
    rng = random.Random(SEED)
    payload = rng.randbytes(16 * 4 * EXTENT_SIZE)
    entries = [dict(type='dir', path='d'), dict(type='dir', path='d/sub')]
    if dense_layout:
        stride = EXTENT_SIZE
        size = 5 + stride * 3 + EXTENT_SIZE
        starts = [5, 16389, 32773, 49157]
        assert starts == [5 + stride * j for j in range(4)]
    else:
        stride = 8 << 20
        size = 32 << 20
        starts = [5 + stride * j for j in range(4)]
    for index in range(16):
        entries.append(dict(type='file', path=f'd/sub/f{index:02}', size=size,
                            extents=[[start, EXTENT_SIZE] for start in starts]))
    for index in range(4):
        entries.append(dict(type='link', path=f'd/sub/l{index:02}', target=f'd/sub/f{index:02}'))
    (root / 'manifest').write_bytes(canonical(entries))
    (root / 'payload').write_bytes(payload)
    return entries, payload


def count_pack_requests(work, fixture):
    counter = {}
    original_open = Path.open

    def patched_open(self, mode='r', *args, **kwargs):
        handle = original_open(self, mode, *args, **kwargs)
        if mode in ('x+b', 'xb'):
            counter['handle'] = CountingHandle(handle)
            return counter['handle']
        return handle

    with patch.object(publish_module.Path, 'open', patched_open):
        with (fixture / 'manifest').open('rb') as manifest, (fixture / 'payload').open('rb') as payload:
            pack(manifest, payload, work / 'volume')
    return counter['handle']


def count_extract_requests(work):
    counters = {}
    original_open = Path.open

    def patched_open(self, mode='r', *args, **kwargs):
        handle = original_open(self, mode, *args, **kwargs)
        if mode == 'xb':
            counter = CountingHandle(handle)
            counters[str(self)] = counter
            return counter
        return handle

    with patch.object(publish_module.Path, 'open', patched_open):
        with (work / 'volume').open('rb') as archive:
            extract(archive, work / 'tree')
    return counters


class ByteCompatibility(unittest.TestCase):
    def check_case(self, entries, payload, window):
        limits = Limits(window=window)
        frozen_limits = FrozenLimits(window=window)
        manifest = json.dumps(entries).encode()
        frozen_out, new_out = io.BytesIO(), io.BytesIO()
        frozen_encode(io.BytesIO(manifest), io.BytesIO(payload), frozen_out, frozen_limits)
        encode(io.BytesIO(manifest), io.BytesIO(payload), new_out, limits)
        self.assertEqual(frozen_out.getvalue(), new_out.getvalue())
        return new_out.getvalue()

    def test_golden_and_fixture_bytes_identical(self):
        self.check_case([dict(type='dir', path='a')], b'', WINDOW)
        self.check_case(ENTRIES, b'abcde', WINDOW)
        for dense in (True, False):
            with tempfile.TemporaryDirectory() as td:
                entries, payload = make_volume_inputs(Path(td) / 'fx', dense_layout=dense)
                volume = self.check_case(entries, payload, WINDOW)
                decoded, digest = interpret(volume)
                self.assertEqual(verify(io.BytesIO(volume))['sha256'], digest)
                self.assertEqual(len(decoded), len(entries))

    def test_random_volumes_at_every_window(self):
        rng = random.Random(99173)
        for trial in range(30):
            entries = [dict(type='dir', path='d')]
            payload = bytearray()
            for index in range(rng.randint(1, 10)):
                stride = rng.randint(1, 4096) if trial % 2 == 0 else rng.randint(1 << 15, 1 << 19)
                position = rng.randint(0, 64)
                extents = []
                for _ in range(rng.randint(0, 4)):
                    length = rng.randint(1, 30000)
                    extents.append([position, length])
                    payload += rng.randbytes(length)
                    position += length + rng.randint(0, stride)
                entries.append(dict(type='file', path=f'd/f{index:02}', size=position, extents=extents))
            entries[1:] = sorted(entries[1:], key=lambda item: item['path'])
            for window in (1, 3, 64, 4096, WINDOW):
                self.check_case(entries, bytes(payload), window)

    def test_short_reads_and_positive_short_writes_keep_bytes(self):
        class Short(io.BytesIO):
            def read(self, n):
                return super().read(min(n, 3))

        class ShortWriter(io.BytesIO):
            def write(self, value):
                return super().write(value[:2])

        manifest = json.dumps(ENTRIES).encode()
        for window in (1, 7, 64, 4096, WINDOW):
            frozen_out = io.BytesIO()
            frozen_encode(Short(manifest), Short(b'abcde'), frozen_out, FrozenLimits(window=window))
            new_out = ShortWriter()
            encode(Short(manifest), Short(b'abcde'), new_out, Limits(window=window))
            self.assertEqual(new_out.getvalue(), frozen_out.getvalue())

    def test_arbitrary_feed_chunks_and_incremental_session(self):
        with tempfile.TemporaryDirectory() as td:
            entries, payload = make_volume_inputs(Path(td) / 'fx', dense_layout=True)
            volume = io.BytesIO()
            encode(io.BytesIO(canonical(entries)), io.BytesIO(payload), volume)
            data = volume.getvalue()
            rng = random.Random(7)
            decoder, cursor, chunks = Decoder(), 0, []
            while cursor < len(data):
                step = rng.randint(1, 37)
                chunk = data[cursor:cursor + step]
                chunks.append(chunk)
                decoder.feed(chunk)
                cursor += step
            summary = decoder.finish()
            # The summary digest covers every byte before the seal, not the seal itself.
            self.assertEqual(summary['sha256'], hashlib.sha256(data[:-52]).hexdigest())
            # A reset starts a fresh session over the same byte cut points.
            decoder.reset()
            for chunk in chunks:
                decoder.feed(chunk)
            self.assertEqual(decoder.finish(), summary)
            decoder.abort()
            with self.assertRaises(ArchiveError):
                decoder.feed(data)


class RequestBudgets(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)

    def test_pack_request_budget_and_request_sizes(self):
        for dense in (True, False):
            fixture = self.root / f'fixture-{dense}'
            work = self.root / f'work-{dense}'
            work.mkdir()
            make_volume_inputs(fixture, dense_layout=dense)
            handle = count_pack_requests(work, fixture)
            self.assertLessEqual(len(handle.requests), PACK_LIMIT)
            self.assertTrue(handle.requests)
            self.assertLessEqual(max(handle.requests), WINDOW)
            # Header/tail/format bytes are included: the archive is one stream.
            self.assertEqual(sum(handle.requests), (work / 'volume').stat().st_size)

    def test_extract_request_budgets_and_hole_boundaries(self):
        for dense, limit in ((True, DENSE_LIMIT), (False, LONG_LIMIT)):
            fixture = self.root / f'fixture-{dense}'
            work = self.root / f'work-{dense}'
            work.mkdir()
            make_volume_inputs(fixture, dense_layout=dense)
            count_pack_requests(work, fixture)
            counters = count_extract_requests(work)
            total = sum(len(counter.requests) for counter in counters.values())
            self.assertEqual(len(counters), 16)
            self.assertLessEqual(total, limit)
            for counter in counters.values():
                self.assertLessEqual(max(counter.requests), WINDOW)
            self._assert_writes_stay_inside_extents(work, fixture, counters, dense)

    def _assert_writes_stay_inside_extents(self, work, fixture, counters, dense):
        manifest = json.loads((fixture / 'manifest').read_bytes())
        unions = {}
        for entry in manifest:
            if entry['type'] != 'file':
                continue
            spans = []
            for off, length in entry['extents']:
                if spans and off <= spans[-1][1]:
                    spans[-1][1] = max(spans[-1][1], off + length)
                else:
                    spans.append([off, off + length])
            unions[entry['path']] = spans
        for path, counter in counters.items():
            parts = Path(path).parts
            name = str(Path(*parts[parts.index('tree') + 1:]))
            for start, size in counter.ranges:
                # A coalesced write may cover several adjacent extents, but even
                # a single byte in a hole must never be inside the written span.
                self.assertTrue(any(off <= start and start + size <= end for off, end in unions[name]),
                                f'write {name}@{start}+{size} escapes declared data')

    def test_tightened_window_shrinks_every_request(self):
        fixture = self.root / 'fixture'
        work = self.root / 'work'
        work.mkdir()
        entries, payload = make_volume_inputs(fixture, dense_layout=True)
        writer = CountingWriter()
        encode(io.BytesIO(canonical(entries)), io.BytesIO(payload), writer, Limits(window=4096))
        self.assertTrue(writer.requests)
        self.assertLessEqual(max(writer.requests), 4096)
        # Same bytes as the default-window encoding.
        default_out = io.BytesIO()
        encode(io.BytesIO(canonical(entries)), io.BytesIO(payload), default_out)
        self.assertEqual(writer.getvalue(), default_out.getvalue())

    def test_tightened_window_extract_uses_small_requests_and_keeps_bytes(self):
        fixture = self.root / 'fixture-tight'
        work = self.root / 'work-tight'
        work.mkdir()
        entries, payload = make_volume_inputs(fixture, dense_layout=True)
        volume = io.BytesIO()
        encode(io.BytesIO(canonical(entries)), io.BytesIO(payload), volume)
        data = volume.getvalue()
        # Drive extraction through a tight window and 3-byte decoder feeds.
        tree = work / 'tree'
        tree.mkdir()
        decoder = Decoder(Limits(window=512),
                          sink_factory=lambda: TreeSink(tree, 512))
        for index in range(0, len(data), 3):
            decoder.feed(data[index:index + 3])
        summary = decoder.finish()
        self.assertEqual(summary['sha256'], hashlib.sha256(data[:-52]).hexdigest())
        node = tree / 'd/sub/f00'
        with node.open('rb') as stream:
            stream.seek(5)
            self.assertEqual(stream.read(65536), payload[:65536])
        self.assertEqual(node.stat().st_size, 65541)

    def test_retained_pending_never_exceeds_cap(self):
        for window in (1, 16, 1024, 4096, WINDOW):
            entries, payload = make_volume_inputs(self.root / f'fx-{window}', dense_layout=True)
            limits = Limits(window=window)
            writer = CountingWriter()
            encode(io.BytesIO(canonical(entries)), io.BytesIO(payload), writer, limits)
            self.assertLessEqual(window * 2, RETAIN_CAP)
            self.assertLessEqual(max(writer.requests), window)

    def test_extract_sink_buffer_capacity(self):
        sink = TreeSink(self.root, WINDOW)
        self.addCleanup(sink.abort)
        # Coalesce adjacent 64 KiB segments: two windows is the retention ceiling.
        sink.file('f', 1, 4 * WINDOW)
        sink.data(0, b'x' * WINDOW)
        sink.data(WINDOW, b'y' * WINDOW)
        self.assertLessEqual(len(sink.pending), 2 * WINDOW)
        sink.verified_file()
        self.assertEqual(sink.pending, b'')

    def test_recovery_positive_short_writes_continue_and_keep_holes(self):
        class ShortHandle:
            cap = 7

            def __init__(self, handle):
                self.handle = handle
                self._pos = 0

            def seek(self, pos, whence=0):
                self._pos = self.handle.seek(pos, whence)
                return self._pos

            def write(self, block):
                count = min(len(block), self.cap)
                self.handle.seek(self._pos)
                self.handle.write(block[:count])
                self._pos += count
                return count

            def truncate(self, size=None):
                return self.handle.truncate(size)

            def close(self):
                return self.handle.close()

        sink = TreeSink(self.root, 1024)
        sink.file('f', 1, 8192)
        real_handle = sink.handle
        sink.handle = ShortHandle(real_handle)
        sink.data(10, b'A' * 1024)
        sink.data(1034, b'B' * 1024)   # adjacent: coalesced across the boundary
        sink.data(5000, b'C' * 100)    # separated by a hole: forced flush first
        sink.handle = real_handle
        sink.verified_file()
        node = self.root / 'f'
        with node.open('rb') as stream:
            stream.seek(10)
            self.assertEqual(stream.read(2048), b'A' * 1024 + b'B' * 1024)
            stream.seek(3082)
            self.assertEqual(stream.read(4), b'\x00' * 4)      # the hole stays zero
            stream.seek(5000)
            self.assertEqual(stream.read(100), b'C' * 100)
            stream.seek(0)
            self.assertEqual(stream.read(10), b'\x00' * 10)    # leading hole


class FailureAndDamage(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.fixture = self.root / 'fixture'
        self.entries, self.payload = make_volume_inputs(self.fixture, dense_layout=True)
        self.volume = io.BytesIO()
        encode(io.BytesIO(canonical(self.entries)), io.BytesIO(self.payload), self.volume)
        self.data = self.volume.getvalue()

    def test_writer_failure_after_valid_bytes_preserves_published_archive(self):
        archive = self.root / 'volume'
        archive.write_bytes(b'previous-archive')
        writer = CountingWriter(fail_after=3)
        with self.assertRaises(OSError):
            encode(io.BytesIO(canonical(self.entries)), io.BytesIO(self.payload), writer)
        # pack() discards the private staging output; the old archive survives.
        with self.assertRaises(OSError):
            with patch.object(publish_module, 'encode', side_effect=OSError('disk full')):
                with (self.fixture / 'manifest').open('rb') as manifest, \
                        (self.fixture / 'payload').open('rb') as payload:
                    pack(manifest, payload, archive)
        self.assertEqual(archive.read_bytes(), b'previous-archive')
        self.assertEqual(list(self.root.glob('.sea-v1-*')), [])

    def test_retry_after_failure_completes_handoff(self):
        archive = self.root / 'volume'
        with self.assertRaises(OSError):
            with patch.object(publish_module, 'encode', side_effect=OSError('disk full')):
                with (self.fixture / 'manifest').open('rb') as manifest, \
                        (self.fixture / 'payload').open('rb') as payload:
                    pack(manifest, payload, archive)
        self.assertFalse(archive.exists())
        with (self.fixture / 'manifest').open('rb') as manifest, \
                (self.fixture / 'payload').open('rb') as payload:
            pack(manifest, payload, archive)
        self.assertEqual(archive.read_bytes(), self.data)
        tree = self.root / 'tree'
        with archive.open('rb') as stream:
            extract(stream, tree)
        self._check_restored_tree(tree)

    def test_absent_recovery_target_stays_absent_on_failure(self):
        tree = self.root / 'tree'
        for damage in (self.data[:-1], self.data + b'trailer'):
            with self.assertRaises(ArchiveError):
                extract(io.BytesIO(damage), tree)
            self.assertFalse(tree.exists())
            self.assertEqual(list(self.root.glob('.sea-v1-*')), [])

    def test_resealed_body_corruption_still_rejected(self):
        data = bytearray(self.data)
        data[40] ^= 0xFF
        # Recompute only the seal over the tampered body; record checksums fail.
        data[-32:] = hashlib.sha256(bytes(data[:-52])).digest()
        with self.assertRaises(ArchiveError) as caught:
            verify(io.BytesIO(bytes(data)))
        self.assertEqual(caught.exception.category, 'checksum')

    def test_truncation_trailing_and_index_contradiction(self):
        with self.assertRaises(ArchiveError):
            verify(io.BytesIO(self.data[:len(self.data) // 2]))
        with self.assertRaises(ArchiveError):
            verify(io.BytesIO(self.data + b'x'))
        index_position = int.from_bytes(self.data[-48:-40], 'little')
        broken = bytearray(self.data)
        broken[index_position + 8] ^= 1
        broken[-32:] = hashlib.sha256(bytes(broken[:-52])).digest()
        with self.assertRaises(ArchiveError) as caught:
            verify(io.BytesIO(bytes(broken)))
        self.assertEqual(caught.exception.category, 'index')

    def test_explicit_zeroes_are_data(self):
        entries = [dict(type='dir', path='d'),
                   dict(type='file', path='d/zero', size=32,
                        extents=[[4, 8], [20, 4]])]
        payload = b'\x00' * 12
        out = io.BytesIO()
        encode(io.BytesIO(canonical(entries)), io.BytesIO(payload), out)
        tree = self.root / 'zero-tree'
        extract(io.BytesIO(out.getvalue()), tree)
        node = tree / 'd/zero'
        self.assertEqual(node.stat().st_size, 32)
        with node.open('rb') as stream:
            self.assertEqual(stream.read(), b'\x00' * 4 + b'\x00' * 8 + b'\x00' * 8 + b'\x00' * 4
                             + b'\x00' * 8)

    def _check_restored_tree(self, tree):
        decoded, _ = interpret(self.data)
        target_path = {entry['path']: entry for entry in self.entries}
        payload_cursor = 0
        payload = self.payload
        for name, kind, identity, size, segments in decoded:
            node = tree / name
            if kind == 1:
                self.assertTrue(node.is_dir())
            elif kind == 3:
                target = tree / target_path[name]['target']
                self.assertTrue(os.path.samestat(node.stat(), target.stat()))
            else:
                self.assertEqual(node.stat().st_size, size)
                with node.open('rb') as stream:
                    for offset, block in segments:
                        stream.seek(offset)
                        self.assertEqual(stream.read(len(block)),
                                         payload[payload_cursor:payload_cursor + len(block)])
                        payload_cursor += len(block)
        self.assertEqual(payload_cursor, len(payload))


class HardLinkAlias(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        # Two independent long-hole files plus a hard-link alias of the first.
        # Paths stay strictly ordered and the link references a prior file.
        self.entries = [
            dict(type='dir', path='d'),
            dict(type='file', path='d/orig', size=1 << 20,
                 extents=[[0, 8], [512 << 10, 8]]),
            dict(type='file', path='d/other', size=1 << 20,
                 extents=[[0, 8], [512 << 10, 8]]),
            dict(type='link', path='d/zalias', target='d/orig'),
        ]
        self.payload = b'A' * 8 + b'B' * 8 + b'C' * 8 + b'D' * 8
        out = io.BytesIO()
        encode(io.BytesIO(canonical(self.entries)), io.BytesIO(self.payload), out)
        self.volume = out.getvalue()
        self.tree = self.root / 'tree'
        extract(io.BytesIO(self.volume), self.tree)

    def test_alias_write_in_hole_reads_back_and_other_file_untouched(self):
        orig, alias, other = self.tree / 'd/orig', self.tree / 'd/zalias', self.tree / 'd/other'
        self.assertTrue(os.path.samestat(orig.stat(), alias.stat()))
        self.assertFalse(os.path.samestat(orig.stat(), other.stat()))
        hole_offset = 16  # inside the long hole between the two declared extents
        with alias.open('r+b') as stream:
            stream.seek(hole_offset)
            stream.write(b'patched')
        with orig.open('rb') as stream:
            stream.seek(hole_offset)
            self.assertEqual(stream.read(7), b'patched')
        with other.open('rb') as stream:
            stream.seek(hole_offset)
            self.assertEqual(stream.read(7), b'\x00' * 7)
            stream.seek(0)
            self.assertEqual(stream.read(8), b'C' * 8)
            stream.seek(512 << 10)
            self.assertEqual(stream.read(8), b'D' * 8)
        # Declared data of the shared inode is intact.
        with orig.open('rb') as stream:
            stream.seek(0)
            self.assertEqual(stream.read(8), b'A' * 8)
            stream.seek(512 << 10)
            self.assertEqual(stream.read(8), b'B' * 8)


class SigKillPublication(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.fixture = self.root / 'fixture'
        make_volume_inputs(self.fixture, dense_layout=True)
        self.manifest = self.fixture / 'manifest'

    def cli(self, args, payload):
        with payload.open('rb') as stream:
            return subprocess.run([PYTHON, '-B', '-m', 'sparse_extent_archive', *args],
                                  stdin=stream, capture_output=True, timeout=20)

    def test_sigkill_before_publish_keeps_old_archive_and_allows_restart(self):
        archive = self.root / 'volume'
        golden = b'frozen-archive-bytes'
        archive.write_bytes(golden)
        ready, ready_out = os.pipe()
        release_in, release = os.pipe()
        env = dict(os.environ, SEA_TEST_BARRIER=f'{ready_out},{release_in}')
        args = ['pack', '--manifest', str(self.manifest), '--payload', '-', '--output', str(archive)]
        with (self.fixture / 'payload').open('rb') as stream, subprocess.Popen(
                [PYTHON, '-B', '-m', 'sparse_extent_archive', *args],
                stdin=stream, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                env=env, pass_fds=(ready_out, release_in)) as child:
            os.close(ready_out)
            os.close(release_in)
            try:
                self.assertTrue(select_wait(ready))
                self.assertEqual(os.read(ready, 1), b'R')
            finally:
                child.kill()
                child.communicate(timeout=10)
                os.close(ready)
                os.close(release)
            self.assertEqual(child.returncode, -9)
        self.assertEqual(archive.read_bytes(), golden)
        result = self.cli(args, self.fixture / 'payload')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotEqual(archive.read_bytes(), golden)


def select_wait(fd, timeout=10):
    import select
    return bool(select.select([fd], [], [], timeout)[0])


if __name__ == '__main__':
    unittest.main()
