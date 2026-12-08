import hashlib
import io
import json
import os
from pathlib import Path
import random
import select
import signal
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from sparse_extent_archive import ArchiveError, Decoder, Limits, encode, extract, pack, verify
from sparse_extent_archive.core import NullSink
from reference import interpret

PYTHON = sys.executable or shutil.which("python3") or "/usr/local/bin/python3"
H = hashlib.sha256
HEADER = bytes.fromhex('53454152434856310100000001000000')
# One directory "a": type 1, body of three bytes, record at 16 spans 40 bytes.
RECORD = bytes.fromhex('0103000000010061')
INDEX = bytes.fromhex('010061010000000010000000000000002800000000000000')
PREFIX = HEADER + RECORD + H(RECORD).digest() + INDEX
GOLDEN = PREFIX + bytes.fromhex('5345414c38000000000000001800000000000000') + H(PREFIX).digest()
ENTRIES = [dict(type='dir', path='a'), dict(type='dir', path='a/b'),
           dict(type='file', path='a/b/f', size=32 << 20, extents=[[7, 3], [1 << 20, 2]]),
           dict(type='link', path='a/b/g', target='a/b/f'),
           dict(type='file', path='a/empty', size=0, extents=[]),
           dict(type='file', path='a/hole', size=1 << 20, extents=[])]


def manifest(entries):
    return io.BytesIO(json.dumps(entries).encode())


def encoded(entries=ENTRIES, payload=b'abcde'):
    output = io.BytesIO()
    encode(manifest(entries), io.BytesIO(payload), output)
    return output.getvalue()


class Short(io.BytesIO):
    def read(self, n):
        return super().read(min(n, 3))


def put(data, position, replacement):
    data[position:position + len(replacement)] = replacement


def reseal(data):
    data[-32:] = H(data[:-52]).digest()
    return bytes(data)


def mutate_file(field_offset, replacement):
    data = bytearray(encoded())
    pos = 16
    for _ in range(2):
        pos += 37 + int.from_bytes(data[pos + 1:pos + 5], 'little')
    end = pos + 5 + int.from_bytes(data[pos + 1:pos + 5], 'little')
    put(data, pos + 5 + 7 + field_offset, replacement)
    put(data, end, H(data[pos:end]).digest())
    return reseal(data)


class Codec(unittest.TestCase):
    def test_golden(self):
        self.assertEqual(encoded([dict(type='dir', path='a')], b''), GOLDEN)
        self.assertEqual(interpret(GOLDEN)[0], [('a', 1, 0, 0, [])])
        self.assertEqual(verify(Short(GOLDEN))['entries'], 1)

    def test_chunks_and_reset(self):
        data = encoded()
        entries, digest = interpret(data)
        self.assertEqual(entries[2], ('a/b/f', 2, 1, 32 << 20, [(7, b'abc'), (1 << 20, b'de')]))
        first, second = Decoder(), Decoder()
        rng = random.Random(48131)
        cursor = 0
        for byte in data:
            first.feed(bytes([byte]))
            n = rng.randint(1, 19)
            second.feed(data[cursor:cursor + n])
            cursor += n
        self.assertEqual(first.finish(), second.finish())
        first.reset()
        with self.assertRaisesRegex(ArchiveError, 'incorrect'):
            first.feed(b'bad!' + data[4:])
        with self.assertRaisesRegex(ArchiveError, 'reset'):
            first.feed(data)
        first.reset()
        first.feed(data[:-1])
        with self.assertRaisesRegex(ArchiveError, 'EOF'):
            first.finish()
        first.reset()
        first.feed(data)
        self.assertEqual(first.finish()['sha256'], digest)

    def test_tentative_sink_and_deadline(self):
        events = []

        class Sink(NullSink):
            def verified_file(self):
                events.append('tentative')

            def abort(self):
                events.append('abort')

        with self.assertRaises(ArchiveError):
            Decoder(Limits(archive=15), sink_factory=Sink)
        self.assertEqual(events, ['abort'])
        events.clear()
        decoder = Decoder(sink_factory=Sink)
        decoder.feed(encoded())
        self.assertEqual(events, ['tentative'] * 3)
        with self.assertRaises(ArchiveError):
            decoder.feed(b'x')
        self.assertEqual(events[-1], 'abort')
        decoder.reset()
        decoder.feed(GOLDEN[:17])
        with patch('sparse_extent_archive.core.time.monotonic', return_value=decoder.deadline + 1):
            with self.assertRaises(ArchiveError) as caught:
                decoder.feed(GOLDEN[17:])
        self.assertEqual(caught.exception.category, 'deadline')
        self.assertEqual(decoder.state, 'failed')

    def test_corruption_and_bounds(self):
        data = encoded()
        index_position = int.from_bytes(data[-48:-40], 'little')
        index = bytearray(data)
        index[index_position + 8] ^= 1
        cases = [(b'bad!' + data[4:], 'magic'), (data + b'x', 'trailing'),
                 (data[:-1], 'truncated'), (data[:25] + bytes([data[25] ^ 1]) + data[26:], 'checksum'),
                 (reseal(index), 'index'), (mutate_file(16, (1 << 63).to_bytes(8, 'little')), 'extent'),
                 (mutate_file(35, (8).to_bytes(8, 'little')), 'extent'),
                 (mutate_file(4, (1 << 32).to_bytes(8, 'little')), 'budget')]
        for value, expected in cases:
            with self.subTest(expected=expected), self.assertRaises(ArchiveError) as caught:
                verify(io.BytesIO(value))
            self.assertEqual(caught.exception.category, expected)
        for end in range(len(GOLDEN)):
            with self.assertRaises(ArchiveError):
                verify(io.BytesIO(GOLDEN[:end]))
        for limits in (Limits(entries=2), Limits(depth=2), Limits(logical=1), Limits(payload=4),
                       Limits(extents=1), Limits(path_bytes=2), Limits(metadata=100), Limits(archive=30)):
            with self.assertRaises(ArchiveError):
                verify(io.BytesIO(data), limits)
        with self.assertRaises(ArchiveError):
            verify(io.BytesIO(data), deadline=time.monotonic() - 1)

    def test_manifest(self):
        for entries in ([dict(type='dir', path='../a')], [dict(type='dir', path='a/b')],
                        [dict(type='dir', path='a')] * 2,
                        [dict(type='file', path='a', size=0, extents=[]), dict(type='dir', path='a/b')],
                        [dict(type='link', path='a', target='a')],
                        [dict(type='dir', path='a'), dict(type='link', path='b', target='a')],
                        ENTRIES + [dict(type='link', path='z', target='a/b/g')]):
            with self.assertRaises(ArchiveError):
                encoded(entries, b'')
        for value in (b'[' * 10000, b'[{"type":"dir","path":"a","path":"b"}]'):
            with self.assertRaises(ArchiveError):
                encode(io.BytesIO(value), io.BytesIO(), io.BytesIO())
        for payload in (b'abcd', b'abcdef'):
            with self.assertRaises(ArchiveError):
                encoded(ENTRIES, payload)
        data = encoded([dict(type='dir', path='a'), dict(type='dir', path='a/b')], b'')
        second = bytearray(data)
        second[63] = ord('z')
        with self.assertRaises(ArchiveError) as caught:
            verify(io.BytesIO(second))
        self.assertEqual(caught.exception.category, 'path')
        link = bytearray(data)
        link[56] = 3
        link[57:61] = (9).to_bytes(4, 'little')
        link[66:70] = (1).to_bytes(4, 'little')
        with self.assertRaises(ArchiveError) as caught:
            verify(io.BytesIO(link))
        self.assertEqual(caught.exception.category, 'identity')

    def test_short_reads_and_writes(self):
        class ShortWriter(io.BytesIO):
            def write(self, value):
                return super().write(value[:2])
        writer = ShortWriter()
        encode(Short(manifest(ENTRIES).getvalue()), Short(b'abcde'), writer, Limits(window=1))
        self.assertEqual(writer.getvalue(), encoded())


class Publication(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.archive = self.root / 'volume'
        self.tree = self.root / 'output'
        self.manifest = self.root / 'manifest'
        self.manifest.write_bytes(manifest(ENTRIES).getvalue())
        self.pack_args = ['pack', '--manifest', str(self.manifest), '--payload', '-', '--output', str(self.archive)]
        self.extract_args = ['extract', '-', '--output', str(self.tree)]

    def cli(self, args, data, **options):
        result = subprocess.run([PYTHON, '-B', '-m', 'sparse_extent_archive', *args],
                                input=data, capture_output=True, timeout=10, **options)
        print(f'CLI {args[0]} rc={result.returncode} stdout={result.stdout!r} stderr={result.stderr!r}')
        return result

    def inspect_tree(self):
        f = self.tree / 'a/b/f'
        g = self.tree / 'a/b/g'
        self.assertTrue(os.path.samestat(f.stat(), g.stat()))
        self.assertEqual(f.stat().st_size, 32 << 20)
        self.assertLess(f.stat().st_blocks * 512, f.stat().st_size)
        with f.open('rb') as stream:
            self.assertEqual(stream.read(10), b'\0' * 7 + b'abc')
            stream.seek(1 << 20)
            self.assertEqual(stream.read(3), b'de\0')
            stream.seek(-1, 2)
            self.assertEqual(stream.read(), b'\0')
        self.assertEqual((self.tree / 'a/empty').stat().st_size, 0)
        self.assertEqual((self.tree / 'a/hole').stat().st_size, 1 << 20)
        self.assertEqual((self.tree / 'a/hole').stat().st_blocks, 0)

    def test_extract_and_existing_target(self):
        with self.assertRaises(ArchiveError):
            extract(Short(encoded()[:-1]), self.tree)
        self.assertFalse(self.tree.exists())
        self.tree.mkdir()
        self.assertNotEqual(self.cli(self.extract_args, encoded()).returncode, 0)
        self.assertEqual(list(self.tree.iterdir()), [])
        self.tree.rmdir()
        self.assertEqual(self.cli(self.extract_args, encoded()).returncode, 0)
        self.inspect_tree()
        self.assertNotEqual(self.cli(self.extract_args, encoded()).returncode, 0)
        self.inspect_tree()

    def kill_before_publish(self, args, data):
        ready, ready_out = os.pipe()
        release_in, release = os.pipe()
        payload = self.root / 'stdin-bytes'
        payload.write_bytes(data)
        env = dict(os.environ, SEA_TEST_BARRIER=f'{ready_out},{release_in}')
        with payload.open('rb') as stream, subprocess.Popen(
            [PYTHON, '-B', '-m', 'sparse_extent_archive', *args], stdin=stream,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, pass_fds=(ready_out, release_in)
        ) as child:
            os.close(ready_out)
            os.close(release_in)
            try:
                self.assertTrue(select.select([ready], [], [], 10)[0])
                self.assertEqual(os.read(ready, 1), b'R')
                contender = self.cli(args, data)
                self.assertNotEqual(contender.returncode, 0)
                self.assertIn(b'busy', contender.stderr)
            finally:
                child.kill()
                stdout, stderr = child.communicate(timeout=10)
                os.close(ready)
                os.close(release)
            print(f'killed CLI {args[0]} pid={child.pid} rc={child.returncode} stdout={stdout!r} stderr={stderr!r}')
            self.assertEqual(child.returncode, -signal.SIGKILL)

    def test_real_sigkill_and_restart(self):
        self.archive.write_bytes(GOLDEN)
        self.kill_before_publish(self.pack_args, b'abcde')
        self.assertEqual(self.archive.read_bytes(), GOLDEN)
        self.assertEqual(self.cli(self.pack_args, b'abcde').returncode, 0)
        self.assertEqual(self.archive.read_bytes(), encoded())
        self.kill_before_publish(self.extract_args, self.archive.read_bytes())
        self.assertFalse(self.tree.exists())
        self.assertEqual(self.cli(self.extract_args, self.archive.read_bytes()).returncode, 0)
        self.inspect_tree()
        self.assertEqual(list(self.root.glob('.sea-v1-*')), [])

    def test_blocked_eof_deadline(self):
        command = [PYTHON, '-B', '-m', 'sparse_extent_archive', 'verify', '-', '--max-seconds', '1']
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
            child.stdin.write(GOLDEN)
            child.stdin.flush()
            try:
                self.assertEqual(child.wait(timeout=5), -signal.SIGKILL)
                err = child.stderr.read()
                print(f'blocked EOF rc={child.returncode} stderr={err!r}')
                self.assertIn(b'deadline', err)
            finally:
                if child.poll() is None:
                    child.kill()

    def test_parent_sync_uncertain(self):
        with patch('sparse_extent_archive.publish.os.fsync', side_effect=[None, OSError('sync failure')]):
            with self.assertRaises(ArchiveError) as error:
                pack(manifest(ENTRIES), io.BytesIO(b'abcde'), self.archive)
        self.assertEqual(error.exception.category, 'commit_uncertain')
        self.assertEqual(self.archive.read_bytes(), encoded())
