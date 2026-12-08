#!/usr/bin/env python3
"""Build, test and measure SEA v1 with standard-library tools and local files."""
import argparse
import hashlib
import json
import importlib.util
import math
import os
from pathlib import Path
import platform
import random
import select
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(1, str(ROOT / 'tests'))
import sparse_extent_archive as sea
from reference import interpret

SEED = 48131
WORKERS = 2
VOLUMES = 8
REPETITIONS = 3
WARMUP = 1
EXTENT_SIZE = 16 << 10
PYTHON = sys.executable or shutil.which('python3') or '/usr/local/bin/python3'
TEST_COMMAND = [PYTHON, '-B', '-m', 'unittest', 'discover', '-s', 'tests', '-v']
BUILD_COMMAND = [PYTHON, '-B', '-c',
                 'import sys, py_compile; py_compile.compile(sys.argv[1], sys.argv[2], doraise=True)']


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def canonical(entries):
    return json.dumps(entries, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')


def fixtures(root):
    root.mkdir()
    digests = []
    combined = hashlib.sha256()
    for worker in range(WORKERS):
        for volume in range(VOLUMES):
            directory = root / f'{worker}-{volume}'
            directory.mkdir()
            rng = random.Random(SEED + worker * VOLUMES + volume)
            entries = [dict(type='dir', path='d'), dict(type='dir', path='d/sub')]
            wide = volume % 2 == 1
            stride = (8 << 20) if wide else EXTENT_SIZE + 13
            size = (32 << 20) if wide else stride * 4
            for index in range(16):
                entries.append(dict(type='file', path=f'd/sub/f{index:02}', size=size,
                                    extents=[[5 + stride * j, EXTENT_SIZE] for j in range(4)]))
            for index in range(4):
                entries.append(dict(type='link', path=f'd/sub/l{index:02}', target=f'd/sub/f{index:02}'))
            manifest = canonical(entries)
            payload = rng.randbytes(16 * 4 * EXTENT_SIZE)
            (directory / 'manifest').write_bytes(manifest)
            (directory / 'payload').write_bytes(payload)
            canonical_input = len(manifest).to_bytes(8, 'little') + manifest + payload
            digests.append(hashlib.sha256(canonical_input).hexdigest())
            combined.update(canonical_input)
    return combined.hexdigest(), digests


class ChunkReader:
    def __init__(self, stream, rng):
        self.stream, self.rng = stream, rng

    def read(self, size):
        return self.stream.read(min(size, self.rng.randint(4096, 65536)))


def worker(work, inputs, number, gate, ready):
    os.write(ready, b'R')
    os.close(ready)
    check(os.read(gate, 1) == b'G', 'start barrier closed')
    os.close(gate)
    summaries = []
    for volume in range(VOLUMES):
        path = work / str(volume)
        path.mkdir()
        fixture = inputs / f'{number}-{volume}'
        rng = random.Random(SEED + number * VOLUMES + volume)
        with (fixture / 'manifest').open('rb') as manifest, (fixture / 'payload').open('rb') as payload:
            packed = sea.pack(manifest, ChunkReader(payload, rng), path / 'volume')
        with (path / 'volume').open('rb') as archive:
            verified = sea.verify(ChunkReader(archive, rng))
        with (path / 'volume').open('rb') as archive:
            extracted = sea.extract(ChunkReader(archive, rng), path / 'tree')
        summaries.append((packed, verified, extracted))
    end = time.monotonic()
    check(all(a == b == c for a, b, c in summaries), 'operation summaries disagree')
    (work / 'completed.json').write_text(json.dumps(dict(end=end, summaries=[a for a, _, _ in summaries])))
    print(json.dumps(dict(worker=number, archives=VOLUMES, pid=os.getpid())), flush=True)


def review_volume(path, fixture, summary):
    entries, digest = interpret((path / 'volume').read_bytes())
    manifest = json.loads((fixture / 'manifest').read_bytes())
    payload = (fixture / 'payload').read_bytes()
    tree = path / 'tree'
    check(summary['sha256'] == digest and len(entries) == len(manifest), 'reference volume mismatch')
    check(sorted(str(entry.relative_to(tree)) for entry in tree.rglob('*')) == [item['path'] for item in manifest],
          'tree listing mismatch')
    position = files = extents = logical = 0
    identities = {}
    for expected, (name, kind, identity, size, segments) in zip(manifest, entries):
        check(name == expected['path'], 'reference path mismatch')
        node = tree / name
        if expected['type'] == 'dir':
            check(kind == 1 and identity == 0 and node.is_dir(), 'directory mismatch')
        elif expected['type'] == 'link':
            original_id, info = identities[expected['target']]
            check(kind == 3 and identity == original_id and os.path.samestat(info, node.stat()), 'link mismatch')
        else:
            files += 1
            logical += size
            info = node.stat()
            check(kind == 2 and identity == files and size == expected['size'] == info.st_size, 'file mismatch')
            check(all(not os.path.samestat(info, previous) for _, previous in identities.values()), 'reused inode')
            identities[name] = (identity, info)
            check(len(segments) == len(expected['extents']), 'extent count mismatch')
            if size == 32 << 20:
                check(info.st_blocks * 512 < size, 'long-hole file is not sparse')
            with node.open('rb') as stream:
                for (offset, length), (actual, block) in zip(expected['extents'], segments):
                    extents += 1
                    check(offset == actual and block == payload[position:position + length], 'reference extent mismatch')
                    stream.seek(offset - 1)
                    check(stream.read(length + 2) == b'\0' + block + b'\0', 'disk extent mismatch')
                    position += length
                stream.seek(-1, 2)
                check(stream.read(1) == b'\0', 'tail hole mismatch')
    check(position == len(payload) and summary == dict(sha256=digest, entries=len(entries), files=files,
          logical_bytes=logical, payload_bytes=position, extents=extents), 'independent counts mismatch')


def reap(pending, statuses, *, blocking):
    for pid in list(pending):
        result, status, usage = os.wait4(pid, 0 if blocking else os.WNOHANG)
        if result:
            check(result == pid, 'wait4 returned unexpected PID')
            rss = usage.ru_maxrss / 1024 if platform.system() == 'Darwin' else usage.ru_maxrss
            statuses[pid] = dict(pid=pid, worker=pending.pop(pid), exit=os.waitstatus_to_exitcode(status), rss_kib=rss)


def run_round(root, inputs, global_end, evidence):
    root.mkdir()
    deadline = min(global_end, time.monotonic() + 120)
    pending, statuses = {}, {}
    gate, gate_out = os.pipe()
    ready, ready_out = os.pipe()
    try:
        for number in range(WORKERS):
            work = root / str(number)
            work.mkdir()
            pid = os.fork()
            if pid == 0:
                os.close(gate_out)
                os.close(ready)
                try:
                    with (work / 'stdout').open('w') as output, (work / 'stderr').open('w') as error:
                        sys.stdout, sys.stderr = output, error
                        try:
                            worker(work, inputs, number, gate, ready_out)
                        except BaseException:
                            traceback.print_exc()
                            sys.stderr.flush()
                            os._exit(1)
                    os._exit(0)
                except BaseException:
                    os._exit(2)
            pending[pid] = number
        os.close(ready_out)
        ready_out = None
        os.close(gate)
        gate = None
        received = b''
        while len(received) < WORKERS:
            timeout = max(0, deadline - time.monotonic())
            check(select.select([ready], [], [], timeout)[0], 'workers failed to reach barrier by deadline')
            block = os.read(ready, WORKERS - len(received))
            check(block and block == b'R' * len(block), 'worker exited before start')
            received += block
        start = time.monotonic()
        os.write(gate_out, b'G' * WORKERS)
        while pending:
            reap(pending, statuses, blocking=False)
            check(all(item['exit'] == 0 for item in statuses.values()), 'workload worker failed')
            if pending:
                check(time.monotonic() < deadline, 'workload round timed out')
                time.sleep(0.005)
    finally:
        for fd in (gate, gate_out, ready, ready_out):
            if fd is not None:
                os.close(fd)
        for pid in pending:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        reap(pending, statuses, blocking=True)
        evidence['workers'] = list(statuses.values())
        for item in evidence['workers']:
            work = root / str(item['worker'])
            for stream in ('stdout', 'stderr'):
                logfile = work / stream
                item[stream] = logfile.read_text(errors='replace') if logfile.exists() else ''
    end = start
    for number in range(WORKERS):
        work = root / str(number)
        completion = json.loads((work / 'completed.json').read_bytes())
        end = max(end, completion['end'])
        for volume, summary in enumerate(completion['summaries']):
            check(time.monotonic() < deadline, 'round review deadline')
            review_volume(work / str(volume), inputs / f'{number}-{volume}', summary)
        check(len(completion['summaries']) == VOLUMES, 'incomplete worker summaries')
    seconds = end - start
    check(seconds > 0 and end <= deadline, 'invalid measured interval')
    evidence.update(seconds=seconds, archives_per_second=WORKERS * VOLUMES / seconds)


def run_command(command, evidence, deadline):
    record = dict(command=command)
    evidence.append(record)
    timeout = deadline - time.monotonic()
    check(timeout > 0, 'global deadline')
    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        child = subprocess.Popen(command, cwd=ROOT, stdout=stdout, stderr=stderr, start_new_session=True)
        try:
            child.wait(timeout=timeout)
        finally:
            if child.poll() is None:
                os.killpg(child.pid, signal.SIGKILL)
                child.wait()
            stdout.seek(0)
            stderr.seek(0)
            record.update(exit=child.returncode, stdout=stdout.read().decode(errors='replace'),
                          stderr=stderr.read().decode(errors='replace'))
    check(record['exit'] == 0, f'command failed: {command}')


def read_environment(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return 'unknown'


def environment():
    return dict(machine=platform.node() or 'unknown', host_platform=os.getenv('BASELINE_HOST_PLATFORM', 'unknown'),
                execution_platform=platform.platform(), architecture=platform.machine(), python=platform.python_version(),
                image=os.getenv('BASELINE_IMAGE', 'unknown'), image_digest=os.getenv('BASELINE_IMAGE_DIGEST', 'unknown'),
                limits=dict(cpu_max=read_environment('/sys/fs/cgroup/cpu.max'),
                            memory_max=read_environment('/sys/fs/cgroup/memory.max'),
                            pids_max=read_environment('/sys/fs/cgroup/pids.max')),
                linux_ipv4_routes=read_environment('/proc/net/route'),
                linux_ipv6_routes=read_environment('/proc/net/ipv6_route'),
                target=dict(machine='MAC-01', host_platform='darwin', architecture='aarch64',
                            python_receipt='3.11.2', measured_here=False))


def global_timeout(_signum, _frame):
    raise TimeoutError('baseline hard deadline exceeded')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--report-dir', type=Path)
    args = parser.parse_args()
    evidence = dict(command=['python3', '-B', *sys.argv], platforms=environment(), commands=[], rounds=[])
    report = None
    deadline = time.monotonic() + 600
    signal.signal(signal.SIGALRM, global_timeout)
    signal.setitimer(signal.ITIMER_REAL, 600)
    try:
        check(__debug__, 'reference interpreter requires enabled assertions')
        check(platform.system() in ('Linux', 'Darwin'), 'unknown ru_maxrss units')
        module_paths = [Path(sys.modules[name].__file__).resolve() for name in
                        ('sparse_extent_archive', 'sparse_extent_archive.core', 'sparse_extent_archive.publish')]
        module_paths.append(Path(importlib.util.find_spec('sparse_extent_archive.__main__').origin).resolve())
        check(all(path.is_relative_to(ROOT) for path in module_paths), 'import came from outside repository')
        evidence['module_paths'] = [str(path) for path in module_paths]
        with tempfile.TemporaryDirectory(prefix='sea-baseline-') as directory:
            root = Path(directory)
            for index, file in enumerate(sorted((ROOT / 'sparse_extent_archive').glob('*.py'))):
                run_command(BUILD_COMMAND + [str(file), str(root / f'{index}.pyc')], evidence['commands'], deadline)
            run_command(TEST_COMMAND, evidence['commands'], deadline)
            inputs = root / 'inputs'
            digest, per_volume = fixtures(inputs)
            for number in range(WARMUP + REPETITIONS):
                round_evidence = dict(number=number, warmup=number < WARMUP)
                evidence['rounds'].append(round_evidence)
                run_round(root / f'round-{number}', inputs, deadline, round_evidence)
            measured = evidence['rounds'][WARMUP:]
            throughput = statistics.median(item['archives_per_second'] for item in measured)
            rss = max(worker_info['rss_kib'] for item in measured for worker_info in item['workers'])
            check(all(math.isfinite(value) and value > 0 for value in (throughput, rss)), 'invalid measurements')
        check(time.monotonic() < deadline, 'global deadline')
        report = dict(kind='systems-baseline-v1',
                      workload=dict(records=WORKERS * VOLUMES, concurrency=WORKERS, warmup=WARMUP,
                                    repetitions=REPETITIONS, seed=SEED, input_sha256=digest,
                                    volume_sha256=per_volume, files_per_volume=16, links_per_volume=4,
                                    extents_per_file=4, extent_bytes=EXTENT_SIZE,
                                    payload_bytes_per_volume=16 * 4 * EXTENT_SIZE,
                                    long_hole_file_bytes=32 << 20),
                      checks=[dict(name=name, passed=True) for name in (
                          'codec build, golden bytes, and reference decoding',
                          'two simultaneous independent workers and independently verified trees',
                          'malformed bytes, resource limits, blocked EOF and destination contention',
                          'SIGKILL before archive and tree publication, preservation and CLI restart')],
                      measurements=[dict(name='throughput', value=throughput, unit='archives/s'),
                                    dict(name='peak_rss', value=rss, unit='KiB')],
                      rss_scope='maximum lifetime ru_maxrss from wait4 over six measured worker PIDs; '
                                'Linux native KiB, Darwin bytes divided by 1024', evidence=evidence)
    except Exception:
        evidence['failure'] = traceback.format_exc()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
    text = json.dumps(report if report is not None else evidence, ensure_ascii=False, allow_nan=False)
    if args.report_dir is not None:
        args.report_dir.mkdir(parents=True, exist_ok=True)
        name = 'report.json' if report is not None else 'failure.json'
        (args.report_dir / name).write_text(text + '\n', encoding='utf-8')
        (args.report_dir / (name + '.sha256')).write_text(hashlib.sha256((text + '\n').encode()).hexdigest() + '\n')
    print(text)
    return 0 if report is not None else 1


if __name__ == '__main__':
    sys.exit(main())
