"""Command-line entry points with a process watchdog for blocking I/O."""
import argparse
from contextlib import contextmanager, nullcontext
from dataclasses import fields
import json
import os
import select
import signal
import sys
import time

from . import ArchiveError, Limits, extract, pack, verify


@contextmanager
def watchdog(deadline):
    reader, writer = os.pipe()
    parent = os.getpid()
    try:
        child = os.fork()
    except BaseException:
        os.close(reader)
        os.close(writer)
        raise
    if child == 0:
        os.close(writer)
        try:
            ready, _, _ = select.select([reader], [], [], max(0, deadline - time.monotonic()))
            if not ready and os.getppid() == parent:
                os.kill(parent, signal.SIGKILL)
                os.set_blocking(2, False)
                os.write(2, b'deadline: hard I/O deadline exceeded; check destination if publishing\n')
        finally:
            os._exit(0)
    os.close(reader)
    try:
        yield
    finally:
        os.close(writer)
        os.waitpid(child, 0)


def source(name):
    return nullcontext(sys.stdin.buffer.raw) if name == '-' else open(name, 'rb', buffering=0)


def test_barrier(deadline):
    ready_fd, release_fd = map(int, os.environ['SEA_TEST_BARRIER'].split(','))
    os.write(ready_fd, b'R')
    if not select.select([release_fd], [], [], max(0, deadline - time.monotonic()))[0]:
        raise ArchiveError('deadline', 'test barrier timed out')
    if os.read(release_fd, 1) != b'G':
        raise ArchiveError('io', 'test barrier closed')


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest='action', required=True)
    for action in ('pack', 'verify', 'extract'):
        sub = commands.add_parser(action)
        if action == 'pack':
            sub.add_argument('--manifest', required=True)
            sub.add_argument('--payload', required=True)
        else:
            sub.add_argument('input')
        if action != 'verify':
            sub.add_argument('--output', required=True)
        for field in fields(Limits):
            sub.add_argument('--max-' + field.name.replace('_', '-'), type=int, default=field.default)
    args = parser.parse_args()
    try:
        limits = Limits(**{field.name: getattr(args, 'max_' + field.name) for field in fields(Limits)})
        deadline = time.monotonic() + limits.seconds
        barrier = test_barrier if 'SEA_TEST_BARRIER' in os.environ else None
        with watchdog(deadline):
            if args.action == 'pack':
                with open(args.manifest, 'rb') as manifest, source(args.payload) as payload:
                    result = pack(manifest, payload, args.output, limits, deadline=deadline, before_publish=barrier)
            else:
                with source(args.input) as stream:
                    if args.action == 'verify':
                        result = verify(stream, limits, deadline=deadline)
                    else:
                        result = extract(stream, args.output, limits, deadline=deadline, before_publish=barrier)
            print(json.dumps(result), flush=True)
        return 0
    except ArchiveError as exc:
        location = '' if exc.offset is None else f' at byte {exc.offset}'
        print(f'{exc.category}{location}: {exc}', file=sys.stderr)
    except OSError as exc:
        category = 'target' if isinstance(exc, FileExistsError) else 'io'
        print(f'{category}: {exc}', file=sys.stderr)
    except ValueError as exc:
        print(f'argument: {exc}', file=sys.stderr)
    return 1


if __name__ == '__main__':
    sys.exit(main())
