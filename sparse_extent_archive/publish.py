"""Private staging and cooperative, durable publication on local POSIX filesystems."""
from contextlib import contextmanager
import fcntl
import hashlib
import os
from pathlib import Path
import shutil
import stat

from .core import ArchiveError, Limits, deadline_for, encode, require, tick, verify

PREFIX = '.sea-v1-'


def lookup(path):
    try:
        return path.lstat()
    except FileNotFoundError:
        return None


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def staging(output, *, replace):
    target = Path(output).absolute()
    require(target.name and target.name not in ('.', '..') and not target.name.casefold().startswith(PREFIX),
            'target', 'invalid or reserved output name')
    parent = target.parent.resolve(strict=True)
    target = parent / target.name
    # Serialize equivalent names on case-insensitive / normalization-folding filesystems too.
    # A directory lock also avoids creating any permanent lock file.
    fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ArchiveError('busy', 'output parent is locked by a publisher') from exc
        existing = lookup(target)
        require(existing is None or (replace and stat.S_ISREG(existing.st_mode)),
                'target', 'target already exists or is not a regular file')
        key = hashlib.sha256(os.fsencode(target.name)).hexdigest()
        stage = parent / (PREFIX + key)
        old = lookup(stage)
        if old is not None:
            require(stat.S_ISDIR(old.st_mode) and old.st_uid == os.geteuid()
                    and stat.S_IMODE(old.st_mode) == 0o700,
                    'target', 'reserved staging path is not an owned private directory')
            shutil.rmtree(stage)
        stage.mkdir(mode=0o700)
        try:
            yield stage, target, fd
        finally:
            shutil.rmtree(stage)
    finally:
        os.close(fd)


def publish(path, target, parent_fd, deadline, before_publish):
    if before_publish is not None:
        before_publish(deadline)
    tick(deadline)
    os.replace(path, target)
    try:
        os.fsync(parent_fd)
    except OSError as exc:
        raise ArchiveError('commit_uncertain', 'rename succeeded but parent sync failed') from exc


def pack(manifest, payload, output, limits=Limits(), *, deadline=None, before_publish=None):
    deadline = deadline_for(limits, deadline)
    with staging(output, replace=True) as (stage, target, parent_fd):
        path = stage / 'archive'
        with path.open('x+b') as handle:
            encode(manifest, payload, handle, limits, deadline=deadline)
            handle.flush()
            handle.seek(0)
            summary = verify(handle, limits, deadline=deadline)
            tick(deadline)
            os.fsync(handle.fileno())
        publish(path, target, parent_fd, deadline, before_publish)
        return summary


class TreeSink:
    """The root is newly created under a private 0700 directory; no symlinks are made.

    Adjacent declared data is coalesced in one private in-memory buffer (under
    two windows, i.e. less than 128 KiB) and written in requests no larger than
    the window. A logical hole always forces a flush first, so no byte outside
    a declared extent is ever written; explicitly stored zeroes are data and
    pass through like any other byte.
    """

    def __init__(self, root, window=64 << 10):
        self.root = root
        self.window = window
        self.handle = None
        self.files = {}
        self.nodes = []
        self.pending = bytearray()
        self.pending_start = 0
        self.pending_end = 0

    def remember(self, path, *, directory=False, identity=None):
        info = path.lstat()
        inode = (info.st_dev, info.st_ino)
        self.nodes.append((path, inode, directory, identity))
        return inode

    def _flush_pending(self):
        if not self.pending:
            return
        self.handle.seek(self.pending_start)
        position = 0
        total = len(self.pending)
        while position < total:
            limit = min(total - position, self.window)
            count = self.handle.write(self.pending[position:position + limit])
            if type(count) is not int or not 0 < count <= limit:
                raise ArchiveError('io', 'recovery file made invalid write progress')
            position += count
        self.pending.clear()
        self.pending_start = self.pending_end = 0

    def directory(self, name):
        path = self.root / name
        path.mkdir()
        self.remember(path, directory=True)

    def file(self, name, identity, size):
        self._flush_pending()
        path = self.root / name
        self.handle = path.open('xb')
        self.handle.truncate(size)
        self.files[identity] = (path, self.remember(path, identity=identity), size)

    def data(self, offset, block):
        if self.pending:
            if offset != self.pending_end:
                # A hole (or any non-adjacent declared range): flush before
                # seeking, never write the bytes in between.
                self._flush_pending()
        if not self.pending:
            self.pending_start = offset
        self.pending.extend(block)
        self.pending_end = self.pending_start + len(self.pending)
        if len(self.pending) >= self.window:
            self._flush_pending()

    def verified_file(self):
        self._flush_pending()
        self.handle.close()
        self.handle = None

    def link(self, name, identity):
        path = self.root / name
        os.link(self.files[identity][0], path, follow_symlinks=False)
        self.remember(path, identity=identity)

    def abort(self):
        if self.handle is not None:
            self.handle.close()
            self.handle = None
        self.pending.clear()
        self.pending_start = self.pending_end = 0

    def sync(self, deadline):
        for path, inode, directory, identity in reversed(self.nodes):
            tick(deadline)
            info = path.lstat()
            require((info.st_dev, info.st_ino) == inode, 'target', 'staged identity changed')
            if directory:
                require(stat.S_ISDIR(info.st_mode), 'target', 'staged directory changed')
                sync_directory(path)
            else:
                original, expected, size = self.files[identity]
                require(stat.S_ISREG(info.st_mode) and inode == expected and info.st_size == size,
                        'target', 'staged file ownership or size mismatch')
                if path == original:
                    with path.open('rb') as handle:
                        os.fsync(handle.fileno())
        sync_directory(self.root)


def extract(source, output, limits=Limits(), *, deadline=None, before_publish=None):
    deadline = deadline_for(limits, deadline)
    with staging(output, replace=False) as (stage, target, parent_fd):
        root = stage / 'tree'
        root.mkdir()
        sink = TreeSink(root, limits.window)
        summary = verify(source, limits, sink_factory=lambda: sink, deadline=deadline)
        sink.sync(deadline)
        require(lookup(target) is None, 'target', 'target appeared before publication')
        publish(root, target, parent_fd, deadline, before_publish)
        return summary
