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
    """The root is newly created under a private 0700 directory; no symlinks are made."""
    def __init__(self, root):
        self.root = root
        self.handle = None
        self.files = {}
        self.nodes = []

    def remember(self, path, *, directory=False, identity=None):
        info = path.lstat()
        inode = (info.st_dev, info.st_ino)
        self.nodes.append((path, inode, directory, identity))
        return inode

    def directory(self, name):
        path = self.root / name
        path.mkdir()
        self.remember(path, directory=True)

    def file(self, name, identity, size):
        path = self.root / name
        self.handle = path.open('xb')
        self.handle.truncate(size)
        self.files[identity] = (path, self.remember(path, identity=identity), size)

    def data(self, offset, block):
        self.handle.seek(offset)
        self.handle.write(block)

    def verified_file(self):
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
        sink = TreeSink(root)
        summary = verify(source, limits, sink_factory=lambda: sink, deadline=deadline)
        sink.sync(deadline)
        require(lookup(target) is None, 'target', 'target appeared before publication')
        publish(root, target, parent_fd, deadline, before_publish)
        return summary
