"""Streaming SEA v1 encoder and incremental decoder."""
from dataclasses import dataclass, fields
import hashlib
import json
import struct
import time

HEADER = struct.Struct('<8sHHI')
RECORD = struct.Struct('<BI')
FILE = struct.Struct('<IQI')
EXTENT = struct.Struct('<QQ')
INDEX = struct.Struct('<BIQQ')
SEAL = struct.Struct('<4sQQ32s')
U16 = struct.Struct('<H')
U32 = struct.Struct('<I')
MAGIC = b'SEARCHV1'
DIR, REG, LINK = 1, 2, 3
# Coalescing keeps at most two window-sized pieces of pending output and never
# issues a request larger than the caller's window, so a single write stays at
# 64 KiB and the retained pending bytes stay under 128 KiB.
PENDING_WINDOWS = 2


class ArchiveError(ValueError):
    def __init__(self, category, detail, offset=None):
        self.category, self.offset = category, offset
        super().__init__(detail)


@dataclass(frozen=True)
class Limits:
    entries: int = 4096
    extents: int = 16384
    path_bytes: int = 1024
    depth: int = 16
    file_size: int = 1 << 30
    logical: int = 4 << 30
    payload: int = 64 << 20
    archive: int = 80 << 20
    manifest: int = 4 << 20
    window: int = 64 << 10
    nesting: int = 8
    metadata: int = 8 << 20
    seconds: int = 60

    def __post_init__(self):
        for field in fields(self):
            value = getattr(self, field.name)
            if type(value) is not int or not 1 <= value <= field.default:
                raise ValueError(f'invalid limit {field.name}')


def deadline_for(limits, deadline):
    local = time.monotonic() + limits.seconds
    return local if deadline is None else min(local, deadline)


def tick(deadline):
    if time.monotonic() >= deadline:
        raise ArchiveError('deadline', 'volume deadline expired')


def require(ok, category, detail):
    if not ok:
        raise ArchiveError(category, detail)


def read_block(source, size, deadline):
    tick(deadline)
    block = source.read(size)
    tick(deadline)
    require(isinstance(block, bytes) and len(block) <= size, 'io', 'invalid binary read result')
    return block


class Catalog:
    def __init__(self, limits):
        self.limits = limits
        self.names = {}
        self.last = b''
        self.files = 0
        self.logical = self.payload = self.extents = self.metadata = 0

    def path(self, raw):
        require(0 < len(raw) <= self.limits.path_bytes, 'path', 'path length')
        try:
            name = raw.decode('utf-8')
        except UnicodeError as exc:
            raise ArchiveError('path', 'invalid UTF-8') from exc
        parts = name.split('/')
        require(len(parts) <= self.limits.depth and not any(p in ('', '.', '..') for p in parts)
                and '\x00' not in name and '\\' not in name, 'path', 'noncanonical path')
        require(raw > self.last, 'path', 'duplicate or unordered path')
        require(len(parts) == 1 or self.names.get(name.rpartition('/')[0]) == (DIR, 0),
                'path', 'parent must be a preceding directory')
        self.last = raw
        self.charge(256 + len(raw) * 4)
        return name

    def charge(self, size):
        self.metadata += size
        require(self.metadata <= self.limits.metadata, 'budget', 'metadata budget')

    def file(self, identity, size, count):
        self.files += 1
        require(identity == self.files, 'identity', 'nonconsecutive file ID')
        self.logical += size
        self.extents += count
        require(size <= self.limits.file_size and self.logical <= self.limits.logical
                and self.extents <= self.limits.extents, 'budget', 'file expansion or extent budget')
        self.charge(count * 32)

    def extent(self, offset, length, end, size):
        require(length > 0 and end <= offset <= size and length <= size - offset,
                'extent', 'overlap or extent outside logical file')
        self.payload += length
        require(self.payload <= self.limits.payload, 'budget', 'payload budget')
        return offset + length

    def link(self, identity):
        require(0 < identity <= self.files, 'identity', 'unknown regular file ID')


class NullSink:
    def directory(self, name): pass
    def file(self, name, identity, size): pass
    def data(self, offset, block): pass
    def verified_file(self): pass
    def link(self, name, identity): pass
    def abort(self): pass


class Decoder:
    """Call feed repeatedly, then finish at EOF. A sink owns tentative output."""
    def __init__(self, limits=Limits(), *, sink_factory=NullSink, deadline=None):
        self.limits, self.sink_factory = limits, sink_factory
        self.reset(deadline=deadline)

    def reset(self, *, deadline=None):
        if getattr(self, 'state', None) == 'active':
            self.abort()
        self.deadline = deadline_for(self.limits, deadline)
        self.catalog = Catalog(self.limits)
        self.sink = self.sink_factory()
        self.offset = 0
        self.pending = bytearray()
        self.volume = hashlib.sha256()
        self.record = None
        self._summary = None
        self.parser = self._parse()
        self.state = 'active'
        try:
            self.need = next(self.parser)
        except ArchiveError as exc:
            exc.offset = 0
            self.abort()
            raise

    def abort(self):
        if self.state == 'active':
            self.state = 'failed'
            self.pending.clear()
            self.parser.close()
            self.sink.abort()

    def feed(self, block):
        require(self.state == 'active', 'state', 'reset required')
        try:
            tick(self.deadline)
            data = memoryview(block).cast('B')
            require(len(data) <= self.limits.archive - self.offset, 'budget', 'archive input budget')
            position = 0
            while position < len(data):
                tick(self.deadline)
                require(self.need is not None, 'trailing', 'bytes after seal')
                take = min(self.need - len(self.pending), len(data) - position, self.limits.window)
                self.pending.extend(data[position:position + take])
                self.offset += take
                position += take
                if len(self.pending) == self.need:
                    value = bytes(self.pending)
                    self.pending.clear()
                    self.need = self.parser.send(value)
        except BaseException as exc:
            if isinstance(exc, ArchiveError) and exc.offset is None:
                exc.offset = self.offset
            self.abort()
            raise

    def finish(self):
        require(self.state == 'active', 'state', 'reset required')
        try:
            tick(self.deadline)
            require(self.need is None, 'truncated', 'unexpected EOF')
        except ArchiveError as exc:
            exc.offset = self.offset
            self.abort()
            raise
        self.parser.close()
        self.state = 'finished'
        return self._summary.copy()

    def _take(self, size, *, volume=True, record=False):
        require(0 < size <= self.limits.archive - self.offset, 'budget', 'field exceeds archive budget')
        value = yield size
        if volume:
            self.volume.update(value)
        if record:
            self.record.update(value)
        return value

    def _parse(self):
        c = self.catalog
        magic, version, reserved, count = HEADER.unpack((yield from self._take(HEADER.size)))
        require(magic == MAGIC, 'magic', 'incorrect v1 magic')
        require(version == 1 and reserved == 0, 'version', 'unsupported version or reserved bits')
        require(count <= c.limits.entries, 'budget', 'record count')
        entries = []
        for _ in range(count):
            start = self.offset
            self.record = hashlib.sha256()
            kind, size = RECORD.unpack((yield from self._take(RECORD.size, record=True)))
            require(kind in (DIR, REG, LINK), 'record', 'unknown record type')
            require(size <= c.limits.archive - self.offset - 32, 'budget', 'record exceeds archive budget')
            end = self.offset + size

            def body(length):
                require(length <= end - self.offset, 'record', 'field exceeds record body')
                return (yield from self._take(length, record=True))

            length, = U16.unpack((yield from body(2)))
            require(0 < length <= c.limits.path_bytes, 'path', 'path length')
            raw = yield from body(length)
            name = c.path(raw)
            identity = 0
            if kind == REG:
                identity, logical, extents = FILE.unpack((yield from body(FILE.size)))
                c.file(identity, logical, extents)
                require(extents * (EXTENT.size + 1) <= end - self.offset
                        <= extents * EXTENT.size + c.limits.payload - c.payload,
                        'record', 'impossible extent body size')
                self.sink.file(name, identity, logical)
                previous = 0
                for number in range(extents):
                    offset, length = EXTENT.unpack((yield from body(EXTENT.size)))
                    previous = c.extent(offset, length, previous, logical)
                    require(length + (extents - number - 1) * (EXTENT.size + 1) <= end - self.offset,
                            'record', 'extent exceeds remaining body')
                    while offset < previous:
                        block = yield from body(min(c.limits.window, previous - offset))
                        self.sink.data(offset, block)
                        offset += len(block)
            elif kind == LINK:
                identity, = U32.unpack((yield from body(U32.size)))
                c.link(identity)
            require(self.offset == end, 'record', 'unexpected bytes in record body')
            digest = yield from self._take(32)
            require(digest == self.record.digest(), 'checksum', 'record SHA-256 mismatch')
            if kind == REG:
                self.sink.verified_file()
            elif kind == DIR:
                self.sink.directory(name)
            else:
                self.sink.link(name, identity)
            c.names[name] = (kind, identity)
            entries.append((raw, kind, identity, start, self.offset - start))
        index_start = self.offset
        for raw, kind, identity, start, span in entries:
            expected = U16.pack(len(raw)) + raw + INDEX.pack(kind, identity, start, span)
            require((yield from self._take(len(expected))) == expected, 'index', 'index disagrees with records')
        index_size = self.offset - index_start
        tag, start, size, digest = SEAL.unpack((yield from self._take(SEAL.size, volume=False)))
        require((tag, start, size) == (b'SEAL', index_start, index_size), 'seal', 'invalid seal bounds')
        require(digest == self.volume.digest(), 'checksum', 'volume SHA-256 mismatch')
        self._summary = dict(sha256=digest.hex(), entries=count, files=c.files,
                            logical_bytes=c.logical, payload_bytes=c.payload, extents=c.extents)
        yield None


def verify(source, limits=Limits(), *, sink_factory=NullSink, deadline=None):
    decoder = Decoder(limits, sink_factory=sink_factory, deadline=deadline)
    try:
        while True:
            block = read_block(source, limits.window, decoder.deadline)
            if not block:
                return decoder.finish()
            decoder.feed(block)
    finally:
        decoder.abort()


def manifest_entries(source, limits, deadline):
    raw = bytearray()
    depth = 0
    string = escape = False
    tokens = 0
    while True:
        block = read_block(source, min(limits.window, limits.manifest - len(raw) + 1), deadline)
        if not block:
            break
        raw.extend(block)
        require(len(raw) <= limits.manifest, 'budget', 'manifest bytes')
        for byte in block:
            if string:
                if escape:
                    escape = False
                elif byte == 92:
                    escape = True
                elif byte == 34:
                    string = False
            elif byte == 34:
                string = True
            elif byte in (91, 123):
                depth += 1
                require(depth <= limits.nesting, 'manifest', 'JSON nesting')
            elif byte in (93, 125):
                depth -= 1
                require(depth >= 0, 'manifest', 'unbalanced JSON')
            if not string and byte in (44, 91, 123, 58):
                tokens += 1
                require(tokens * 48 <= limits.metadata, 'budget', 'JSON token budget')

    def pairs(items):
        result = dict(items)
        require(len(result) == len(items), 'manifest', 'duplicate JSON key')
        return result

    try:
        entries = json.loads(raw.decode('utf-8'), object_pairs_hook=pairs)
    except (UnicodeError, ValueError) as exc:
        if isinstance(exc, ArchiveError):
            raise
        raise ArchiveError('manifest', 'invalid UTF-8 JSON') from exc
    require(isinstance(entries, list), 'manifest', 'expected entry array')
    require(len(entries) <= limits.entries, 'budget', 'entry count')
    return entries


class CoalescingWriter:
    """In-memory write combiner in front of a caller-owned binary writer.

    Bytes are flushed in requests no larger than ``window`` (at most 64 KiB).
    The retained pending buffer is forced below two windows before a new block
    is appended, so the extra data held to save write requests never reaches
    128 KiB and exists as this single private copy; nothing is staged on disk.
    Positive short writes simply continue with the remaining bytes.
    """

    def __init__(self, writer, window, deadline):
        self.writer, self.window, self.deadline = writer, window, deadline
        self.pending = bytearray()

    def _request(self, block):
        rest = memoryview(block)
        while rest:
            tick(self.deadline)
            count = self.writer.write(rest[:self.window])
            require(type(count) is int and 0 < count <= min(len(rest), self.window),
                    'io', 'writer made invalid progress')
            rest = rest[count:]

    def _drain(self):
        if len(self.pending) >= self.window:
            block = bytes(self.pending[:self.window])
            del self.pending[:self.window]
            self._request(block)

    def write(self, block):
        total = len(block)
        position = 0
        cap = self.window * PENDING_WINDOWS
        while position < total:
            if len(self.pending) >= self.window:
                self._drain()
            take = min(total - position, cap - len(self.pending))
            self.pending.extend(block[position:position + take])
            position += take
        return total

    def flush(self):
        while self.pending:
            tick(self.deadline)
            limit = min(len(self.pending), self.window)
            block = bytes(self.pending[:limit])
            del self.pending[:limit]
            self._request(block)


def encode(manifest, source, writer, limits=Limits(), *, deadline=None):
    """Read bounded JSON and payload streams, then write deterministic archive bytes.

    The caller owns the writer and must discard partial output after failure.
    Output bytes are identical to the v1 frozen encoding; adjacent bytes are
    coalesced in memory before reaching the writer.
    """
    deadline = deadline_for(limits, deadline)
    output = CoalescingWriter(writer, limits.window, deadline)
    entries = manifest_entries(manifest, limits, deadline)
    c = Catalog(limits)
    plan = []
    offset = HEADER.size
    index_size = 0
    for item in entries:
        tick(deadline)
        require(isinstance(item, dict), 'manifest', 'entry must be an object')
        kind = item.get('type')
        name = item.get('path')
        require(isinstance(name, str), 'manifest', 'expected path string')
        try:
            raw = name.encode('utf-8')
        except UnicodeError as exc:
            raise ArchiveError('path', 'invalid Unicode path') from exc
        c.path(raw)
        prefix = U16.pack(len(raw)) + raw
        extents = ()
        payload = 0
        identity = 0
        if kind == 'dir':
            require(item.keys() == {'type', 'path'}, 'manifest', 'invalid directory fields')
            tag = DIR
        elif kind == 'file':
            require(item.keys() == {'type', 'path', 'size', 'extents'}, 'manifest', 'invalid file fields')
            size, extents = item['size'], item['extents']
            require(type(size) is int and size >= 0 and isinstance(extents, list), 'manifest', 'invalid file fields')
            tag, identity = REG, c.files + 1
            c.file(identity, size, len(extents))
            prefix += FILE.pack(identity, size, len(extents))
            end = 0
            for pair in extents:
                tick(deadline)
                require(isinstance(pair, list) and len(pair) == 2 and all(type(n) is int for n in pair),
                        'manifest', 'invalid extent pair')
                position, length = pair
                end = c.extent(position, length, end, size)
                payload += length
        elif kind == 'link':
            require(item.keys() == {'type', 'path', 'target'} and isinstance(item['target'], str),
                    'manifest', 'invalid link fields')
            target_kind, identity = c.names.get(item['target'], (0, 0))
            require(target_kind == REG, 'identity', 'link target must be a preceding regular file')
            tag = LINK
            prefix += U32.pack(identity)
        else:
            raise ArchiveError('manifest', 'unknown entry type')
        c.names[name] = (tag, identity)
        header = RECORD.pack(tag, len(prefix) + len(extents) * EXTENT.size + payload)
        span = RECORD.size + len(prefix) + len(extents) * EXTENT.size + payload + 32
        index = U16.pack(len(raw)) + raw + INDEX.pack(tag, identity, offset, span)
        plan.append((header + prefix, extents, index))
        index_size += len(index)
        offset += span
    require(offset + index_size + SEAL.size <= limits.archive, 'budget', 'encoded archive budget')
    volume = hashlib.sha256()

    def emit(block, record=None, *, sealed=False):
        if not sealed:
            volume.update(block)
        if record is not None:
            record.update(block)
        output.write(block)

    emit(HEADER.pack(MAGIC, 1, 0, len(plan)))
    for prefix, extents, _ in plan:
        record = hashlib.sha256()
        emit(prefix, record)
        for position, length in extents:
            emit(EXTENT.pack(position, length), record)
            while length:
                block = read_block(source, min(length, limits.window), deadline)
                require(block, 'payload', 'missing payload bytes')
                emit(block, record)
                length -= len(block)
        emit(record.digest())
    require(not read_block(source, 1, deadline), 'payload', 'extra payload bytes')
    for _, _, index in plan:
        emit(index)
    emit(SEAL.pack(b'SEAL', offset, index_size, volume.digest()), sealed=True)
    output.flush()
    tick(deadline)
