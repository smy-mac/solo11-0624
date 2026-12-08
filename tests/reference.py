"""Small independent in-memory reader for trusted fixtures and baseline outputs."""
from hashlib import sha256


def interpret(data):
    assert data[:12] == b'SEARCHV1\x01\x00\x00\x00'
    cursor = 12

    def take(n):
        nonlocal cursor
        assert cursor + n <= len(data)
        result = data[cursor:cursor + n]
        cursor += n
        return result

    def number(n):
        return int.from_bytes(take(n), 'little')

    entries = []
    locations = []
    for _ in range(number(4)):
        start = cursor
        kind = number(1)
        body_size = number(4)
        body_start = cursor
        path = take(number(2)).decode('utf-8')
        identity, length, segments = 0, 0, []
        if kind == 2:
            identity, length = number(4), number(8)
            for _ in range(number(4)):
                offset = number(8)
                segments.append((offset, take(number(8))))
        elif kind == 3:
            identity = number(4)
        else:
            assert kind == 1
        assert cursor == body_start + body_size
        assert take(32) == sha256(data[start:cursor - 32]).digest()
        locations.append((path, kind, identity, start, cursor - start))
        entries.append((path, kind, identity, length, segments))
    start = cursor
    for path, kind, identity, offset, span in locations:
        assert (take(number(2)).decode('utf-8'), number(1), number(4), number(8), number(8)) == (
            path, kind, identity, offset, span)
    end = cursor
    assert take(4) == b'SEAL'
    assert (number(8), number(8)) == (start, end - start)
    digest = take(32)
    assert digest == sha256(data[:end]).digest() and cursor == len(data)
    return entries, digest.hex()
