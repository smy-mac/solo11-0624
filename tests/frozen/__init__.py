"""Byte-frozen pre-optimization SEA v1 snapshot for same-environment comparisons.

It exists only for offline verification and regression tests; the shipped
package never imports it. The frozen TreeSink performs one seek+write per data
block (the measured baseline behavior), while its encoder writes each block
through directly, so write-request counts reproduce the original 203/64.
"""
from .core import ArchiveError, Decoder, Limits, encode, verify
from .publish import extract, pack

__all__ = ['ArchiveError', 'Decoder', 'Limits', 'encode', 'verify', 'extract', 'pack']
