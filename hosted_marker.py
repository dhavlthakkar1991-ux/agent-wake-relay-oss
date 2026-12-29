"""Canonical hosted READY marker preflight, offline only.

A real adapter must fetch and authenticate the exact repository/PR/head and
the allowed project/source/report records independently. This parser cannot
authorize any external event, review, or dispatch.
"""
from dataclasses import dataclass
import re
import secrets

TOKEN = re.compile(r"[A-Za-z0-9_.-]{1,80}")
DRIVE_ID = re.compile(r"[A-Za-z0-9_-]{10,128}")
SHA256 = re.compile(r"[0-9a-f]{64}")
REQUEST_ID = re.compile(r"[0-9a-f]{32}")
MARKER = re.compile(
    r"MC_REVIEW_READY_V1 project=([A-Za-z0-9_.-]{1,80})"
    r" version=([A-Za-z0-9_.-]{1,80}) source_sha256=([0-9a-f]{64})"
    r" source=([A-Za-z0-9_-]{10,128}) report=([A-Za-z0-9_-]{10,128})"
    r" request=([0-9a-f]{32})"
)


def _matches(pattern, value):
    return type(value) is str and bool(pattern.fullmatch(value))


@dataclass(frozen=True)
class Packet:
    project: str
    version: str
    source_sha256: str
    source: str
    report: str

    def valid(self):
        return (_matches(TOKEN,self.project) and _matches(TOKEN,self.version)
                and _matches(SHA256,self.source_sha256)
                and _matches(DRIVE_ID,self.source) and _matches(DRIVE_ID,self.report)
                and self.source != self.report)


@dataclass(frozen=True)
class Marker:
    packet: Packet
    request_id: str


def parse(body, allowed):
    """Strict whole-body match; allowed is exact independently trusted Packet."""
    if type(body) is not str or len(body) > 600 or type(allowed) is not Packet or not allowed.valid():
        raise ValueError("malformed preflight input")
    match = MARKER.fullmatch(body)
    if not match:
        raise ValueError("noncanonical marker")
    project, version, digest, source, report, rid = match.groups()
    packet = Packet(project,version,digest,source,report)
    if packet != allowed or not packet.valid():
        raise ValueError("packet mismatch")
    return Marker(packet,rid)


def build(packet, allowed, request_id=None):
    """Generate exactly 32 lowercase hex characters; validate before return."""
    if type(packet) is not Packet or not packet.valid() or packet != allowed:
        raise ValueError("packet mismatch")
    rid = secrets.token_hex(16) if request_id is None else request_id
    if not _matches(REQUEST_ID,rid):
        raise ValueError("invalid request id")
    body = (f"MC_REVIEW_READY_V1 project={packet.project} version={packet.version}"
            f" source_sha256={packet.source_sha256} source={packet.source}"
            f" report={packet.report} request={rid}")
    if parse(body,allowed) != Marker(packet,rid):
        raise ValueError("roundtrip mismatch")
    return body
