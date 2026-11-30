"""Decode packets and HTTP/2 frames from the diagnostic captures."""

from __future__ import annotations

import struct
import subprocess
import tempfile
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path

SERVER_PORT = 4433
TRACE_HEADER = "x-qrpc-trace-id"
PCAP_HEADER = bytes.fromhex("4d3cb2a10200040000000000000000000000040001000000")


@dataclass(frozen=True)
class Packet:
    number: int
    ns: int
    server: bool
    protocol: str
    port: int
    ip_id: int
    seq: int
    ack: int
    flags: int
    payload: bytes

    def key(self) -> tuple:
        # IP TTL, checksums, and Ethernet addresses change at the router.
        return (self.server, self.protocol, self.port, self.ip_id,
                self.seq, self.ack, self.flags, self.payload)


def read_capture(path: Path) -> list[Packet]:
    with path.open("rb") as stream:
        if stream.read(24) != PCAP_HEADER:
            raise ValueError(f"{path}: expected nanosecond Ethernet pcap made by bench trace")
        packets = []
        while header := stream.read(16):
            sec, ns, saved, wire = struct.unpack("<IIII", header)
            if ns >= 10**9 or saved != wire or not 42 <= saved <= 1 << 18:
                raise ValueError(f"{path}: invalid packet header #{len(packets) + 1}")
            frame = stream.read(saved)
            if len(frame) != saved:
                raise ValueError(f"{path}: truncated capture")
            packets.append(decode_packet(len(packets) + 1, sec * 10**9 + ns, frame))
    return packets


def decode_packet(number: int, ns: int, frame: bytes) -> Packet:
    ip = frame[14:]
    ihl = (ip[0] & 0x0F) * 4
    size, ip_id = struct.unpack_from("!HH", ip, 2)
    if frame[12:14] != b"\x08\x00" or ip[0] >> 4 != 4 or not 20 <= ihl < size <= len(ip):
        raise ValueError(f"frame {number}: invalid IPv4 packet")
    layer = ip[ihl:size]
    src, dst = struct.unpack_from("!HH", layer)
    server = src == SERVER_PORT
    port = dst if server else src
    if ip[9] == 17:
        length = struct.unpack_from("!H", layer, 4)[0]
        if not 8 <= length <= len(layer):
            raise ValueError(f"frame {number}: invalid UDP length")
        return Packet(number, ns, server, "udp", port, ip_id, 0, 0, 0, layer[8:length])
    if ip[9] == 6:
        seq, ack = struct.unpack_from("!II", layer, 4)
        start = (layer[12] >> 4) * 4
        if not 20 <= start <= len(layer):
            raise ValueError(f"frame {number}: invalid TCP header")
        return Packet(number, ns, server, "tcp", port, ip_id, seq, ack, layer[13], layer[start:])
    raise ValueError(f"frame {number}: expected TCP or UDP")


def match_responses(sent: list[Packet], received: list[Packet]) -> dict[int, Packet]:
    sent_counts = Counter(p.key() for p in sent if p.server)
    by_key = defaultdict(list)
    for packet in received:
        if packet.server:
            by_key[packet.key()].append(packet)
    matches = {}
    for packet in sent:
        if not packet.server or sent_counts[packet.key()] != 1:
            continue  # Identical transmissions are ambiguous.
        arrivals = by_key.get(packet.key(), [])
        if len(arrivals) == 1 and arrivals[0].ns >= packet.ns:
            matches[packet.number] = arrivals[0]
    return matches


def quic_numbers(path: Path, keys: Path, tshark: str) -> dict[int, int]:
    args = decode_args(path, keys, tshark, f"udp.port=={SERVER_PORT},quic")
    args += ["-Y", f"udp.srcport == {SERVER_PORT} && quic.header_form == 0 && quic.packet_number",
             "-T", "fields", "-E", "occurrence=l", "-e", "frame.number", "-e", "quic.packet_number"]
    result = subprocess.run(args, capture_output=True, text=True)
    if result.returncode or not result.stdout.strip():
        raise ValueError(f"TShark could not decode QUIC packet numbers in {path.name}: {result.stderr.strip()}")
    return {int(frame): int(pn) for frame, pn in (line.split("\t") for line in result.stdout.splitlines())}


def _field(node: ET.Element, name: str) -> str | None:
    field = node.find(f".//field[@name='{name}']")
    return field.get("show") if field is not None else None


@dataclass(frozen=True)
class H2Frame:
    packet: int
    port: int
    server: bool
    stream: int
    kind: int
    end: bool
    call: int | None
    window: int | None
    record_packets: tuple[int, ...] = ()


def decode_args(path: Path, keys: Path, tshark: str, decode_as: str) -> list[str]:
    if not keys.is_file():
        raise ValueError(f"{keys}: missing diagnostic TLS secrets")
    return [tshark, "-n", "-r", str(path), "-o", f"tls.keylog_file:{keys}", "-d", decode_as]


def h2_frames(path: Path, keys: Path, tshark: str) -> list[H2Frame]:
    args = decode_args(path, keys, tshark, f"tcp.port=={SERVER_PORT},tls") + ["-Y", "http2", "-T", "pdml"]
    # Read only structured metadata. Do not keep decoded protobuf or TLS bytes.
    with tempfile.TemporaryFile() as stderr, subprocess.Popen(
        args, stdout=subprocess.PIPE, stderr=stderr
    ) as proc:
        try:
            result = _read_pdml(proc.stdout)
        except (ET.ParseError, ValueError) as exc:
            proc.stdout.close()
            proc.wait()
            stderr.seek(0)
            detail = stderr.read(4096).decode(errors="replace").strip() if proc.returncode else str(exc)
            raise ValueError(f"TShark could not decode {path.name}: {detail}") from exc
        if proc.wait():
            stderr.seek(0)
            raise ValueError(f"TShark failed on {path.name}: {stderr.read(4096).decode(errors='replace').strip()}")
    return result


def _read_pdml(stream) -> list[H2Frame]:
    events = ET.iterparse(stream, events=("start", "end"))
    _, root = next(events, (None, None))
    if root is None:
        raise ValueError("empty TShark output")
    frames = []
    for event, packet in events:
        if event != "end" or packet.tag != "packet":
            continue
        number = int(_field(packet, "frame.number"))
        src = int(_field(packet, "tcp.srcport"))
        dst = int(_field(packet, "tcp.dstport"))
        server = src == SERVER_PORT
        # When two TLS records end in one packet, the HTTP/2 subtree
        # alone does not identify which TCP fragments belong to it.
        records = packet.findall(".//field[@name='tls.record']")
        reassemblies = packet.findall(".//field[@name='tcp.segments']")
        constituents = ()
        if len(records) == 1 and len(reassemblies) <= 1:
            fragments = (reassemblies[0].findall("./field[@name='tcp.segment']")
                         if reassemblies else ())
            constituents = tuple(int(f.get("show")) for f in fragments) or (number,)
        for proto in packet.findall("./proto[@name='http2']"):
            for frame in proto.findall("./field[@name='http2.stream']"):
                stream_id = _field(frame, "http2.streamid")
                if stream_id is None:
                    continue  # connection preface
                seq = None
                for header in frame.findall(".//field[@name='http2.header']"):
                    if _field(header, "http2.header.name") == TRACE_HEADER:
                        seq = int(_field(header, "http2.header.value"))
                kind = int(_field(frame, "http2.type"))
                flags = int(_field(frame, "http2.flags"), 16)
                window = _field(frame, "http2.window_size_increment")
                frames.append(H2Frame(number, dst if server else src, server, int(stream_id),
                                      kind, kind in (0, 1) and bool(flags & 1), seq,
                                      None if window is None else int(window), constituents))
        root.clear()
    return frames
