"""Regression tests for packet and call attribution."""

from io import BytesIO

from qrpcplots import trace_packets as wire
from qrpcplots import trace_report as trace


def packet(number, ns, seq, size, *, port=50100, protocol="tcp", ip_id=None):
    return wire.Packet(number, ns, True, protocol, port, number if ip_id is None else ip_id,
                       seq, 0, 0, b"x" * size)


def test_packet_identity_preserves_retransmissions_and_ports():
    tx = [packet(1, 5, 1, 20), packet(2, 15, 1, 20), packet(3, 17, 1, 20, port=50200)]
    rx = [packet(4, 21, 1, 20, ip_id=2), packet(5, 22, 1, 20, ip_id=3, port=50200)]
    assert wire.match_responses(tx, rx) == {2: rx[0], 3: rx[1]}
    duplicate = packet(6, 16, 1, 20, ip_id=2)
    assert wire.match_responses([*tx, duplicate], rx) == {3: rx[1]}


def test_byte_coverage_supports_split_repairs_and_wraparound():
    assert trace.cover_time([(10, 8, 12), (12, 0, 4), (13, 0, 4)], 0, 10) is None
    assert trace.cover_time([(10, 8, 12), (12, 0, 4), (13, 4, 8)], 0, 10) == 13
    assert trace.delta_seq(4, 2**32 - 4) == 8
    assert trace.delta_seq(2**32 - 4, 4) == -8


def test_tcp_attributes_record_and_later_bytes_with_exact_connection():
    lost = packet(1, 20, 100, 10)
    later = packet(2, 25, 110, 10)
    other = packet(3, 26, 110, 10, port=50200)
    repair = packet(4, 37, 100, 10)
    receive = [packet(10, 30, 110, 10, ip_id=2),
               packet(11, 31, 110, 10, port=50200, ip_id=3),
               packet(12, 45, 100, 10, ip_id=4)]
    sent = [lost, later, other, repair]
    calls = {
        0: trace.Call(0, "heavy", 10, 52, streams={(50100, 1)}),
        1: trace.Call(1, "small", 12, 50, streams={(50100, 3)}),
        2: trace.Call(2, "small", 17, 35, streams={(50200, 1)}),
    }
    frames = [
        wire.H2Frame(2, 50100, True, 1, 1, False, None, None, (1, 2)),
        wire.H2Frame(2, 50100, True, 3, 1, True, None, None),
        wire.H2Frame(3, 50200, True, 1, 1, True, None, None),
    ]
    episode = trace.tcp_episode([lost], sent, receive, wire.match_responses(sent, receive), frames, calls)
    assert episode is not None
    assert (episode.retransmitted, episode.recovered) == (37, 45)
    assert episode.record_rpcs == [0]
    assert episode.affected == [0, 1]
    assert episode.independent == [2]
    early = packet(9, 18, 100, 10)
    assert trace.tcp_episode([lost], sent, [early, *receive], {}, frames, calls) is None


def test_quic_requires_actual_loss_and_uses_offsets_on_same_connection():
    lost = packet(1, 20, 0, 10, protocol="udp")
    key = ("cid", 91)
    log = trace.Qlog()
    log.connections[50100].add("cid")
    log.sent[key] = (19, [{"frame_type": "stream", "stream_id": 0, "offset": 10, "length": 5}])
    log.lost[key] = 30
    log.spans["cid", 0] = [(28, 0, 10), (46, 10, 15)]
    log.spans["cid", 4] = [(33, 0, 3)]
    log.spans["different", 0] = [(24, 10, 15)]
    calls = {
        0: trace.Call(0, "heavy", 10, 51, streams={("cid", 0)}),
        1: trace.Call(1, "small", 13, 37, streams={("cid", 4)}),
    }
    episode = trace.quic_episode([lost], {1: 91}, log, calls)
    assert episode is not None
    assert episode.recovered == 46
    assert episode.affected == [0]
    assert episode.independent == [1]
    log.received.add(key)
    assert trace.quic_episode([lost], {1: 91}, log, calls) is None


def test_qlog_time_retains_nanoseconds_and_offset():
    assert trace.wall_ns("1970-01-01T03:00:01.000000234+03:00") == 1_000_000_234


def test_pdml_maps_headers_and_tls_fragments():
    source = BytesIO(b'''
    <pdml><packet>
      <proto name="frame"><field name="frame.number" show="9"/></proto>
      <proto name="tcp">
        <field name="tcp.srcport" show="50100"/><field name="tcp.dstport" show="4433"/>
        <field name="tcp.segments"><field name="tcp.segment" show="8"/>
          <field name="tcp.segment" show="9"/></field>
      </proto>
      <proto name="tls"><field name="tls.record"/></proto>
      <proto name="http2"><field name="http2.stream">
        <field name="http2.streamid" show="7"/><field name="http2.type" show="1"/>
        <field name="http2.flags" show="0x05"/>
        <field name="http2.header"><field name="http2.header.name" show="x-qrpc-trace-id"/>
          <field name="http2.header.value" show="0"/></field>
      </field></proto>
    </packet></pdml>''')
    assert wire._read_pdml(source) == [wire.H2Frame(9, 50100, False, 7, 1, True, 0, None, (8, 9))]
