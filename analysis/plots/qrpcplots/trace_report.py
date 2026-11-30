"""Evidence for one network episode per diagnostic run."""

from __future__ import annotations

import csv
import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.lines import Line2D

from . import trace_packets as wire
from .stats import summarize_calls

MSEC = 10**6


def wall_ns(text: str) -> int:
    match = re.fullmatch(r"(.*:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)", text)
    if not match:
        raise ValueError(f"invalid qlog reference time {text!r}")
    whole, frac, zone = match.groups()
    dt = datetime.fromisoformat(whole + zone).astimezone(timezone.utc)
    return int(dt.timestamp()) * 10**9 + int((frac or "").ljust(9, "0"))


@dataclass
class Call:
    seq: int
    kind: str
    start: int
    end: int = 0
    code: int = 0
    handler_start: int | None = None
    handler_end: int | None = None
    streams: set[tuple] = field(default_factory=set)


@dataclass(frozen=True)
class Event:
    ns: int
    side: str
    name: str
    detail: str = ""
    call: int | None = None


@dataclass
class Episode:
    packet: wire.Packet
    match: str
    loss_detected: int | None = None
    recovered: int | None = None
    affected: list[int] = field(default_factory=list)
    independent: list[int] = field(default_factory=list)
    reordered: int = 0
    retransmitted: int | None = None
    record_rpcs: list[int] = field(default_factory=list)


def _json_lines(path: Path):
    with path.open() as f:
        for line in f:
            yield json.loads(line)


def read_calls(directory: Path) -> dict[int, Call]:
    calls = {}
    for row in _json_lines(directory / "client-rpc.jsonl"):
        seq, event, at = row["seq"], row["event"], row["unix_ns"]
        if event == "rpc_start" and seq not in calls:
            calls[seq] = Call(seq, row["kind"], at)
        elif event == "rpc_end" and not calls[seq].end and at >= calls[seq].start:
            calls[seq].end, calls[seq].code = at, row.get("code", 0)
        elif event == "quic_stream":
            calls[seq].streams.add((row["connection"], row["stream"]))
        else:
            raise ValueError(f"unexpected client RPC event {event} for call {seq}")
    for row in _json_lines(directory / "server-rpc.jsonl"):
        seq, event, at = row["seq"], row["event"], row["unix_ns"]
        if event not in ("handler_start", "handler_end"):
            raise ValueError(f"unexpected server RPC event {event}")
        if getattr(calls[seq], event) is None:
            setattr(calls[seq], event, at)
    if not calls or any(not call.end for call in calls.values()):
        raise ValueError("missing RPC completion events")
    with (directory / "calls.csv").open(newline="") as f:
        raw = {int(row["seq"]): row for row in csv.DictReader(f)}
    if set(raw) != calls.keys() or any(raw[seq]["kind"] != call.kind
                                      or int(raw[seq]["code"]) != call.code for seq, call in calls.items()):
        raise ValueError("RPC events do not match calls.csv")
    return calls


@dataclass
class Qlog:
    sent: dict[tuple[str, int], tuple[int, list[dict]]] = field(default_factory=dict)
    received: set[tuple[str, int]] = field(default_factory=set)
    received_at: dict[tuple[str, int], tuple[str, int]] = field(default_factory=dict)
    connections: dict[int, set[str]] = field(default_factory=lambda: defaultdict(set))
    lost: dict[tuple[str, int], int] = field(default_factory=dict)
    spans: dict[tuple[str, int], list[tuple[int, int, int]]] = field(default_factory=lambda: defaultdict(list))
    windows: list[Event] = field(default_factory=list)
    cwnd: list[Event] = field(default_factory=list)


def read_qlog(directory: Path) -> Qlog:
    log = Qlog()
    for side in ("client", "server"):
        files = sorted(directory.glob(f"{side}-*.sqlog"))
        if not files:
            raise ValueError(f"missing {side} qlog")
        for path in files:
            with path.open() as stream:
                header = next(stream, "")
                if not header.startswith("\x1e"):
                    raise ValueError(f"{path}: expected JSON text sequence")
                common = json.loads(header[1:])["trace"]["common_fields"]
                base = wall_ns(common["reference_time"]["wall_clock_time"])
                cid = common["group_id"]
                for line in stream:
                    if not line.startswith("\x1e"):
                        raise ValueError(f"{path}: expected qlog record separator")
                    row = json.loads(line[1:], parse_float=Decimal)
                    name, data = row["name"], row["data"]
                    ns = base + int(row["time"] * MSEC)
                    header = data.get("header", {})
                    frames = data.get("frames", [])
                    if side == "server" and name == "transport:connection_started":
                        log.connections[data["remote"]["port_v4"]].add(cid)
                    if header.get("packet_type") == "1RTT":
                        key = cid, header["packet_number"]
                        if name == "recovery:packet_lost" and side == "server":
                            log.lost[key] = ns
                        if name == "transport:packet_sent" and side == "server":
                            log.sent[key] = ns, frames
                        if name == "transport:packet_received" and side == "client":
                            log.received.add(key)
                            log.received_at[cid, ns] = key
                            for frame in frames:
                                if frame["frame_type"] == "stream" and frame["length"] > 0:
                                    lo = frame["offset"]
                                    log.spans[cid, frame["stream_id"]].append((ns, lo, lo + frame["length"]))
                    if side == "server" and name == "recovery:metrics_updated" and "congestion_window" in data:
                        log.cwnd.append(Event(ns, side, "cwnd", str(data["congestion_window"])))
                    if side == "server" and name in ("transport:packet_sent", "transport:packet_received"):
                        types = ({"data_blocked", "stream_data_blocked"} if name.endswith("_sent")
                                 else {"max_data", "max_stream_data"})
                        for frame in frames:
                            if frame["frame_type"] in types:
                                description = f"cid={cid}"
                                if "stream_id" in frame:
                                    description += f" stream={frame['stream_id']}"
                                description += f" limit={frame.get('limit', frame.get('maximum', '?'))}"
                                log.windows.append(Event(ns, side, frame["frame_type"], description))
    for spans in log.spans.values():
        spans.sort()
    return log


def cover_time(spans, lo: int, hi: int) -> int | None:
    """First time all bytes of [lo, hi) arrived, including split repairs."""
    missing = [(lo, hi)]
    for tick, start, end in spans:
        remaining = []
        for left, right in missing:
            if end <= left or start >= right:
                remaining.append((left, right))
            else:
                if start > left:
                    remaining.append((left, start))
                if end < right:
                    remaining.append((end, right))
        missing = remaining
        if not missing:
            return tick
    return None


def quic_episode(missing: list[wire.Packet], numbers: dict[int, int],
                 log: Qlog, calls: dict[int, Call]) -> Episode | None:
    call_by_stream = {key: c for c in calls.values() for key in c.streams}
    for packet in missing:
        if packet.protocol != "udp" or packet.number not in numbers:
            continue
        conns = log.connections.get(packet.port, set())
        if len(conns) != 1:
            continue
        key = next(iter(conns)), numbers[packet.number]
        if key in log.received or key not in log.lost or key not in log.sent:
            continue
        sent, frames = log.sent[key]
        lost_streams = set()
        affected = []
        times = []
        for frame in frames:
            if frame["frame_type"] != "stream" or frame["length"] == 0:
                continue
            stream = key[0], frame["stream_id"]
            lost_streams.add(stream)
            lo = frame["offset"]
            hi = lo + frame["length"]
            tick = cover_time(log.spans.get(stream, []), lo, hi)
            if tick is None or tick < sent:
                continue
            if (c := call_by_stream.get(stream)) and c.start <= sent < tick <= c.end:
                affected.append(c.seq)
                times.append(tick)
        if not affected:
            continue
        recovered = max(times)
        independent = []
        for c in calls.values():
            if c.code or not sent < c.end < recovered or c.streams & lost_streams:
                continue
            if any(sent < ns <= c.end for stream in c.streams for ns, _, _ in log.spans.get(stream, [])):
                independent.append(c.seq)
        repair = log.sent.get(log.received_at.get((key[0], recovered)))
        return Episode(packet, f"QUIC cid={key[0]} pn={key[1]}", log.lost[key], recovered,
                       sorted(set(affected)), sorted(independent), retransmitted=repair[0] if repair else None)
    return None


def delta_seq(seq: int, origin: int) -> int:
    """Signed distance within the short window around a loss."""
    return ((seq - origin + 2**31) % 2**32) - 2**31


def tcp_episode(missing: list[wire.Packet], sent: list[wire.Packet], received: list[wire.Packet],
                matches: dict[int, wire.Packet], frames: list[wire.H2Frame], calls: dict[int, Call]) -> Episode | None:
    call_by_stream = {key: c for c in calls.values() for key in c.streams}
    by_port = defaultdict(list)
    for packet in received:
        if packet.server and packet.payload:
            by_port[packet.port].append(packet)
    repair_send_times = {matches[p.number].ns: p.ns for p in sent if p.number in matches}
    for packet in missing:
        if packet.protocol != "tcp" or not packet.payload:
            continue
        gap = len(packet.payload)
        spans = []
        for arrival in by_port[packet.port]:
            start = delta_seq(arrival.seq, packet.seq)
            spans.append((arrival.ns, start, start + len(arrival.payload)))
        recovered = cover_time(spans, 0, gap)
        if recovered is None or recovered <= packet.ns:
            continue
        reordered = sum(start >= gap and packet.ns <= tick < recovered for tick, start, _ in spans)
        if not reordered:
            continue
        affected, independent, in_record = set(), set(), set()
        for frame in frames:
            if not frame.server:
                continue
            call = call_by_stream.get((frame.port, frame.stream))
            if call is None:
                continue
            if (frame.port == packet.port and frame.kind in (0, 1) and call.end >= recovered
                    and packet.number in frame.record_packets):
                in_record.add(call.seq)
            arrival = matches.get(frame.packet)
            if not frame.end or arrival is None or not packet.ns <= arrival.ns < recovered:
                continue
            if frame.port == packet.port and delta_seq(arrival.seq, packet.seq) >= gap and call.end >= recovered:
                affected.add(call.seq)
            if frame.port != packet.port and call.code == 0 and arrival.ns <= call.end < recovered:
                independent.add(call.seq)
        return Episode(packet, f"TCP client port={packet.port} seq={packet.seq} bytes={gap}",
                       None, recovered, sorted(affected | in_record), sorted(independent), reordered,
                       repair_send_times.get(recovered), sorted(in_record))
    return None


def _call_events(calls: dict[int, Call]):
    for c in calls.values():
        yield Event(c.start, "client", "rpc_start", c.kind, c.seq)
        if c.handler_start is not None:
            yield Event(c.handler_start, "server", "handler_start", c.kind, c.seq)
        if c.handler_end is not None:
            yield Event(c.handler_end, "server", "handler_end", c.kind, c.seq)
        yield Event(c.end, "client", "rpc_end", f"{c.kind} code={c.code}", c.seq)


def _write_events(path: Path, events: list[Event], origin: int) -> None:
    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["unix_ns", "offset_ms", "side", "event", "call", "detail"])
        for e in sorted(events, key=lambda e: (e.ns, e.side, e.name, str(e.call), e.detail)):
            writer.writerow([e.ns, f"{(e.ns-origin)/MSEC:.6f}", e.side, e.name, e.call, e.detail])


def _diagram(path: Path, title: str, calls: dict[int, Call], windows: list[Event],
             origin: int, episode: Episode | None) -> None:
    subset = list(calls.values())
    if episode:
        ids = episode.affected[:5] + episode.independent[:5]
        start = episode.packet.ns - 30 * MSEC
        end = episode.recovered + 60 * MSEC
        if len(ids) < 8:
            ids += [c.seq for c in subset if c.seq not in ids and start <= c.end <= end][:8-len(ids)]
        subset = [calls[seq] for seq in ids] or subset[:8]
    else:
        subset = [c for c in subset if c.kind == "heavy"] + [c for c in subset if c.kind == "small"][:5]
    subset = sorted(subset[:12], key=lambda c: (c.start, c.seq))
    axis_ns = episode.packet.ns if episode else origin

    def x(ns):
        return (ns-axis_ns) / MSEC

    fig, ax = plt.subplots(figsize=(10, 2.8 + 0.25 * len(subset)))
    if episode:
        ax.axvline(0, color="#d63230", linewidth=1.3, label="Потерянный пакет отправлен")
        if episode.loss_detected is not None:
            ax.axvline(x(episode.loss_detected), color="#d63230", linestyle=":", label="QUIC обнаружил потерю")
        if episode.retransmitted is not None:
            ax.axvline(x(episode.retransmitted), color="#6941a5", linestyle=":", label="Повторная передача")
        ax.axvline(x(episode.recovered), color="#6941a5", linestyle="--", label="Байты восстановлены")
    lower, upper = min(c.start for c in subset), max(c.end for c in subset)
    flow = [e.ns for e in windows if e.name in ("data_blocked", "stream_data_blocked") and lower <= e.ns <= upper]
    for i, ns in enumerate(flow[:20]):
        ax.axvline(x(ns), alpha=0.55, color="#ca6d03", linewidth=0.9,
                   label="QUIC сообщил об исчерпании окна" if i == 0 else None)
    for row, c in enumerate(subset):
        color = "#2a7595"
        if episode and c.seq in episode.affected:
            color = "#c84a33"
        elif episode and c.seq in episode.independent:
            color = "#208063"
        ax.hlines(row, x(c.start), x(c.end), color=color, linewidth=1.6)
        ax.scatter([x(c.start), x(c.end)], [row, row], c=color, s=16, zorder=3)
        if c.handler_end is not None:
            ax.scatter(x(c.handler_end), row, marker="|", c=color, s=65, zorder=3)
    ax.set_yticks(range(len(subset)), [f"RPC {c.seq} · {c.kind}" for c in subset])
    ax.invert_yaxis()
    ax.set_xlabel("мс от отправки потерянного пакета" if episode else "мс от первого RPC")
    ax.set_title(title)
    ax.grid(axis="x", alpha=0.22)
    handles, _ = ax.get_legend_handles_labels()
    handles.append(Line2D([], [], color="#2a7595", linestyle="none", marker="|", markersize=9,
                          label="Обработчик вернул ответ"))
    if episode and episode.affected:
        handles.append(Line2D([], [], color="#c84a33", label="RPC зависел от потерянных байтов"))
    if episode and episode.independent:
        handles.append(Line2D([], [], color="#208063", label="RPC завершился до восстановления"))
    ax.legend(handles=handles, loc="upper left", bbox_to_anchor=(0, -0.16), ncol=2,
              frameon=False, fontsize=9)
    fig.savefig(path, dpi=145, bbox_inches="tight")
    plt.close(fig)


def _seqs(nums: list[int]) -> str:
    return ", ".join(map(str, nums)) if nums else "нет подтверждённых"


def analyze(directory: Path, out: Path, tshark: str) -> list[str]:
    meta = json.loads((directory / "trace.json").read_text())
    if meta["version"] != 1 or (meta["drop_one"] and meta["injected_drops"] != 1):
        raise ValueError(f"{directory}: invalid trace metadata or drop count")
    sent = wire.read_capture(directory / "server.pcap")
    received = wire.read_capture(directory / "client.pcap")
    for side, capture in (("server", sent), ("client", received)):
        stats = meta["captures"][side]
        if stats["dropped_by_kernel"] != 0 or stats["packets"] != len(capture):
            raise ValueError(f"{directory}: incomplete {side} capture")
    calls = read_calls(directory)
    matches = wire.match_responses(sent, received)
    counts = Counter(p.key() for p in sent if p.server)
    arrivals = {p.key() for p in received if p.server}
    missing = [p for p in sent if p.server and counts[p.key()] == 1 and p.key() not in arrivals]
    if meta["drop_one"]:
        missing = [p for p in missing if p.ns >= meta["drop_armed_unix_ns"]]
    transport = meta["run"]["transport"]
    events = list(_call_events(calls))
    windows = []
    if transport == "quic":
        qlog = read_qlog(directory)
        windows = qlog.windows
        events += qlog.cwnd
        numbers = wire.quic_numbers(directory / "server.pcap", directory / "tls.keys", tshark) if missing else {}
        episode = quic_episode(missing, numbers, qlog, calls)
    elif transport in ("grpc-h2", "grpc-h2-pool"):
        frames = wire.h2_frames(directory / "server.pcap", directory / "tls.keys", tshark)
        packet_times = {p.number: p.ns for p in sent}
        for h in frames:
            if h.call is not None:
                calls[h.call].streams.add((h.port, h.stream))
                events.append(Event(packet_times[h.packet], "server", "http2_request",
                                    f"port={h.port} stream={h.stream}", h.call))
            if h.window is not None:
                windows.append(Event(packet_times[h.packet], "server", "window_update",
                                     f"port={h.port} stream={h.stream} increment={h.window}"))
        if not any(c.streams for c in calls.values()):
            raise ValueError(f"{directory}: TShark found no HTTP/2 RPC identifiers")
        episode = tcp_episode(missing, sent, received, matches, frames, calls)
    else:
        raise ValueError(f"{directory}: unknown transport {transport!r}")
    if meta["drop_one"] and (episode is None or episode.packet.ns < meta["drop_armed_unix_ns"]
                             or transport == "quic" and not any(calls[i].kind == "heavy" for i in episode.affected)):
        raise ValueError(f"{directory}: controlled loss could not be tied to a response episode")
    events += windows
    if episode:
        events.append(Event(episode.packet.ns, "server", "packet_missing_at_client", episode.match))
        if episode.loss_detected is not None:
            events.append(Event(episode.loss_detected, "server", "loss_detected", episode.match))
        if episode.retransmitted is not None:
            events.append(Event(episode.retransmitted, "server", "retransmission", episode.match))
        events.append(Event(episode.recovered, "client", "gap_filled", episode.match))
        events += [Event(calls[i].end, "client", "affected_rpc", episode.match, i) for i in episode.affected]
        events += [Event(calls[i].end, "client", "independent_rpc", episode.match, i) for i in episode.independent]
    origin = min(c.start for c in calls.values())
    out.mkdir(parents=True, exist_ok=True)
    _write_events(out / "events.csv", events, origin)
    _diagram(out / "timeline.png", directory.name, calls, windows, origin, episode)
    with (out / "calls.csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["call", "kind", "start_unix_ns", "end_unix_ns", "code", "wire_streams"])
        writer.writerows((c.seq, c.kind, c.start, c.end, c.code, json.dumps(sorted(c.streams)))
                         for c in sorted(calls.values(), key=lambda c: c.seq))
    label = f"{transport}, {meta['run']['network']['name']}, TCP {meta['run']['tcp']}"
    details = [f"## {directory.name}", "", label + ".", "",
               f"Захвачено {len(sent)} пакетов у сервера и {len(received)} у клиента. "
               f"Искусственных потерь по счётчику маршрутизатора — {meta['injected_drops']}.", ""]
    run = meta["run"]
    observed = pd.read_csv(directory / "calls.csv")
    for kind, series in observed[observed["phase"] == "measure"].groupby("kind"):
        summary = summarize_calls(series, run["warmup_ns"], run["measure_ns"])
        regime = "перегрузка" if summary["overloaded"] else "порог перегрузки не достигнут"
        details.append(f"{kind} — {summary['errors']}/{summary['count']} ошибок, "
                       f"p99 {summary['p99']:.2f} мс, {regime}.")
    details.append("")
    heavy = [(c.end-c.start)/MSEC for c in calls.values() if c.kind == "heavy" and c.code == 0]
    if heavy:
        details += ["Успешные тяжёлые RPC заняли " + ", ".join(f"{v:.2f}" for v in heavy) + " мс.", ""]
    if episode:
        ms = (episode.recovered-episode.packet.ns)/MSEC
        details += [f"Пакет #{episode.packet.number} в захвате сервера ({episode.match}) отсутствует у клиента. "
                    f"До восстановления байтов прошло {ms:.2f} мс.",
                    f"RPC, для которых прослежена задержка — {_seqs(episode.affected)}",
                    f"Другие RPC, чьи ответы пришли до восстановления — {_seqs(episode.independent)}", ""]
        if episode.record_rpcs:
            details += [f"Запись TLS с потерянным сегментом нужна для кадров RPC {_seqs(episode.record_rpcs)}.", ""]
        if episode.reordered:
            details += [f"В TCP за пропуском уже приняли {episode.reordered} сегментов с более поздними байтами.", ""]
    else:
        details += ["По захвату не выделен эпизод потери с подтверждённым восстановлением RPC.", ""]
    blocked = sum(e.name in ("data_blocked", "stream_data_blocked") for e in windows)
    if transport == "quic":
        details += [f"Число сигналов сервера об исчерпании окон QUIC — {blocked}.", ""]
    details += [f"[События]({directory.name}/events.csv) · [Вызовы]({directory.name}/calls.csv) · "
                f"[Временная диаграмма]({directory.name}/timeline.png)", ""]
    return details


def report(root: Path, out: Path | None, tshark: str) -> Path:
    runs = [root] if (root / "trace.json").is_file() else sorted(p.parent for p in root.glob("*/trace.json"))
    if not runs:
        raise ValueError(f"{root}: no completed trace runs")
    out = out or root / "analysis"
    text = ["# Диагностические трассы QUIC и gRPC", "",
            "Одна временная шкала использует часы общего хоста. В pcap проверяется отсутствие "
            "пакета на стороне клиента. Для QUIC расшифрованные номера пакетов сопоставляются "
            "с qlog и диапазонами STREAM. Для HTTP/2 видны последний кадр ответа и сегмент, "
            "завершивший его разбор у сервера. Связь с TCP-пропуском учитывается лишь "
            "при наблюдаемом порядке сегментов и завершения вызова.", "",
            "Диаграммы показывают отдельные эпизоды. Для статистических выводов используется основная серия.", ""]
    for run in runs:
        text.extend(analyze(run, out / run.name, tshark))
    dest = out / "report.md"
    dest.write_text("\n".join(text), encoding="utf-8")
    return dest
