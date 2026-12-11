# The aof-trace-tool tests: fixture round-trip, envelope parsing, summary
# counts, and the acceptance numbers from the recorded nine-node traces.
import importlib.util
import json
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "aof_trace_tool", Path(__file__).parent / "aof-trace-tool.py")
tool = importlib.util.module_from_spec(_spec)
sys.modules["aof_trace_tool"] = tool
_spec.loader.exec_module(tool)

LIB = Path(__file__).parent.parent / (
    "ext/tbio-core/zig/zig-out/lib/libtbio.dylib")

REAL_TRACE = (Path(__file__).parent.parent / (
    ".tmp/telemetry/nine-node-2026-09-12/w1b/aof"))

REPO = Path(__file__).resolve().parents[1]
LUAJIT = shutil.which("luajit")
TL_DRIVER = Path(__file__).parent / "tl-driver.lua"
# The tracked tl twin runs under the Teal loader with the project-local
# .rocks tree (same invocation the tool headers document).
TL_LUA_PATH = "./?.tl;./?.lua;.rocks/share/lua/5.1/?.lua;;"


def envelope(marker: int, ns: int, payload: bytes) -> bytes:
    return bytes([marker]) + struct.pack(">Q", ns) + payload


def hhmmss(ms):
    # Independent reference for t_fmt: divmod over the UTC day portion.
    secs = ms // 1000
    hh, rem = divmod(secs % 86400, 3600)
    mm, ss = divmod(rem, 60)
    return "%02d:%02d:%02d.%03d" % (hh, mm, ss, ms % 1000)


def wire(tag: int, era: int, view: int, slot: int, disc: int = 9) -> bytes:
    # marker-1 payload: 20 B BE header + body discriminant
    return struct.pack(">IIIQ", tag, era, view, slot) + bytes([disc]) + b"\0" * 8


class FixtureRoundTrip(unittest.TestCase):
    def test_write_then_read_the_full_series(self):
        with tool.FixtureDir() as d:
            path = d / "fixture.aof"
            f = tool.open_writer(path, LIB)
            tool.append(f, envelope(2, 1_000, b'{"now_ms":1000,"prev_wait_ms":900,"next_wait_ms":1000}'))
            tool.append(f, envelope(1, 2_000, wire(4, 1, 0, 5)))
            tool.append(f, envelope(3, 3_000, b'{"event":"teardown"}'))
            tool.append(f, envelope(2, 4_000, b'{"now_ms":4000,"prev_wait_ms":1000,"next_wait_ms":1500}'))
            tool.append(f, envelope(1, 5_000, wire(2, 1, 0, 6)))
            tool.close_writer(f)
            s = tool.summarize(path, LIB)
            self.assertEqual(s["records"], 5)
            self.assertEqual(s["by_marker"], {"1": 2, "2": 2, "3": 1})
            self.assertEqual(s["tags"], {"4 Commit": 1, "2 Prepare": 1})
            self.assertEqual(s["first_ns"], 1_000)
            self.assertEqual(s["last_ns"], 5_000)
            self.assertEqual(s["malformed"], 0)


class EnvelopeParsing(unittest.TestCase):
    def test_ns_header_is_big_endian(self):
        self.assertEqual(tool.ns_of(envelope(1, 0x1122334455667788, b"")), 0x1122334455667788)

    def test_unknown_marker_counts_as_malformed(self):
        with tool.FixtureDir() as d:
            path = d / "fixture.aof"
            f = tool.open_writer(path, LIB)
            tool.append(f, bytes([9]) + struct.pack(">Q", 10) + b"junk")
            tool.close(f)
            s = tool.summarize(path, LIB)
            self.assertEqual(s["records"], 1)
            self.assertEqual(s["malformed"], 1, "unknown markers rejected, never guessed")


class AcceptanceRealTrace(unittest.TestCase):
    def test_all_records_of_the_recorded_standby_series_are_readable(self):
        if not REAL_TRACE.exists():
            self.skipTest("real rig traces not extracted")
        s = tool.summarize_series(REAL_TRACE, LIB)
        # The upstream reader's measured counts for w1b (two files):
        # 49,832 records = 33,285 wire + 16,547 telemetry.
        self.assertEqual(s["records"], 49_832, s)
        self.assertEqual(s["by_marker"].get("1"), 33_285)
        self.assertEqual(s["by_marker"].get("2", 0) + s["by_marker"].get("3", 0)
                         + s["by_marker"].get("4", 0), 16_547)
        self.assertEqual(s["malformed"], 0)

    def test_summary_json_is_the_parity_contract(self):
        if not REAL_TRACE.exists():
            self.skipTest("real rig traces not extracted")
        py = json.loads(tool.summarize_series_json(REAL_TRACE, LIB))
        self.assertIn("records", py)
        self.assertIn("by_marker", py)
        self.assertIn("first_ns", py)
        self.assertIn("last_ns", py)
        self.assertIn("span_s", py)


class ExportMode(unittest.TestCase):
    def setUp(self):
        d = tool.FixtureDir()
        self.dir = d
        self.addCleanup(d.cleanup)
        path = d / "fixture.aof"
        f = tool.open_writer(path, LIB)
        # A Set at slot 5, then a Commit closing it.
        set_op = ('{"op":"set","message_id":"11111111-2222-3333-4444-555555555555",'
                  '"client_id":1,"request_num":1,"lock_id":7}')
        prepare = (struct.pack(">IIIQ", 2, 4, 1, 5)  # Prepare, era 4, view 1, slot 5
                   + bytes([2])          # body disc = Prepare
                   + struct.pack(">Q", 5)   # LogEntry.slot
                   + struct.pack(">I", 4)   # LogEntry.era
                   + bytes([1])              # payload disc = Operation
                   + struct.pack(">QQ", 0x1111, 0x2222)  # op id msb/lsb
                   + struct.pack(">I", len(set_op)) + set_op.encode()
                   + struct.pack(">Q", 0))   # committed frontier = 0
        commit = (struct.pack(">IIIQ", 4, 4, 1, 5)
                  + bytes([4])
                  + struct.pack(">Q", 5))
        tool.append(f, envelope(1, 2000, prepare))
        tool.append(f, envelope(1, 2500, commit))
        tool.append(f, envelope(2, 3000, b'{"now_ms":100,"prev_wait_ms":900,"next_wait_ms":1000,"leader":33,"era":4,"view":1,"mean":22.0}'))
        # a Join reconfig: System payload disc 2, op disc 7, node 77, pos 255
        join = (struct.pack(">IIIQ", 2, 4, 1, 6)
                + bytes([2])
                + struct.pack(">Q", 6)
                + struct.pack(">I", 4)
                + bytes([2, 7])
                + struct.pack(">I", 77)
                + struct.pack(">I", 255)
                + struct.pack(">Q", 0))
        tool.append(f, envelope(1, 5000, join))
        # the Join commits: a Commit covering slot 6
        commit6 = (struct.pack(">IIIQ", 4, 4, 1, 6) + bytes([4])
                   + struct.pack(">Q", 6))
        tool.append(f, envelope(1, 5500, commit6))
        tool.close(f)

    def test_export_all_kinds(self):
        out = tool.export_series(self.dir, LIB, kinds="all")
        kinds = [line["kind"] for line in out]
        self.assertEqual(kinds, ["locks", "timeouts", "reconfig"])
        locks = [l for l in out if l["kind"] == "locks"][0]
        self.assertEqual(locks["op"], "set")
        self.assertEqual(locks["lock_id"], 7)
        self.assertEqual(locks["result"], "committed")
        self.assertEqual(locks["aof_ns"], 2500, "the commit observation ns")
        reconf = [l for l in out if l["kind"] == "reconfig"][0]
        self.assertEqual(reconf["command"], "Join node=77 position=255")
        timeouts = [l for l in out if l["kind"] == "timeouts"][0]
        self.assertEqual(timeouts["next_wait_ms"], 1000)

    def test_export_filters_one_kind(self):
        out = tool.export_series(self.dir, LIB, kinds="locks")
        self.assertEqual([l["kind"] for l in out], ["locks"])
        out = tool.export_series(self.dir, LIB, kinds="timeouts")
        self.assertEqual([l["kind"] for l in out], ["timeouts"])

    def test_both_means_reconfig_and_locks(self):
        out = tool.export_series(self.dir, LIB, kinds="both")
        self.assertEqual([l["kind"] for l in out], ["locks", "reconfig"])


def write_timeline_fixture(d):
    """The rich anchored-timeline fixture: lock ops on one lock (holder
    churn 1 → 1 → break → 2 → 3) and a 9 ms ns arrival stall."""
    B = AnchoredTimelineExport.BASE_NS

    def lock_json(op, holder):
        mid = ("23456789-1234-5678-9123-67890123456{%d}" % holder)[:36]
        lease = ""
        if op == "set":
            lease = (',"lease":{"lease_id":%d,"holder":"%032x","expiry":%d}'
                     % (holder, holder, AnchoredTimelineExport.BASE_MS + 500))
        return ('{"op":"%s","message_id":"%s","client_id":%d,'
                '"request_num":1,"lock_id":7%s}') % (op, mid, holder, lease)

    path = d / "fixture.aof"
    f = tool.open_writer(path, LIB)
    # The wire trace, in ns order. The 4th delta is 9 ms: the stall.
    writes = [
        (B + 0, lambda: AnchoredTimelineExport.operation_prepare(5, 4, 1, lock_json("set", 1))),
        (B + 1_000_000, lambda: AnchoredTimelineExport.commit_frame(5, 4, 1, 5)),
        (B + 2_000_000, lambda: AnchoredTimelineExport.operation_prepare(6, 4, 1, lock_json("set", 1))),
        (B + 3_000_000, lambda: AnchoredTimelineExport.commit_frame(6, 4, 1, 6)),
        (B + 12_000_000, lambda: AnchoredTimelineExport.operation_prepare(7, 4, 1, lock_json("break", 99))),
        (B + 13_000_000, lambda: AnchoredTimelineExport.commit_frame(7, 4, 1, 7)),
        (B + 14_000_000, lambda: AnchoredTimelineExport.operation_prepare(8, 4, 1, lock_json("set", 2))),
        (B + 15_000_000, lambda: AnchoredTimelineExport.commit_frame(8, 4, 1, 8)),
        (B + 16_000_000, lambda: AnchoredTimelineExport.operation_prepare(9, 4, 1, lock_json("set", 3))),
        (B + 17_000_000, lambda: AnchoredTimelineExport.commit_frame(9, 4, 1, 9))]

    for ns, build in writes:
        tool.append(f, envelope(1, ns, build()))
    tool.close(f)
    # Telemetry in a later-sorted file keeps file order = ns order
    # across the dir (the export's ordering contract).
    f2 = tool.open_writer(d / "g.aof", LIB)
    tool.append(f2, envelope(2, B + 18_000_000, b'{"now_ms":100,'
                             b'"prev_wait_ms":900,"next_wait_ms":1000,'
                             b'"leader":33,"era":4,"view":1,"mean":22.0}'))
    tool.close(f2)


class AnchoredTimelineExport(unittest.TestCase):
    # --anchor: locks-timeline + takeover summaries and aof-noise. One
    # rich fixture: lock ops on one lock (holder churn
    # 1 → 1 → break → 2 → 3) and a ns arrival stall (9 ms gap).
    BASE_MS = 1789214915000
    BASE_NS = BASE_MS * 1_000_000

    @staticmethod
    def operation_prepare(slot, era, view, lock_json, committed=0):
        return (struct.pack(">IIIQ", 2, era, view, slot)
                + bytes([2])
                + struct.pack(">Q", slot)
                + struct.pack(">I", era)
                + bytes([1])
                + struct.pack(">QQ", slot, slot)
                + struct.pack(">I", len(lock_json)) + lock_json.encode()
                + struct.pack(">Q", committed))

    @staticmethod
    def commit_frame(slot, era, view, committed):
        return (struct.pack(">IIIQ", 4, era, view, slot)
                + bytes([4])
                + struct.pack(">Q", committed))

    def setUp(self):
        d = tool.FixtureDir()
        self.dir, self.addCleanup = d, d.cleanup
        write_timeline_fixture(d)
        self.A1 = self.BASE_MS + 3        # the renew's commit ts: last sign of holder 1
        self.A2 = self.BASE_MS + 15       # next holder's acquire commit ts

    def test_anchors_add_time_columns_to_every_kind(self):
        out = tool.export_series(self.dir, LIB, kinds="locks",
                                 anchors=[self.A2, self.A1])
        locks = [l for l in out if l["kind"] == "locks"]
        first = locks[0]  # the acquire at ns BASE+1e6
        # No anchor is <= ts(first); the first anchor is authoritative.
        self.assertEqual(first["t_rel_ms"], -2.0)
        self.assertEqual(first["t_fmt"], hhmmss(self.BASE_MS + 1))
        ph = tool.export_series(self.dir, LIB, kinds="timeouts", anchors=[self.A1])
        timeouts = [l for l in ph if l["kind"] == "timeouts"][0]
        self.assertEqual(timeouts["t_rel_ms"], 100.0 - self.A1,
                         "marker-2 ts falls back to its payload now_ms")
        self.assertEqual(timeouts["t_fmt"], hhmmss(100))

    def test_timeline_rows_ops_holders_and_ts(self):
        out = tool.export_series(self.dir, LIB, kinds="locks-timeline")
        self.assertEqual([l["kind"] for l in out],
                         ["locks-timeline"] * 5)
        self.assertEqual([l["op"] for l in out],
                         ["acquire", "renew", "break", "acquire", "acquire"],
                         "same holder re-set = renew; break clears; new holder = acquire")
        self.assertEqual([l["holder"] for l in out], [1, 1, 99, 2, 3])
        self.assertEqual([l["lock_id"] for l in out], [7] * 5)
        self.assertEqual([l["ts_ms"] for l in out],
                         [self.BASE_MS + k for k in (1, 3, 13, 15, 17)])
        self.assertEqual([l["aof_ns"] for l in out],
                         [self.BASE_NS + k * 1_000_000 for k in (1, 3, 13, 15, 17)])
        # The committed slot rides each timeline row; the lease evidence
        # rides the locks export's set rows.
        self.assertEqual([l["slot"] for l in out], [5, 6, 7, 8, 9])
        locks = tool.export_series(self.dir, LIB, kinds="locks")
        holder1 = "%032x" % 1
        self.assertEqual(locks[0]["lease_holder"], holder1)
        self.assertEqual(locks[0]["lease_id"], 1)
        self.assertEqual(locks[0]["expiry"], self.BASE_MS + 500)
        self.assertIsNone(locks[2].get("lease_holder"),
                          "the break op carries no lease object")
        self.assertNotIn("t_rel_ms", out[0], "no anchor, no relative column")

    def test_takeover_summaries_per_anchor_as_export_lines(self):
        out = tool.export_series(self.dir, LIB, kinds="locks-timeline",
                                 anchors=[self.A1, self.A2])
        kinds = [l["kind"] for l in out]
        self.assertEqual(kinds[0], "anchor", "anchor echoes come first")
        self.assertEqual(kinds[1], "anchor")
        self.assertEqual(len(kinds), 9, "2 anchors + 5 timeline + 2 takeovers")
        a1, a2, *rest = out
        self.assertEqual(a1["anchor"], self.A1)
        self.assertEqual(a1["t_fmt"], hhmmss(self.A1))
        self.assertEqual(a2["t_fmt"], hhmmss(self.A2))
        tak = [l for l in out if l["kind"] == "takeover"]
        self.assertEqual([t["anchor"] for t in tak], [self.A1, self.A2])
        # Anchor 1: holder 1 renewed at the anchor, then the break; the
        # next acquire belongs to the NEXT anchor's window -> absent.
        self.assertEqual(tak[0], {"kind": "takeover", "anchor": self.A1,
                                  "last_holder": 1,
                                  "last_slot": 6,
                                  "last_renew_t_rel": 0.0,
                                  "break_seen_t_rel": 10.0,
                                  "next_acquire_t_rel": "absent",
                                  "next_slot": "absent",
                                  "next_holder": "absent",
                                  "takeover_ms": "absent"})
        # Anchor 2: holder 2 acquired at the anchor, holder 3 at +1 ms
        # (no break row in the window -> the handover is the signal).
        self.assertEqual(tak[1], {"kind": "takeover", "anchor": self.A2,
                                  "last_holder": 2,
                                  "last_slot": 8,
                                  "last_renew_t_rel": 0.0,
                                  "break_seen_t_rel": "absent",
                                  "next_acquire_t_rel": 2.0,
                                  "next_slot": 9,
                                  "next_holder": 3,
                                  "takeover_ms": 2.0})

    def test_takeover_absent_when_nothing_in_window(self):
        out = tool.export_series(self.dir, LIB, kinds="locks-timeline",
                                 anchors=[self.BASE_MS + 50])
        tak = [l for l in out if l["kind"] == "takeover"]
        self.assertEqual(tak[0], {"kind": "takeover",
                                  "anchor": self.BASE_MS + 50,
                                  "last_holder": "absent",
                                  "last_slot": "absent",
                                  "last_renew_t_rel": "absent",
                                  "break_seen_t_rel": "absent",
                                  "next_acquire_t_rel": "absent",
                                  "next_slot": "absent",
                                  "next_holder": "absent",
                                  "takeover_ms": "absent"})

    def test_aof_noise_stats_and_stalls(self):
        out = tool.export_series(self.dir, LIB, kinds="aof-noise")
        self.assertEqual(len(out), 1)
        row = out[0]
        self.assertEqual(row["kind"], "aof-noise")
        self.assertEqual(row["gaps"]["count"], 9)
        self.assertEqual(row["gaps"]["min_ms"], 1.0)
        self.assertEqual(row["gaps"]["max_ms"], 9.0)
        self.assertEqual(row["gaps"]["p50_ms"], 1.0)
        self.assertEqual(row["gaps"]["p95_ms"], 9.0)
        self.assertEqual(row["gaps"]["mean_ms"], 17.0 / 9.0)
        # threshold min(hb_ms=5, 5 * median 1 ms) = 5 ms; only the 9 ms gap stalls
        self.assertEqual(row["stalls"],
                         [{"a_ns": self.BASE_NS + 3_000_000,
                           "b_ns": self.BASE_NS + 12_000_000,
                           "gap_ms": 9.0}])

    def test_no_anchors_keeps_existing_rows_unchanged(self):
        out = tool.export_series(self.dir, LIB, kinds="locks")
        for row in out:
            self.assertNotIn("t_rel_ms", row)
            self.assertNotIn("t_fmt", row)


class CliAnchors(unittest.TestCase):
    def test_main_writes_anchor_echo_and_summary_lines(self):
        with tool.FixtureDir() as d:
            base_ms = AnchoredTimelineExport.BASE_MS
            path = d / "fixture.aof"
            f = tool.open_writer(path, LIB)
            tool.append(f, envelope(1, base_ms * 1_000_000 + 5_000_000,
                                    AnchoredTimelineExport.commit_frame(5, 4, 1, 5)))
            tool.close(f)
            out_path = d / "out.jsonl"
            rc = tool.main(["prog", "--lib", str(LIB), "--anchor", str(base_ms + 1),
                            "--kind", "locks-timeline", str(d), str(out_path)])
            self.assertEqual(rc, 0)
            lines = [json.loads(line) for line in out_path.read_text().splitlines()]
            self.assertEqual(lines[0]["kind"], "anchor")
            self.assertEqual(lines[0]["anchor"], base_ms + 1)
            self.assertEqual(lines[0]["t_fmt"], hhmmss(base_ms + 1))


class KindCliContract(unittest.TestCase):
    # --kind is repeatable AND space-joined, union semantics,
    # ONE contract in both twins (the real-w1b dry run proved they
    # diverged: py overwrote last-wins but split joined values, tl
    # overwrote and silently exported nothing for joined values).
    def setUp(self):
        d = tool.FixtureDir()
        self.addCleanup(d.cleanup)
        self.dir = d
        write_timeline_fixture(d)

    def _export(self, name, kind_args):
        out = self.dir / name
        rc = tool.main(["prog", "--lib", str(LIB)] + kind_args
                       + [str(self.dir.path), str(out)])
        self.assertEqual(rc, 0)
        return out.read_text().splitlines()

    def test_kind_repeatable_unions(self):
        lines = self._export("a.jsonl", ["--kind", "timeouts", "--kind", "aof-noise"])
        self.assertEqual([json.loads(line)["kind"] for line in lines],
                         ["timeouts", "aof-noise"])

    def test_kind_space_joined_is_the_same_contract(self):
        repeat = self._export("b.jsonl", ["--kind", "timeouts", "--kind", "aof-noise"])
        joined = self._export("c.jsonl", ["--kind", "timeouts aof-noise"])
        self.assertEqual(joined, repeat, "joined and repeatable are one contract")

    def test_kind_all_unions_with_named_kinds(self):
        repeat = self._export("d.jsonl", ["--kind", "all", "--kind", "timeouts",
                                          "--kind", "aof-noise"])
        joined = self._export("e.jsonl", ["--kind", "all timeouts aof-noise"])
        self.assertEqual(joined, repeat, "all unions with the named kinds")
        kinds = [json.loads(line)["kind"] for line in repeat]
        self.assertEqual(kinds.count("locks"), 5)
        self.assertEqual(kinds.count("timeouts"), 1)
        self.assertEqual(kinds[-1], "aof-noise")


def write_logs_fixture(d):
    """The JSON log series fixture (the observability contract's shape):
    node 66 (the leader) logging heartbeat-commit lines, node 99 (the
    standby) logging commit-in lines, an unmatched heartbeat, a
    fractional ts, and a non-JSON line (the Lua host's stdout captured
    beside the node's own log — the non-JSON neighbour that legitimately
    exists; the strict reader skips it only under the flag)."""
    logs = d / "logs"
    logs.mkdir()
    base = 1789214915000
    (logs / "n66.log").write_text("\n".join([
        '{"level":"INFO","ts":%d,"event":"heartbeat-commit","node":66,'
        '"era":4,"view":1,"leader":66,"state":"normal","slot":5,'
        '"request_num":1}' % base,
        '{"level":"INFO","ts":%d,"event":"heartbeat-commit","node":66,'
        '"era":4,"view":1,"leader":66,"state":"normal","slot":6,'
        '"request_num":2}' % (base + 10),
        # an unmatched heartbeat: no commit-in carries (4, 1, 6.5)
        '{"level":"INFO","ts":%d.5,"event":"heartbeat-commit","node":66,'
        '"era":4,"view":1,"leader":66,"state":"normal","slot":7,'
        '"request_num":3}' % (base + 24),
        'not json at all',
    ]) + "\n")
    (logs / "n99.log").write_text("\n".join([
        '{"level":"INFO","ts":%d,"event":"commit-in","node":99,"from":66,'
        '"era":4,"view":1,"slot":5,"leader":66,"state":"normal"}' % (base + 2),
        '{"level":"INFO","ts":%d,"event":"commit-in","node":99,"from":66,'
        '"era":4,"view":1,"slot":6,"leader":66,"state":"normal"}' % (base + 15),
    ]) + "\n")
    return logs


class JsonLogSeries(unittest.TestCase):
    # The JSON log series instruments (the observability contract):
    # leader_ms from the leader's own heartbeat-commit ts vs the standby's
    # commit-in ts, joined on the (era, view, slot) both lines carry, and
    # the per-(node, event) heartbeat cadence.
    BASE_MS = 1789214915000

    def setUp(self):
        d = tool.FixtureDir()
        self.dir, self.addCleanup = d, d.cleanup
        self.logs = write_logs_fixture(d)

    def test_leader_lag_measures_both_clocks(self):
        # The fixture's non-JSON neighbour is a legitimate line: the
        # leniency flag is the only way past it.
        ctx = tool.SkipPolicy(allow=True)
        out = tool.export_series(self.dir, LIB, kinds="leader-lag",
                                 logs=[self.logs], ctx=ctx)
        self.assertEqual(ctx.count, 1, "one skipped neighbour line")
        self.assertEqual(out, [
            {"kind": "leader-lag", "leader": 66, "node": 99, "era": 4,
             "view": 1, "slot": 5, "leader_ms": 2},
            {"kind": "leader-lag", "leader": 66, "node": 99, "era": 4,
             "view": 1, "slot": 6, "leader_ms": 5},
        ], "the unmatched fractional-ts heartbeat joins to nothing")

    def test_strict_is_the_default_and_names_the_line(self):
        with self.assertRaises(ValueError) as caught:
            tool.export_series(self.dir, LIB, kinds="leader-lag",
                               logs=[self.logs])
        self.assertIn("n66.log:4", str(caught.exception))
        self.assertIn("not one JSON object", str(caught.exception))
        self.assertIn("'not json at all'", str(caught.exception))

    def test_hb_spacing_per_node_and_event(self):
        ctx = tool.SkipPolicy(allow=True)
        out = tool.export_series(self.dir, LIB, kinds="hb-spacing",
                                 logs=[self.logs], ctx=ctx)
        self.assertEqual(ctx.count, 1, "one skipped neighbour line")
        self.assertEqual([(r["event"], r["node"]) for r in out],
                         [("commit-in", 99), ("heartbeat-commit", 66)])
        standby = out[0]
        self.assertEqual(standby["count"], 1)
        self.assertEqual(standby["min_ms"], 13.0)
        self.assertEqual(standby["max_ms"], 13.0)
        leader = out[1]
        self.assertEqual(leader["count"], 2)
        self.assertEqual(leader["min_ms"], 10.0)
        self.assertEqual(leader["p50_ms"], 10.0)
        self.assertEqual(leader["p95_ms"], 14.5)
        self.assertEqual(leader["max_ms"], 14.5,
                         "the fractional ts line counts for cadence")
        self.assertEqual(leader["mean_ms"], 12.25)

    def test_cli_logs_flag_exports_both_kinds(self):
        out_path = self.dir / "out.jsonl"
        rc = tool.main(["prog", "--lib", str(LIB), "--allow-skips",
                        "--kind", "hb-spacing leader-lag",
                        "--logs", str(self.logs), str(self.dir), str(out_path)])
        self.assertEqual(rc, 0)
        kinds = [json.loads(line)["kind"] for line in out_path.read_text().splitlines()]
        self.assertEqual(kinds, ["hb-spacing", "hb-spacing", "leader-lag",
                                "leader-lag"])


class LogIntegrityKind(unittest.TestCase):
    # The first-class readability scan: per-event counts and the
    # parse-failure count, one row per file. The generated corpus of the
    # real emitted shapes rides as the readable baseline; the corrupted
    # variants prove the strict/flag contract per shape.
    BASE_MS = 1789725518000

    def setUp(self):
        d = tool.FixtureDir()
        self.dir, self.addCleanup = d, d.cleanup

    def real_shape_lines(self):
        # One line per shape the system ACTUALLY emits (the JSON log
        # series from 5ec7446 / 0b52936: the sequencer's info!/warn!
        # sites and the tape's slot-frontier record), the exact member
        # sets the emitters write, plus the non-JSON neighbour that
        # legitimately exists (the Lua host's stdout capture).
        b = self.BASE_MS
        return {
            "heartbeat-commit":
                '{"ts":%d,"level":"INFO","event":"heartbeat-commit",'
                '"node":102,"era":4,"view":41,"leader":102,"state":"Normal",'
                '"slot":5201,"request_num":61,"message":"heartbeat-commit"}' % (b + 10),
            "commit-in":
                '{"ts":%d,"level":"INFO","event":"commit-in","node":101,'
                '"from":102,"era":4,"view":41,"slot":5201,"leader":102,'
                '"state":"Normal","message":"commit-in"}' % (b + 0),
            "leader-timeout-detect":
                '{"ts":%d,"level":"INFO","event":"leader-timeout-detect",'
                '"node":101,"era":4,"view":41,"config_era":4,"leader":102,'
                '"state":"Normal","silence_ms":720,'
                '"deadline_ms":1789725518150,"addr":"127.0.0.1:7002",'
                '"message":"leader-timeout-detect"}' % (b + 200),
            "election-wait-fire":
                '{"ts":%d,"level":"INFO","event":"election-wait-fire",'
                '"node":103,"era":4,"view":41,"leader":102,"state":"Normal",'
                '"wait_ms":820,"stagger_ms":15,"fired_ms":835,'
                '"message":"election-wait-fire"}' % (b + 190),
            "nominate-out":
                '{"ts":%d,"level":"INFO","event":"nominate-out","node":103,'
                '"to":101,"era":4,"view":42,"slot":5290,'
                '"tag":"StartViewChange","bytes":31}' % (b + 215),
            "nominate-in":
                '{"ts":%d,"level":"INFO","event":"nominate-in","node":101,'
                '"from":103,"era":4,"view":42,"slot":5290,'
                '"tag":"StartViewChange","len":31}' % (b + 230),
            "lease-grant":
                '{"ts":%d,"level":"INFO","event":"lease-grant","node":101,'
                '"era":4,"view":41,"leader":102,"state":"Normal",'
                '"op":"renew","expiry":1789725518623,'
                '"message":"lease-grant"}' % (b + 123),
            "forward-request":
                '{"ts":%d,"level":"INFO","event":"forward-request",'
                '"node":103,"era":4,"view":41,"leader":102,'
                '"state":"Normal","peer":"127.0.0.1:7002",'
                '"message_id":"0f8e2d61-9c34-4b57-a6d8-2e5f1c9b0123",'
                '"bytes":96,"message":"forward-request"}' % (b + 300),
            "forward-not-leader":
                '{"ts":%d,"level":"INFO","event":"forward-not-leader",'
                '"node":103,"era":4,"view":41,"leader":102,'
                '"state":"Normal","peer":"127.0.0.1:7002",'
                '"message_id":"0f8e2d61-9c34-4b57-a6d8-2e5f1c9b0124"}'
                % (b + 310),
            "forward-response":
                '{"ts":%d,"level":"INFO","event":"forward-response",'
                '"node":102,"era":4,"view":41,"leader":102,'
                '"state":"Normal","peer":"127.0.0.1:7001",'
                '"message_id":"0f8e2d61-9c34-4b57-a6d8-2e5f1c9b0123",'
                '"bytes":88,"message":"forward-response"}' % (b + 320),
            "forward-request-in":
                '{"ts":%d,"level":"INFO","event":"forward-request-in",'
                '"node":102,"era":4,"view":41,"leader":102,'
                '"state":"Normal","peer":"127.0.0.1:7003",'
                '"message_id":"0f8e2d61-9c34-4b57-a6d8-2e5f1c9b0125",'
                '"bytes":96}' % (b + 340),
            "forward-response-in":
                '{"ts":%d,"level":"INFO","event":"forward-response-in",'
                '"node":103,"era":4,"view":41,"leader":102,'
                '"state":"Normal","peer":"127.0.0.1:7002",'
                '"message_id":"0f8e2d61-9c34-4b57-a6d8-2e5f1c9b0123",'
                '"bytes":89}' % (b + 350),
            "late-ack":
                '{"ts":%d,"level":"WARN","event":"late-ack","node":102,'
                '"era":4,"view":41,"leader":102,"state":"Normal",'
                '"late_acks":1,'
                '"message_id":"0f8e2d61-9c34-4b57-a6d8-2e5f1c9b0999",'
                '"bytes":88}' % (b + 330),
            "late-ack-forward":
                '{"ts":%d,"level":"WARN","event":"late-ack-forward",'
                '"node":103,"era":4,"view":41,"leader":102,'
                '"state":"Normal","late_acks":1,'
                '"message_id":"0f8e2d61-9c34-4b57-a6d8-2e5f1c9b0126",'
                '"len":89}' % (b + 360),
            "note":
                '{"ts":%d,"level":"INFO","event":"note","text":"a signal, '
                'a no-op, a foreign datagram dropped"}' % (b + 1),
            "slot-frontier":
                '{"ts":%d,"event":"slot-frontier","era":4,"view":41,'
                '"leader":102,"state":"Normal","slot":5204}' % (b + 400),
            "non-json-neighbour":
                'advisory-lock membership fingerprint=84f2957f69449a2b '
                'encoding=lunet-advisory-lock/membership/v1',
        }

    def test_generated_corpus_every_real_shape_is_integrity_green(self):
        # Every real shape, one file per shape, scanned clean: the strict
        # scan never fires on what the producers actually emit.
        lines = self.real_shape_lines()
        shapes = [name for name in lines if name != "non-json-neighbour"]
        self.assertEqual(len(shapes), 16, "every emitted JSON shape named")
        for name in shapes:
            d = self.dir.path / ("corpus-" + name)
            logs = d / "logs"
            logs.mkdir(parents=True)
            (logs / "n1.log").write_text(lines[name] + "\n")
            ctx = tool.SkipPolicy(allow=False)
            rows = tool.export_series(d, LIB, kinds="log-integrity",
                                      logs=[logs], ctx=ctx)
            self.assertEqual(ctx.count, 0, name)
            self.assertEqual(len(rows), 1, name)
            self.assertEqual(rows[0]["parse_failures"], 0, name)
            self.assertEqual(rows[0]["lines"], 1, name)

    def test_generated_corpus_flag_is_the_only_skip_path(self):
        # The corrupted variant of EVERY shape fails strict, and the
        # flag is the only path that gets past it (counted).
        lines = self.real_shape_lines()
        for name, text in lines.items():
            # corrupt: drop the closing brace (JSON-parse failure for
            # the JSON shapes; the neighbour is already a parse failure)
            corrupted = text if name == "non-json-neighbour" else text[:-1]
            d = self.dir.path / ("bad-" + name)
            logs = d / "logs"
            logs.mkdir(parents=True)
            (logs / "n1.log").write_text(corrupted + "\n")
            with self.assertRaises(ValueError, msg=name):
                tool.export_series(d, LIB, kinds="log-integrity",
                                   logs=[logs])
            ctx = tool.SkipPolicy(allow=True)
            rows = tool.export_series(d, LIB, kinds="log-integrity",
                                      logs=[logs], ctx=ctx)
            self.assertEqual(ctx.count, 1, name)
            self.assertEqual(rows[0]["skipped"], 1, name)
            self.assertEqual(rows[0]["lines"], 0, name)

    def test_integrity_reports_per_event_counts(self):
        lines = self.real_shape_lines()
        json_lines = [t for n, t in lines.items() if n != "non-json-neighbour"]
        d = self.dir.path / "events"
        logs = d / "logs"
        logs.mkdir(parents=True)
        (logs / "n1.log").write_text("\n".join(json_lines) + "\n")
        ctx = tool.SkipPolicy(allow=True)
        rows = tool.export_series(d, LIB, kinds="log-integrity",
                                  logs=[logs], ctx=ctx)
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["lines"], len(json_lines))
        self.assertEqual(row["parse_failures"], 0)
        self.assertEqual(row["events"]["heartbeat-commit"], 1)
        self.assertEqual(row["events"]["commit-in"], 1)
        self.assertEqual(row["events"]["leader-timeout-detect"], 1)
        self.assertEqual(row["events"]["election-wait-fire"], 1)
        self.assertEqual(row["events"]["nominate-out"], 1)
        self.assertEqual(row["events"]["nominate-in"], 1)
        self.assertEqual(row["events"]["lease-grant"], 1)
        self.assertEqual(row["events"]["forward-request"], 1)
        self.assertEqual(row["events"]["forward-not-leader"], 1)
        self.assertEqual(row["events"]["forward-response"], 1)
        self.assertEqual(row["events"]["forward-request-in"], 1)
        self.assertEqual(row["events"]["forward-response-in"], 1)
        self.assertEqual(row["events"]["late-ack"], 1)
        self.assertEqual(row["events"]["late-ack-forward"], 1)
        self.assertEqual(row["events"]["note"], 1)
        self.assertEqual(row["events"]["slot-frontier"], 1)
        self.assertEqual(len(row["events"]), 16)

    def test_integrity_counts_parse_failures_under_the_flag(self):
        lines = self.real_shape_lines()
        d = self.dir.path / "pf"
        logs = d / "logs"
        logs.mkdir(parents=True)
        # one real shape + the non-JSON neighbour + a memberless JSON
        # object (an event-shaped parse failure)
        (logs / "n1.log").write_text("\n".join([
            lines["heartbeat-commit"],
            lines["non-json-neighbour"],
            '{"ts":%d,"level":"INFO"}' % (self.BASE_MS + 2),
            lines["commit-in"].replace('"from":102,', '"from":102,'),
        ]) + "\n")
        ctx = tool.SkipPolicy(allow=True)
        rows = tool.export_series(d, LIB, kinds="log-integrity",
                                  logs=[logs], ctx=ctx)
        row = rows[0]
        self.assertEqual(row["lines"], 3, "three parsed lines")
        self.assertEqual(row["parse_failures"], 1, "the memberless object")
        self.assertEqual(row["events"]["heartbeat-commit"], 1)
        self.assertEqual(row["events"]["commit-in"], 1)
        self.assertEqual(row["skipped"], 1, "the neighbour, counted")


class LargeScaleTwinParity(unittest.TestCase):
    # Regression: the real-w1b dry run (56,385 records) drifted
    # in aof-noise gaps.mean_ms at the last repr digit — the tl twin's
    # naive accumulation vs the reference's compensated summation. At
    # ≥28,000 wire records with ns stamps ~1.789e18 (> 2^53), the py and
    # tl exports of aof-noise must be byte-identical.
    N_WIRE = 28_001
    BASE_NS = 1_789_248_826_514_115_648  # ~1.789e18, 256-aligned (double-exact)

    @classmethod
    def _gaps_ns(cls):
        # 0.1–10 ms ns-grain gaps plus a 5,008.914641 ms stall every 4096
        # records: tuned so naive left-to-right summation differs from
        # the compensated sum by several ulps of the mean (a fixture the
        # two algorithms agree on would make this regression vacuous).
        for i in range(1, cls.N_WIRE):
            g = 100_000 + (i * 2_654_435_761) % 9_900_000
            if i % 4096 == 0:
                g += 5_008_914_641
            yield g

    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(dir=REPO / ".tmp", prefix="large-parity-"))
        self.addCleanup(shutil.rmtree, self.dir, True)
        gaps = list(self._gaps_ns())
        f = tool.open_writer(self.dir / "w.aof", LIB)
        ns = self.BASE_NS
        for k in range(self.N_WIRE):
            if k:
                ns += gaps[k - 1]
            tool.append(f, envelope(1, ns, wire(4, 4, 1, 5)))
        tool.close(f)

    def test_aof_noise_exports_are_byte_identical(self):
        if LUAJIT is None or not TL_DRIVER.exists():
            self.skipTest("luajit + tools/tl-driver.lua required for the twin parity run")
        out_py = self.dir / "py.jsonl"
        out_tl = self.dir / "tl.jsonl"
        kinds = ["--kind", "aof-noise", "--hb-ms", "6000"]
        rc = tool.main(["prog", "--lib", str(LIB)] + kinds
                       + [str(self.dir), str(out_py)])
        self.assertEqual(rc, 0)
        proc = subprocess.run([LUAJIT, "-l", "tl", str(TL_DRIVER)] + kinds
                              + [str(self.dir), str(out_tl)],
                              cwd=REPO, env=dict(os.environ, LUA_PATH=TL_LUA_PATH),
                              capture_output=True, text=True)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        py_lines = out_py.read_text().splitlines()
        tl_lines = out_tl.read_text().splitlines()
        self.assertEqual(len(py_lines), 1, "1 aof-noise row")
        for i, (a, b) in enumerate(zip(py_lines, tl_lines)):
            self.assertEqual(a, b, "py/tl diverge at export line %d:\npy: %s\ntl: %s"
                             % (i, a[:200], b[:200]))
        self.assertEqual(len(tl_lines), len(py_lines))
        # The exported aof-noise mean is the compensated (Neumaier) sum
        # over the sorted gaps, and this fixture separates it from the
        # naive accumulation the tl twin shipped before the union
        # contract landed.
        noise = json.loads(py_lines[0])
        self.assertEqual(noise["gaps"]["count"], 28_000)
        gaps = sorted(g / 1e6 for g in self._gaps_ns())
        naive = 0.0
        total = corr = 0.0
        for v in gaps:
            naive += v
            t = total + v
            if abs(total) >= abs(v):
                corr += (total - t) + v
            else:
                corr += (v - t) + total
            total = t
        self.assertEqual(noise["gaps"]["mean_ms"], (total + corr) / len(gaps))
        self.assertNotEqual(noise["gaps"]["mean_ms"], naive / len(gaps),
                            "fixture no longer distinguishes naive from compensated")


if __name__ == "__main__":
    unittest.main()
