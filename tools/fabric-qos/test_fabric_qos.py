"""Unprivileged unit tests for sparknest-fabric-qos state checks and boot()."""
import copy
import importlib.machinery
import importlib.util
import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent


def load_tool():
    loader = importlib.machinery.SourceFileLoader(
        "sparknest_fabric_qos", str(HERE / "sparknest-fabric-qos")
    )
    spec = importlib.util.spec_from_loader("sparknest_fabric_qos", loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


def spark_original(netdev="enp1s0f0np0", **overrides):
    """ConnectX-7 factory defaults as saved by `apply` on a Spark."""
    s = {
        "netdev": netdev,
        "dcbx_os": True,
        "trust": "pcp",
        "pfc": ["0"] * 8,
        "buffers": ["1"] * 8,
        "sizes": ["0", "459360", "0", "0", "0", "0", "0", "0"],
        "app": {},
        "pause": {"autoneg": "off", "rx": "on", "tx": "on"},
    }
    s.update(overrides)
    return s


def full_tuned_dscp_entries(three_field=True):
    """All 64 DSCP entries matching `mlnx_qos --dscp2prio` + iproute2 `dcb -j`."""
    want = {18: 2, 26: 3, 48: 6}
    if three_field:
        return [[d, want.get(d, 0), " "] for d in range(64)]
    return [[d, want.get(d, 0)] for d in range(64)]


def spark_tuned(netdev="enp1s0f0np0", **overrides):
    """Spark port after `apply` (ConnectX-7 rounds 152576 -> 152352 in 288 B cells)."""
    s = {
        "netdev": netdev,
        "dcbx_os": True,
        "trust": "dscp",
        "pfc": ["0", "0", "1", "1", "0", "0", "0", "0"],
        "buffers": ["0", "0", "1", "2", "0", "0", "0", "0"],
        "sizes": ["152352", "152352", "152352", "0", "0", "0", "0", "0"],
        "app": {"dscp_prio": full_tuned_dscp_entries(three_field=True)},
        "pause": {"autoneg": "off", "rx": "off", "tx": "off"},
    }
    s.update(overrides)
    return s


def dodo_dec27_second_fn(netdev="enp1s0f0np0", **overrides):
    """State observed on enp1s0f0np0 on dodo (27 Dec) after boot tuned its
    sibling function enP2p1s0f0np0 first: shared PFC/buffers/sizes/pause are
    already tuned while this function's trust=pcp and DSCP table are still at
    factory defaults."""
    s = {
        "netdev": netdev,
        "dcbx_os": True,
        "trust": "pcp",
        "pfc": ["0", "0", "1", "1", "0", "0", "0", "0"],
        "buffers": ["0", "0", "1", "2", "0", "0", "0", "0"],
        "sizes": ["152352", "152352", "152352", "0", "0", "0", "0", "0"],
        "app": {},
        "pause": {"autoneg": "off", "rx": "off", "tx": "off"},
    }
    s.update(overrides)
    return s


def render_mlnx_qos(s):
    dcbx = "OS controlled" if s["dcbx_os"] else "Firmware controlled"
    return (
        f"DCBX mode: {dcbx}\n"
        f"Priority trust state: {s['trust']}\n"
        f"Receive buffer size (bytes): {','.join(s['sizes'])},max_buffer_size=2039616\n"
        f"Cable len: 7\n"
        f"PFC configuration:\n"
        f"\tpriority    0   1   2   3   4   5   6   7\n"
        f"\tenabled     {'   '.join(s['pfc'])}   \n"
        f"\tbuffer      {'   '.join(s['buffers'])}   \n"
    ).strip()


def render_ethtool_pause(netdev, pause):
    return (
        f"Pause parameters for {netdev}:\n"
        f"Autonegotiate:\t{pause['autoneg']}\n"
        f"RX:\t\t{pause['rx']}\n"
        f"TX:\t\t{pause['tx']}"
    )


class SharedPortNic:
    """Two PCIe functions of one ConnectX-7 physical port:
    pfc, buffers, sizes (288 B cell-rounded), and pause are shared;
    trust, DSCP table (app), and dcbx_os are per-function.
    """

    def __init__(
        self,
        ports=("enP2p1s0f0np0", "enp1s0f0np0"),
        sizes=("0", "459360", "0", "0", "0", "0", "0", "0"),
        shared=True,
        dscp_sets_trust=True,
    ):
        self.ports = tuple(ports)
        self.dscp_sets_trust = dscp_sets_trust
        self.fail_at = None
        self.mutations = 0
        self.log = []

        def make_reg():
            return {
                "pfc": ["0"] * 8,
                "buffers": ["1"] * 8,
                "sizes": list(sizes),
                "pause": {"autoneg": "off", "rx": "on", "tx": "on"},
            }

        shared_reg = make_reg()
        self.reg = {p: (shared_reg if shared else make_reg()) for p in self.ports}
        self.app = {p: {} for p in self.ports}
        self.trust = {p: "pcp" for p in self.ports}
        self.dcbx_os = {p: True for p in self.ports}

    def snapshot(self, netdev):
        r = self.reg[netdev]
        return {
            "netdev": netdev,
            "dcbx_os": self.dcbx_os[netdev],
            "trust": self.trust[netdev],
            "pfc": list(r["pfc"]),
            "buffers": list(r["buffers"]),
            "sizes": list(r["sizes"]),
            "app": (
                {"dscp_prio": [[d, p, " "] for d, p in sorted(self.app[netdev].items())]}
                if self.app[netdev]
                else {}
            ),
            "pause": dict(r["pause"]),
        }

    def run(self, *argv):
        if argv[0] == "mlnx_qos" and len(argv) == 3:
            return render_mlnx_qos(self.snapshot(argv[2]))
        if argv[:2] == ("ethtool", "-a"):
            return render_ethtool_pause(argv[2], self.reg[argv[2]]["pause"])
        if argv[0] == "dcb" and "show" in argv:
            netdev = argv[-1]
            app = self.snapshot(netdev)["app"]
            return json.dumps(app) if app else ""

        self.mutations += 1
        if self.fail_at == self.mutations:
            raise subprocess.TimeoutExpired(argv, 30)
        self.log.append(argv)

        if argv[:2] == ("ethtool", "-A"):
            netdev = argv[2]
            self.reg[netdev]["pause"] = {
                "autoneg": argv[4],
                "rx": argv[6],
                "tx": argv[8],
            }
        elif argv[:3] == ("dcb", "app", "flush"):
            netdev = argv[argv.index("dev") + 1]
            self.app[netdev].clear()
        elif argv[0] == "mlnx_qos" and "--buffer_size" in argv:
            netdev = argv[2]
            self.reg[netdev]["sizes"] = [
                str(int(x) // 288 * 288) for x in argv[-1].split(",")
            ]
        elif argv[0] == "mlnx_qos" and "--prio2buffer" in argv:
            netdev = argv[2]
            self.reg[netdev]["buffers"] = argv[-1].split(",")
        elif argv[0] == "mlnx_qos" and "--pfc" in argv:
            netdev = argv[2]
            self.reg[netdev]["pfc"] = argv[-1].split(",")
        elif argv[0] == "mlnx_qos" and "--trust" in argv:
            netdev = argv[2]
            self.trust[netdev] = argv[-1]
        elif argv[0] == "mlnx_qos" and any(a.startswith("--dscp2prio=set,") for a in argv):
            netdev = argv[2]
            for arg in argv[3:]:
                _, d, prio = arg.split("=")[1].split(",")
                self.app[netdev][int(d)] = int(prio)
            if self.dscp_sets_trust:
                self.trust[netdev] = "dscp"
        else:
            raise AssertionError(f"unexpected command: {argv!r}")
        return ""


class FabricQosBootTest(unittest.TestCase):
    def setUp(self):
        self.tool = load_tool()

    def run_boot_with_nic(self, nic, saved_by_port, port_names=None):
        """Run boot() end-to-end against a SharedPortNic (including state() and check())."""
        order = list(port_names) if port_names is not None else sorted(nic.ports)
        ports = [(p, f"roce{p[2:]}") for p in order]
        out = io.StringIO()
        exc = None
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            for name, content in saved_by_port.items():
                (state_dir / f"{name}.json").write_text(json.dumps(content))
            with mock.patch.object(self.tool, "STATE", state_dir), \
                    mock.patch.object(self.tool.os, "geteuid", return_value=0), \
                    mock.patch.object(self.tool, "run", side_effect=nic.run), \
                    mock.patch("sys.stdout", out):
                try:
                    self.tool.boot(ports)
                except (SystemExit, subprocess.SubprocessError) as e:
                    exc = e
        return exc, out.getvalue()

    def run_boot(self, ports, states_by_port, saved_files, post_apply_states=None):
        """Run boot() against mocked root euid, STATE dir, state(), and run()."""
        mutated = []
        current = {k: copy.deepcopy(v) for k, v in states_by_port.items()}
        after = post_apply_states or {}

        def fake_state(netdev):
            return copy.deepcopy(current[netdev])

        def fake_run(*argv):
            mutated.append(argv)
            if argv[0] == "mlnx_qos" and argv[1] == "-i" and "--pfc" in argv:
                netdev = argv[2]
                if netdev in after:
                    current[netdev] = copy.deepcopy(after[netdev])
            return ""

        out = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            for name, content in saved_files.items():
                p = state_dir / name
                if isinstance(content, Path):
                    p.symlink_to(content)
                elif isinstance(content, str):
                    p.write_text(content)
                else:
                    p.write_text(json.dumps(content))
            with mock.patch.object(self.tool, "STATE", state_dir), \
                    mock.patch.object(self.tool.os, "geteuid", return_value=0), \
                    mock.patch.object(self.tool, "state", side_effect=fake_state), \
                    mock.patch.object(self.tool, "run", side_effect=fake_run), \
                    mock.patch("sys.stdout", out):
                try:
                    self.tool.boot(ports)
                    exc = None
                except SystemExit as e:
                    exc = e
        return exc, out.getvalue(), mutated

    def run_check(self, ports, states_by_port, saved_files, via_main=False):
        """Run check() or main(['check']) against mocked STATE and state()."""
        out = io.StringIO()
        exc = None
        result = None
        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            for name, content in saved_files.items():
                p = state_dir / name
                p.write_text(content if isinstance(content, str) else json.dumps(content))
            with mock.patch.object(self.tool, "STATE", state_dir), \
                    mock.patch.object(self.tool, "state", side_effect=lambda n: copy.deepcopy(states_by_port[n])), \
                    mock.patch.object(self.tool, "fabric_ports", return_value=list(ports)), \
                    mock.patch("sys.stdout", out):
                try:
                    if via_main:
                        self.tool.main(["check"])
                    else:
                        result = self.tool.check(ports)
                except SystemExit as e:
                    exc = e
        return exc, result, out.getvalue()

    # --- Real shared-register two-function sequence & abort/rerun recovery ---

    def test_shared_register_sorted_boot_reapplies_both_functions(self):
        """Real Spark reboot sequence: enP2p1s0f0np0 and enp1s0f0np0 share
        physical PFC/buffer/pause registers; boot() processes sorted order
        (enP2p1s0f0np0 first, then enp1s0f0np0) and tunes both cleanly."""
        self.assertEqual(
            sorted(("enp1s0f0np0", "enP2p1s0f0np0")),
            ["enP2p1s0f0np0", "enp1s0f0np0"],
        )
        nic = SharedPortNic()
        saved = {p: nic.snapshot(p) for p in nic.ports}

        exc, out = self.run_boot_with_nic(nic, saved)
        self.assertIsNone(exc)
        self.assertIn("enP2p1s0f0np0: not tuned (trust, pfc, buffers, sizes, pause, dscp_prio); reapplying", out)
        # After enP2p1s0f0np0 runs, shared PFC/buffers/sizes/pause are already tuned
        # when enp1s0f0np0 is read, leaving only its per-function trust and DSCP untuned.
        self.assertIn("enp1s0f0np0: not tuned (trust, dscp_prio); reapplying", out)
        self.assertEqual(out.count("=> tuned"), 2)
        for p in nic.ports:
            self.assertTrue(self.tool.tuned(nic.snapshot(p)), p)

        # Second boot run is an idempotent 0-mutation no-op.
        before = nic.mutations
        exc2, out2 = self.run_boot_with_nic(nic, saved)
        self.assertIsNone(exc2)
        self.assertEqual(nic.mutations, before)
        self.assertIn("enP2p1s0f0np0: tuned", out2)
        self.assertIn("enp1s0f0np0: tuned", out2)

    def test_shared_register_late_second_function_recovers_on_next_boot(self):
        """First run sees only enP2p1s0f0np0 (tunes it, reports missing
        enp1s0f0np0 and exits non-zero); second run sees both functions and
        exits 0."""
        nic = SharedPortNic()
        saved = {p: nic.snapshot(p) for p in nic.ports}

        exc1, out1 = self.run_boot_with_nic(nic, saved, port_names=["enP2p1s0f0np0"])
        self.assertIsInstance(exc1, SystemExit)
        self.assertIn("enp1s0f0np0", str(exc1))
        self.assertIn("rm ", str(exc1))
        self.assertNotIn("rollback", str(exc1))
        self.assertIn("enp1s0f0np0: saved state present, but port is missing or down; not tuned", out1)
        self.assertTrue(self.tool.tuned(nic.snapshot("enP2p1s0f0np0")))
        self.assertFalse(self.tool.tuned(nic.snapshot("enp1s0f0np0")))
        self.assertEqual(nic.snapshot("enp1s0f0np0"), dodo_dec27_second_fn("enp1s0f0np0"))

        exc2, out2 = self.run_boot_with_nic(nic, saved)
        self.assertIsNone(exc2)
        self.assertIn("enP2p1s0f0np0: tuned", out2)
        self.assertIn("enp1s0f0np0: not tuned (trust, dscp_prio); reapplying", out2)
        self.assertEqual(out2.count("=> tuned"), 2)
        for p in nic.ports:
            self.assertTrue(self.tool.tuned(nic.snapshot(p)), p)

    def test_abort_after_every_apply_step_recovers_on_rerun(self):
        """Aborting mid-apply at any of the 14 mutating steps across the two
        shared-register functions recovers cleanly on the next boot() run."""
        for dscp_sets_trust in (True, False):
            for fail_step in range(1, 15):
                with self.subTest(dscp_sets_trust=dscp_sets_trust, fail_step=fail_step):
                    nic = SharedPortNic(dscp_sets_trust=dscp_sets_trust)
                    saved = {p: nic.snapshot(p) for p in nic.ports}

                    nic.fail_at = fail_step
                    exc1, _ = self.run_boot_with_nic(nic, saved)
                    self.assertIsInstance(exc1, subprocess.TimeoutExpired)

                    nic.fail_at = None
                    exc2, out2 = self.run_boot_with_nic(nic, saved)
                    self.assertIsNone(exc2, f"rerun refused after abort at step {fail_step}: {out2}")
                    self.assertEqual(out2.count("=> tuned"), 2)
                    for p in nic.ports:
                        self.assertTrue(self.tool.tuned(nic.snapshot(p)), p)

                    # Third run is a 0-mutation no-op.
                    before = nic.mutations
                    exc3, _ = self.run_boot_with_nic(nic, saved)
                    self.assertIsNone(exc3)
                    self.assertEqual(nic.mutations, before)

    def test_firmware_changed_default_buffer_sizes_reapply_both_ports(self):
        """NIC firmware changing the default receive buffer size (still using
        only buffer 1) must still match the saved original and tune both ports."""
        baseline = SharedPortNic(sizes=("0", "459360", "0", "0", "0", "0", "0", "0"))
        saved = {p: baseline.snapshot(p) for p in baseline.ports}

        for new_sizes in (
            ("0", "459072", "0", "0", "0", "0", "0", "0"),
            ("0", "459648", "0", "0", "0", "0", "0", "0"),
            ("0", "524160", "0", "0", "0", "0", "0", "0"),
        ):
            with self.subTest(new_sizes=new_sizes):
                nic = SharedPortNic(sizes=new_sizes)
                exc, out = self.run_boot_with_nic(nic, saved)
                self.assertIsNone(exc, out)
                self.assertEqual(out.count("=> tuned"), 2)
                for p in nic.ports:
                    self.assertTrue(self.tool.tuned(nic.snapshot(p)), p)

    # --- Unified check() and boot() rules ---

    def test_check_and_boot_agree_on_equal_thirds_other_than_saved_third(self):
        """Three equal positive buffers in slots 0..2 (e.g. 150048x3) must be
        treated identically by check() and boot()."""
        saved = spark_original()
        for size in ("131040", "150048", "152352", "152576"):
            with self.subTest(size=size):
                now = spark_tuned(sizes=[size, size, size, "0", "0", "0", "0", "0"])
                self.assertTrue(self.tool.tuned(now))
                self.assertEqual(self.tool.policy_mismatches(now), {})

                exc, out, mutated = self.run_boot(
                    [("enp1s0f0np0", "rocep1s0f0")],
                    {"enp1s0f0np0": now},
                    {"enp1s0f0np0.json": saved},
                )
                self.assertIsNone(exc)
                self.assertEqual(mutated, [])
                self.assertIn("enp1s0f0np0: tuned", out)
                self.assertIn("=> tuned", out)

    def test_check_and_boot_agree_across_state_matrix(self):
        """check()'s tuned() predicate and boot()'s no-op check share one rule."""
        saved = spark_original()
        cases = [
            (spark_tuned(), True),
            (spark_tuned(sizes=["150048", "150048", "150048", "0", "0", "0", "0", "0"]), True),
            (dodo_dec27_second_fn(), False),
            (spark_original(), False),
            (spark_tuned(dcbx_os=False), False),
            (spark_tuned(pause={"autoneg": "on", "rx": "off", "tx": "off"}), False),
            (spark_tuned(sizes=["152352", "152352", "152064", "0", "0", "0", "0", "0"]), False),
            (spark_tuned(sizes=["229376", "229376", "0", "0", "0", "0", "0", "0"]), False),
            (spark_tuned(app={"dscp_prio": [[10, 1], [18, 2], [26, 3], [48, 6]]}), False),
        ]
        for now, expected_tuned in cases:
            with self.subTest(expected_tuned=expected_tuned, sizes=now["sizes"], trust=now["trust"]):
                self.assertEqual(self.tool.tuned(now), expected_tuned)
                exc, out, mutated = self.run_boot(
                    [("enp1s0f0np0", "rocep1s0f0")],
                    {"enp1s0f0np0": now},
                    {"enp1s0f0np0.json": saved},
                    post_apply_states={"enp1s0f0np0": spark_tuned()},
                )
                if expected_tuned:
                    self.assertIsNone(exc)
                    self.assertEqual(mutated, [])
                    self.assertIn("enp1s0f0np0: tuned", out)
                else:
                    self.assertNotIn("enp1s0f0np0: tuned", out)

    def test_check_handles_unusual_dcb_entries_without_traceback(self):
        """Malformed or unexpected `dcb -j app show` entries must report NOT tuned
        cleanly in check() instead of crashing with a traceback."""
        nic = SharedPortNic()
        bad_apps = [
            {"dscp_prio": [[18, 2, " ", "x"]]},
            {"dscp_prio": [[18]]},
            {"dscp_prio": [[18, 2, None]]},
            {"dscp_prio": [[18, 2], [18, 5]]},
            {"dscp_prio": [[64, 2]]},
            {"dscp_prio": "not-a-list"},
        ]
        for bad_app in bad_apps:
            with self.subTest(bad_app=bad_app):
                def fake_run(*argv, payload=bad_app):
                    if argv[0] == "dcb":
                        return json.dumps(payload)
                    return nic.run(*argv)

                out = io.StringIO()
                with mock.patch.object(self.tool, "run", side_effect=fake_run), \
                        mock.patch("sys.stdout", out):
                    self.tool.check([("enp1s0f0np0", "rocep1s0f0")])
                text = out.getvalue()
                self.assertIn("dscp=INVALID(", text)
                self.assertIn("=> NOT tuned", text)

    # --- Recorded dodo Dec 27 state, tuned/original, and single-field combinations ---

    def test_dodo_dec27_second_fn_state_reapplies_cleanly(self):
        saved = spark_original()
        now = dodo_dec27_second_fn()
        self.assertEqual(list(self.tool.policy_mismatches(now)), ["trust", "dscp_prio"])
        self.assertEqual(self.tool.policy_mismatches(now, saved), {})

        exc, out, mutated = self.run_boot(
            [("enp1s0f0np0", "rocep1s0f0")],
            {"enp1s0f0np0": now},
            {"enp1s0f0np0.json": saved},
            post_apply_states={"enp1s0f0np0": spark_tuned()},
        )
        self.assertIsNone(exc)
        self.assertIn("enp1s0f0np0: not tuned (trust, dscp_prio); reapplying", out)
        self.assertIn("=> tuned", out)
        self.assertEqual(mutated[0], ("ethtool", "-A", "enp1s0f0np0", "autoneg", "off", "rx", "off", "tx", "off"))
        self.assertEqual(mutated[1], ("mlnx_qos", "-i", "enp1s0f0np0", "--buffer_size", "152576,152576,152576,0,0,0,0,0"))
        self.assertEqual(mutated[2], ("mlnx_qos", "-i", "enp1s0f0np0", "--prio2buffer", "0,0,1,2,0,0,0,0"))
        self.assertEqual(mutated[3], ("dcb", "app", "flush", "dev", "enp1s0f0np0", "dscp-prio"))
        self.assertEqual(mutated[4][:3], ("mlnx_qos", "-i", "enp1s0f0np0"))
        self.assertIn("--dscp2prio=set,18,2", mutated[4])
        self.assertIn("--dscp2prio=set,26,3", mutated[4])
        self.assertIn("--dscp2prio=set,48,6", mutated[4])
        self.assertEqual(mutated[5], ("mlnx_qos", "-i", "enp1s0f0np0", "--trust", "dscp"))
        self.assertEqual(mutated[6], ("mlnx_qos", "-i", "enp1s0f0np0", "--pfc", "0,0,1,1,0,0,0,0"))

    def test_already_tuned_variants_are_idempotent_noop(self):
        saved = spark_original()
        for now in (
            spark_tuned(),
            spark_tuned(
                sizes=["152576", "152576", "152576", "0", "0", "0", "0", "0"],
                app={"dscp_prio": [[18, 2], [26, 3], [48, 6]]},
            ),
            spark_tuned(
                app={"eth_prio": [[35093, 3]], "dscp_prio": full_tuned_dscp_entries(True)}
            ),
        ):
            with self.subTest(sizes=now["sizes"], app_keys=sorted(now["app"].keys())):
                self.assertTrue(self.tool.tuned(now))
                exc, out, mutated = self.run_boot(
                    [("enp1s0f0np0", "rocep1s0f0")],
                    {"enp1s0f0np0": now},
                    {"enp1s0f0np0.json": saved},
                )
                self.assertIsNone(exc)
                self.assertEqual(mutated, [])
                self.assertIn("enp1s0f0np0: tuned", out)

    def test_untouched_saved_original_reapplies(self):
        saved = spark_original()
        for now in (
            spark_original(),
            spark_original(app={"dscp_prio": [[d, 0, " "] for d in range(64)]}),
        ):
            self.assertFalse(self.tool.tuned(now))
            self.assertEqual(self.tool.policy_mismatches(now, saved), {})
            exc, out, mutated = self.run_boot(
                [("enp1s0f0np0", "rocep1s0f0")],
                {"enp1s0f0np0": now},
                {"enp1s0f0np0.json": saved},
                post_apply_states={"enp1s0f0np0": spark_tuned()},
            )
            self.assertIsNone(exc)
            self.assertIn("reapplying", out)
            self.assertEqual(len(mutated), 7)

    def test_mixed_tuned_and_original_combinations_reapply(self):
        """Any mix of tuned and saved-original fields (including an admin
        reverting one field back to original) reapplies cleanly."""
        saved = spark_original()
        cases = [
            ("tuned trust + original rest", spark_original(trust="dscp")),
            ("partial DSCP (18 only)", dodo_dec27_second_fn(app={"dscp_prio": [[18, 2, " "]]})),
            ("partial DSCP (18,26 missing 48)", dodo_dec27_second_fn(app={"dscp_prio": [[18, 2], [26, 3]]})),
            ("all tuned except DSCP 48 reset to 0", spark_tuned(app={"dscp_prio": [[18, 2], [26, 3], [48, 0]]})),
            ("all tuned except PFC reverted to original", spark_tuned(pfc=saved["pfc"])),
            ("all tuned except trust reverted to original", spark_tuned(trust=saved["trust"])),
            ("all tuned except sizes reverted to original", spark_tuned(sizes=saved["sizes"])),
            ("all tuned except pause reverted to original", spark_tuned(pause=saved["pause"])),
            ("dodo state with reset pause", dodo_dec27_second_fn(pause=saved["pause"])),
        ]
        for label, now in cases:
            with self.subTest(label=label):
                self.assertFalse(self.tool.tuned(now))
                self.assertEqual(self.tool.policy_mismatches(now, saved), {})
                exc, out, mutated = self.run_boot(
                    [("enp1s0f0np0", "rocep1s0f0")],
                    {"enp1s0f0np0": now},
                    {"enp1s0f0np0.json": saved},
                    post_apply_states={"enp1s0f0np0": spark_tuned()},
                )
                self.assertIsNone(exc)
                self.assertIn("reapplying", out)
                self.assertEqual(len(mutated), 7)

    def test_saved_original_with_preexisting_dscp_mappings(self):
        saved = spark_original(app={"dscp_prio": [[7, 4]]})
        # Untouched original (3-field format) -> allowed to reapply.
        self.assertEqual(
            self.tool.policy_mismatches(spark_original(app={"dscp_prio": [[7, 4, " "]]}), saved),
            {},
        )
        # Wiped DSCP table -> 7->0 matches tuned, 18/26/48->0 match saved -> allowed.
        self.assertEqual(self.tool.policy_mismatches(spark_original(app={}), saved), {})
        # Hybrid: our DSCPs plus original 7->4 -> allowed (reapplies to clear 7->4).
        hybrid = spark_tuned(app={"dscp_prio": [[7, 4], [18, 2], [26, 3], [48, 6]]})
        self.assertFalse(self.tool.tuned(hybrid))
        self.assertEqual(self.tool.policy_mismatches(hybrid, saved), {})
        # Fully tuned (7->0) -> tuned.
        self.assertTrue(self.tool.tuned(spark_tuned()))
        # Foreign prio on DSCP 7 (neither 4 nor 0) -> foreign!
        foreign = self.tool.policy_mismatches(spark_original(app={"dscp_prio": [[7, 5]]}), saved)
        self.assertEqual(foreign, {"dscp_prio": "7->5"})

    def test_missing_saved_state_leaves_port_untouched(self):
        exc, out, mutated = self.run_boot(
            [("enp1s0f0np0", "rocep1s0f0")],
            {"enp1s0f0np0": dodo_dec27_second_fn()},
            {},
        )
        self.assertIsNone(exc)
        self.assertEqual(mutated, [])
        self.assertIn("no saved state (never applied here); leaving it", out)

    # --- Negative / fail-closed tests on EVERY field ---

    def test_refuses_foreign_state_on_every_field_without_mutating(self):
        saved_default = spark_original()
        saved_dscp_orig = spark_original(trust="dscp")
        saved_dscp18_orig = spark_original(app={"dscp_prio": [[18, 5]]})

        foreign_cases = [
            # dcbx_os
            ("firmware DCBX on tuned base", spark_tuned(dcbx_os=False), saved_default, "dcbx_os=False"),
            ("firmware DCBX on mixed base", dodo_dec27_second_fn(dcbx_os=False), saved_default, "dcbx_os=False"),
            # trust
            ("unknown trust mode", dodo_dec27_second_fn(trust="vlan"), saved_default, "trust='vlan'"),
            ("pcp trust when saved original was dscp", spark_tuned(trust="pcp"), saved_dscp_orig, "trust='pcp'"),
            # pfc
            ("cuteafd pfc 00010000", dodo_dec27_second_fn(pfc=["0", "0", "0", "1", "0", "0", "0", "0"]), saved_default, "pfc=00010000"),
            ("pfc prio 2 only 00100000", dodo_dec27_second_fn(pfc=["0", "0", "1", "0", "0", "0", "0", "0"]), saved_default, "pfc=00100000"),
            ("pfc extra prio 7", spark_tuned(pfc=["0", "0", "1", "1", "0", "0", "0", "1"]), saved_default, "pfc=00110001"),
            # buffers
            ("cuteafd buffers 00010000", dodo_dec27_second_fn(buffers=["0", "0", "0", "1", "0", "0", "0", "0"]), saved_default, "buffers=00010000"),
            ("shared lossless buffer 00110000", spark_tuned(buffers=["0", "0", "1", "1", "0", "0", "0", "0"]), saved_default, "buffers=00110000"),
            ("arbitrary buffers 01234567", dodo_dec27_second_fn(buffers=list("01234567")), saved_default, "buffers=01234567"),
            # sizes (foreign buffer splits & malformed)
            ("cuteafd 2-way buffer split on tuned base", spark_tuned(sizes=["229376", "229376", "0", "0", "0", "0", "0", "0"]), saved_default, "sizes=229376,229376"),
            ("4-way buffer split (buf 3 nonzero)", spark_tuned(sizes=["152352", "152352", "152352", "288", "0", "0", "0", "0"]), saved_default, "sizes=152352,152352,152352,288"),
            ("unequal 3-way buffer sizes", dodo_dec27_second_fn(sizes=["152352", "152352", "152064", "0", "0", "0", "0", "0"]), saved_default, "sizes=152352,152352,152064"),
            ("different single buffer slot", spark_original(sizes=["0", "0", "459360", "0", "0", "0", "0", "0"]), saved_default, "sizes=0,0,459360"),
            ("all-zero buffer sizes", dodo_dec27_second_fn(sizes=["0"] * 8), saved_default, "sizes=0,0,0,0,0,0,0,0"),
            ("malformed sizes length", dodo_dec27_second_fn(sizes=["152352", "152352", "152352"]), saved_default, "sizes="),
            # pause
            ("asymmetric global pause rx=on tx=off", dodo_dec27_second_fn(pause={"autoneg": "off", "rx": "on", "tx": "off"}), saved_default, "pause="),
            ("foreign pause autoneg=on", spark_tuned(pause={"autoneg": "on", "rx": "off", "tx": "off"}), saved_default, "pause="),
            ("malformed pause extra key", spark_tuned(pause={"autoneg": "off", "rx": "off", "tx": "off", "extra": "on"}), saved_default, "extra"),
            # dscp_prio: wrong priority on our DSCPs
            ("foreign prio on DSCP 18 (mixed)", dodo_dec27_second_fn(app={"dscp_prio": [[18, 5]]}), saved_default, "18->5"),
            ("foreign prio on DSCP 18 (tuned base)", spark_tuned(app={"dscp_prio": [[18, 3], [26, 3], [48, 6]]}), saved_default, "18->3"),
            ("foreign prio on DSCP 26", spark_tuned(app={"dscp_prio": [[18, 2], [26, 4], [48, 6]]}), saved_default, "26->4"),
            ("foreign prio on DSCP 48", spark_tuned(app={"dscp_prio": [[18, 2], [26, 3], [48, 7]]}), saved_default, "48->7"),
            # dscp_prio: extra unexpected DSCP mapping
            ("extra foreign DSCP 10->1 on tuned base", spark_tuned(app={"dscp_prio": [[10, 1], [18, 2], [26, 3], [48, 6]]}), saved_default, "10->1"),
            ("extra foreign DSCP 46->5 on mixed base", dodo_dec27_second_fn(app={"dscp_prio": [[46, 5]]}), saved_default, "46->5"),
            # dscp_prio: saved non-zero overwritten with 0 (neither saved 5 nor ours 2)
            ("DSCP 18 reset to 0 when saved was 5", spark_original(app={}), saved_dscp18_orig, "18->0"),
            # dscp_prio: duplicate conflicting / out-of-range / malformed entries
            ("conflicting duplicate DSCP 18 entries", spark_tuned(app={"dscp_prio": [[18, 2], [18, 5], [26, 3], [48, 6]]}), saved_default, "dscp_prio="),
            ("out-of-range DSCP 64", dodo_dec27_second_fn(app={"dscp_prio": [[64, 2]]}), saved_default, "dscp_prio="),
            ("out-of-range priority 8", dodo_dec27_second_fn(app={"dscp_prio": [[18, 8]]}), saved_default, "dscp_prio="),
            ("malformed 4-field DSCP entry", dodo_dec27_second_fn(app={"dscp_prio": [[18, 2, " ", "x"]]}), saved_default, "dscp_prio="),
            # Full cuteafd fabric-lossless policy
            (
                "cuteafd fabric-lossless policy",
                spark_tuned(
                    pfc=["0", "0", "0", "1", "0", "0", "0", "0"],
                    buffers=["0", "0", "0", "1", "0", "0", "0", "0"],
                    sizes=["229376", "229376", "0", "0", "0", "0", "0", "0"],
                    app={"dscp_prio": [[26, 3], [48, 6]]},
                ),
                saved_default,
                "pfc=00010000",
            ),
        ]

        for label, now, saved, expected_detail in foreign_cases:
            with self.subTest(label=label):
                foreign = self.tool.policy_mismatches(now, saved)
                self.assertTrue(foreign, f"expected foreign mismatch for {label}")
                rendered = "; ".join(f"{k}={v}" for k, v in foreign.items())
                self.assertIn(expected_detail, rendered)
                exc, out, mutated = self.run_boot(
                    [("enp1s0f0np0", "rocep1s0f0")],
                    {"enp1s0f0np0": now},
                    {"enp1s0f0np0.json": saved},
                )
                self.assertIsInstance(exc, SystemExit)
                self.assertIn("enp1s0f0np0", str(exc))
                self.assertEqual(mutated, [], f"must not mutate on foreign state ({label})")
                self.assertIn("neither tuned nor its saved original", out)
                self.assertIn(expected_detail, out)

    def test_refuses_partial_or_corrupt_saved_state_without_mutating(self):
        good_saved = spark_original()
        bad_saved_cases = [
            ("corrupt JSON", "{not valid json"),
            ("non-object JSON", "[]"),
            ("wrong netdev", {**good_saved, "netdev": "other0"}),
            ("missing trust", {k: v for k, v in good_saved.items() if k != "trust"}),
            ("missing pfc", {k: v for k, v in good_saved.items() if k != "pfc"}),
            ("missing buffers", {k: v for k, v in good_saved.items() if k != "buffers"}),
            ("missing sizes", {k: v for k, v in good_saved.items() if k != "sizes"}),
            ("missing pause", {k: v for k, v in good_saved.items() if k != "pause"}),
            ("missing app", {k: v for k, v in good_saved.items() if k != "app"}),
            ("saved dcbx_os false", {**good_saved, "dcbx_os": False}),
            ("saved buffer total too small", {**good_saved, "sizes": ["65536"] + ["0"] * 7}),
            ("partial pause dict", {**good_saved, "pause": {"rx": "on", "tx": "on"}}),
            ("symlink saved state", Path("/etc/hosts")),
            ("broken symlink saved state", Path("/nonexistent/sparknest-test-target")),
        ]
        for label, bad_saved in bad_saved_cases:
            with self.subTest(label=label):
                exc, out, mutated = self.run_boot(
                    [("enp1s0f0np0", "rocep1s0f0")],
                    {"enp1s0f0np0": dodo_dec27_second_fn()},
                    {"enp1s0f0np0.json": bad_saved},
                )
                self.assertIsInstance(exc, SystemExit)
                self.assertIn("enp1s0f0np0", str(exc))
                self.assertEqual(mutated, [])
                self.assertIn("invalid saved state", out)

    def test_multi_port_refuses_foreign_port_while_reapplying_valid_port(self):
        saved0 = spark_original("enP2p1s0f0np0")
        saved1 = spark_original("enp1s0f0np0")
        foreign0 = dodo_dec27_second_fn("enP2p1s0f0np0", pfc=["0", "0", "0", "1", "0", "0", "0", "0"])
        untuned1 = dodo_dec27_second_fn("enp1s0f0np0")
        exc, out, mutated = self.run_boot(
            [("enP2p1s0f0np0", "roceP2p1s0f0"), ("enp1s0f0np0", "rocep1s0f0")],
            {"enP2p1s0f0np0": foreign0, "enp1s0f0np0": untuned1},
            {"enP2p1s0f0np0.json": saved0, "enp1s0f0np0.json": saved1},
            post_apply_states={"enp1s0f0np0": spark_tuned("enp1s0f0np0")},
        )
        self.assertIsInstance(exc, SystemExit)
        self.assertIn("enP2p1s0f0np0", str(exc))
        self.assertNotIn("enp1s0f0np0", str(exc))
        self.assertEqual(len(mutated), 7)
        self.assertFalse(any("enP2p1s0f0np0" in cmd for cmd in mutated))
        self.assertTrue(all("enp1s0f0np0" in cmd for cmd in mutated))
        self.assertIn("enP2p1s0f0np0: neither tuned nor its saved original (pfc=00010000)", out)
        self.assertIn("enp1s0f0np0: not tuned (trust, dscp_prio); reapplying", out)

    def test_boot_requires_root(self):
        with mock.patch.object(self.tool.os, "geteuid", return_value=1000), \
                mock.patch.object(self.tool, "run") as mock_run:
            with self.assertRaises(SystemExit) as ctx:
                self.tool.boot([("enp1s0f0np0", "rocep1s0f0")])
        self.assertIn("root", str(ctx.exception))
        mock_run.assert_not_called()

    def test_tuned_helper_rejects_bad_sizes_dcbx_and_foreign_dscp(self):
        self.assertTrue(self.tool.tuned(spark_tuned()))
        self.assertFalse(self.tool.tuned(dodo_dec27_second_fn()))
        self.assertFalse(self.tool.tuned(spark_tuned(dcbx_os=False)))
        self.assertFalse(self.tool.tuned(spark_tuned(sizes=["229376", "229376", "0", "0", "0", "0", "0", "0"])))
        self.assertFalse(self.tool.tuned(spark_tuned(pause={"autoneg": "on", "rx": "off", "tx": "off"})))
        self.assertFalse(self.tool.tuned(spark_tuned(app={"dscp_prio": [[10, 1], [18, 2], [26, 3], [48, 6]]})))
        self.assertFalse(self.tool.tuned(spark_tuned(app={"dscp_prio": [[18, 2], [18, 5], [26, 3], [48, 6]]})))

    # --- Missing/down saved ports (#1513) ---

    def test_boot_missing_saved_port_tunes_present_port_and_names_file_deletion(self):
        """boot() tunes present ports first, names missing saved port(s) and
        exits non-zero advising state-file removal (not rollback), and reports
        refused + missing ports together."""
        exc, out, mutated = self.run_boot(
            [("enP2p1s0f0np0", "roceP2p1s0f0")],
            {"enP2p1s0f0np0": spark_original("enP2p1s0f0np0")},
            {
                "enP2p1s0f0np0.json": spark_original("enP2p1s0f0np0"),
                "enp1s0f0np0.json": spark_original("enp1s0f0np0"),
            },
            post_apply_states={"enP2p1s0f0np0": spark_tuned("enP2p1s0f0np0")},
        )
        self.assertIsInstance(exc, SystemExit)
        self.assertIn("enp1s0f0np0", str(exc))
        self.assertNotIn("enP2p1s0f0np0", str(exc))
        self.assertIn("/<iface>.json", str(exc))
        self.assertNotIn("rollback", str(exc))
        self.assertEqual(len(mutated), 7)
        self.assertTrue(all("enP2p1s0f0np0" in cmd for cmd in mutated))
        self.assertIn("enp1s0f0np0: saved state present, but port is missing or down; not tuned", out)

        exc2, _, mutated2 = self.run_boot(
            [("enP2p1s0f0np0", "roceP2p1s0f0"), ("enp1s0f0np0", "rocep1s0f0")],
            {
                "enP2p1s0f0np0": dodo_dec27_second_fn("enP2p1s0f0np0", pfc=["0", "0", "0", "1", "0", "0", "0", "0"]),
                "enp1s0f0np0": spark_original("enp1s0f0np0"),
            },
            {
                "enP2p1s0f0np0.json": spark_original("enP2p1s0f0np0"),
                "enp1s0f0np0.json": spark_original("enp1s0f0np0"),
                "enp2s0f0np0.json": spark_original("enp2s0f0np0"),
            },
            post_apply_states={"enp1s0f0np0": spark_tuned("enp1s0f0np0")},
        )
        self.assertIsInstance(exc2, SystemExit)
        self.assertIn("enP2p1s0f0np0", str(exc2))
        self.assertIn("enp2s0f0np0", str(exc2))
        self.assertNotIn("enp1s0f0np0", str(exc2))
        self.assertEqual(len(mutated2), 7)
        self.assertTrue(all("enp1s0f0np0" in cmd for cmd in mutated2))

    def test_boot_scans_state_after_tuning_and_checks_post_boot_status(self):
        """A STATE listing error runs after present ports are tuned; boot()
        also fails if a saved port remains untuned after reapplying, while
        ignoring unapplied ports without saved state."""
        with mock.patch.object(self.tool, "saved_ports", side_effect=OSError("dir unreadable")):
            exc, _, mutated = self.run_boot(
                [("enP2p1s0f0np0", "roceP2p1s0f0")],
                {"enP2p1s0f0np0": spark_original("enP2p1s0f0np0")},
                {"enP2p1s0f0np0.json": spark_original("enP2p1s0f0np0")},
                post_apply_states={"enP2p1s0f0np0": spark_tuned("enP2p1s0f0np0")},
            )
        self.assertIsInstance(exc, SystemExit)
        self.assertIn("cannot list", str(exc))
        self.assertEqual(len(mutated), 7)

        # Saved port still untuned after set_policy -> boot() fails on check().
        exc2, out2, mutated2 = self.run_boot(
            [("enp1s0f0np0", "rocep1s0f0")],
            {"enp1s0f0np0": spark_original("enp1s0f0np0")},
            {"enp1s0f0np0.json": spark_original("enp1s0f0np0")},
        )
        self.assertIsInstance(exc2, SystemExit)
        self.assertEqual(len(mutated2), 7)
        self.assertIn("=> NOT tuned", out2)

        # Saved port tuned + unapplied port untuned -> boot() succeeds.
        exc3, out3, _ = self.run_boot(
            [("enP2p1s0f0np0", "roceP2p1s0f0"), ("enp1s0f0np0", "rocep1s0f0")],
            {"enP2p1s0f0np0": spark_tuned("enP2p1s0f0np0"), "enp1s0f0np0": spark_original("enp1s0f0np0")},
            {"enP2p1s0f0np0.json": spark_original("enP2p1s0f0np0")},
        )
        self.assertIsNone(exc3, out3)

    def test_boot_all_saved_ports_missing_and_empty_state(self):
        exc, out, mutated = self.run_boot(
            [],
            {},
            {
                "enP2p1s0f0np0.json": spark_original("enP2p1s0f0np0"),
                "enp1s0f0np0.json": spark_original("enp1s0f0np0"),
            },
        )
        self.assertIsInstance(exc, SystemExit)
        self.assertIn("enP2p1s0f0np0", str(exc))
        self.assertIn("enp1s0f0np0", str(exc))
        self.assertEqual(mutated, [])
        self.assertEqual(out.count("missing or down; not tuned"), 2)

        exc_empty, _, _ = self.run_boot([], {}, {})
        self.assertIsInstance(exc_empty, SystemExit)
        self.assertIn("no active RoCE port", str(exc_empty))

    def test_boot_and_check_ignore_restored_archives_and_non_json(self):
        saved_files = {
            "enP2p1s0f0np0.json": spark_original("enP2p1s0f0np0"),
            "enp1s0f0np0.restored.1735300000000.json": spark_original("enp1s0f0np0"),
            "README.txt": "note",
        }
        exc, out, mutated = self.run_boot(
            [("enP2p1s0f0np0", "roceP2p1s0f0")],
            {"enP2p1s0f0np0": spark_tuned("enP2p1s0f0np0")},
            saved_files,
        )
        self.assertIsNone(exc, out)
        self.assertEqual(mutated, [])

        exc_chk, _, out_chk = self.run_check(
            [("enP2p1s0f0np0", "roceP2p1s0f0")],
            {"enP2p1s0f0np0": spark_tuned("enP2p1s0f0np0")},
            saved_files,
            via_main=True,
        )
        self.assertIsNone(exc_chk, out_chk)
        self.assertNotIn("MISSING", out_chk)

    def test_check_reports_missing_and_untuned_ports_and_exits_nonzero(self):
        saved_both = {
            "enP2p1s0f0np0.json": spark_original("enP2p1s0f0np0"),
            "enp1s0f0np0.json": spark_original("enp1s0f0np0"),
        }
        tuned_states = {
            "enP2p1s0f0np0": spark_tuned("enP2p1s0f0np0"),
            "enp1s0f0np0": spark_tuned("enp1s0f0np0"),
        }

        # Missing saved port -> MISSING => NOT tuned and exit 1.
        exc, _, out = self.run_check(
            [("enP2p1s0f0np0", "roceP2p1s0f0")], tuned_states, saved_both, via_main=True
        )
        self.assertIsInstance(exc, SystemExit)
        self.assertEqual(exc.code, 1)
        self.assertIn("enP2p1s0f0np0 (roceP2p1s0f0):", out)
        self.assertIn("enp1s0f0np0: MISSING (saved state, missing or down) => NOT tuned", out)

        # All saved ports missing -> both listed MISSING and exit 1.
        exc_all, _, out_all = self.run_check([], {}, saved_both, via_main=True)
        self.assertIsInstance(exc_all, SystemExit)
        self.assertEqual(exc_all.code, 1)
        self.assertIn("enP2p1s0f0np0: MISSING", out_all)
        self.assertIn("enp1s0f0np0: MISSING", out_all)

        # Discovered port untuned -> check() returns False and CLI exits 1.
        exc_u, ok_u, out_u = self.run_check(
            [("enP2p1s0f0np0", "roceP2p1s0f0"), ("enp1s0f0np0", "rocep1s0f0")],
            {"enP2p1s0f0np0": spark_tuned("enP2p1s0f0np0"), "enp1s0f0np0": dodo_dec27_second_fn("enp1s0f0np0")},
            saved_both,
        )
        self.assertIsNone(exc_u)
        self.assertFalse(ok_u)
        self.assertIn("=> NOT tuned", out_u)

        # All ports present and tuned -> exit 0.
        exc_ok, _, out_ok = self.run_check(
            [("enP2p1s0f0np0", "roceP2p1s0f0"), ("enp1s0f0np0", "rocep1s0f0")],
            tuned_states,
            saved_both,
            via_main=True,
        )
        self.assertIsNone(exc_ok, out_ok)
        self.assertEqual(out_ok.count("=> tuned"), 2)
        self.assertNotIn("NOT tuned", out_ok)

    def test_check_handles_unreadable_state_dir_for_non_root(self):
        fake_state = mock.MagicMock()
        fake_state.__str__.return_value = "/var/lib/sparknest/fabric-qos"
        fake_state.iterdir.side_effect = PermissionError("permission denied")

        with mock.patch.object(self.tool, "STATE", fake_state), \
                mock.patch.object(self.tool, "fabric_ports", return_value=[("enp1s0f0np0", "rocep1s0f0")]):
            out = io.StringIO()
            with mock.patch.object(self.tool, "state", return_value=spark_tuned("enp1s0f0np0")), \
                    mock.patch("sys.stdout", out):
                self.tool.main(["check"])
            self.assertIn("=> tuned", out.getvalue())
            self.assertIn("not root: cannot read", out.getvalue())

            out2 = io.StringIO()
            with mock.patch.object(self.tool, "state", return_value=spark_original("enp1s0f0np0")), \
                    mock.patch("sys.stdout", out2):
                with self.assertRaises(SystemExit) as ctx:
                    self.tool.main(["check"])
            self.assertEqual(ctx.exception.code, 1)
            self.assertIn("=> NOT tuned", out2.getvalue())


if __name__ == "__main__":
    unittest.main()
