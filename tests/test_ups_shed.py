"""Shed and restore logic with fake UPS readings. Run: python3 -m unittest discover tests"""
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from collectors import dsm_ups          # noqa: E402
from controllers import dsm_power       # noqa: E402

SHED = [
    {"name": "early", "runtime_below_seconds": 1800, "topics": ["ups/ha_test/shutdown"]},
    {"name": "late", "runtime_below_seconds": 480, "topics": ["ups/ha_prod/shutdown"]},
]
PORTS = [
    {"name": "brush", "switch": "b", "port": 8, "shed_step": "early"},
    {"name": "feedercam", "switch": "a", "port": 5, "shed_step": "early", "off_on_shed": True},
    {"name": "ha-prod", "switch": "b", "port": 3, "shed_step": "late"},
]


class FakeMqtt:
    def __init__(self):
        self.sent = []

    def publish(self, topic, payload, qos=0, retain=False):
        self.sent.append((topic, payload))


class FakeAgent:
    def __init__(self, state_file):
        self.mqtt = FakeMqtt()
        self.device = "homestone"
        self.config = {
            "mqtt": {"base_topic": "system-sensors/sensor"},
            "ups": {"state_file": state_file, "shed": SHED, "shed_hold_seconds": 120},
            "power": {"ports": PORTS},
        }

    def shutdowns(self):
        return [t for t, p in self.mqtt.sent if p == "shutdown"]


class Clock:
    def __init__(self):
        self.t = 1_000_000.0

    def __call__(self):
        return self.t


class ShedTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.agent = FakeAgent(os.path.join(self.dir.name, "st.json"))
        self.clock = Clock()
        self.patches = [
            mock.patch.object(dsm_ups.time, "time", self.clock),
            mock.patch.object(dsm_ups.dsm_power, "shed_ports"),
            mock.patch.object(dsm_ups.dsm_power, "restore_ports"),
            mock.patch.object(dsm_ups.threading, "Thread", _InlineThread),
        ]
        for p in self.patches:
            p.start()
        self.shed_ports = dsm_ups.dsm_power.shed_ports
        self.restore_ports = dsm_ups.dsm_power.restore_ports
        self.m = dsm_ups.UpsMonitor(self.agent)

    def tearDown(self):
        for p in self.patches:
            p.stop()
        self.dir.cleanup()

    def read(self, status, runtime, seconds=5):
        """Feed one reading, then advance the clock."""
        self.m._on_reading({"ups.status": status, "battery.runtime": str(runtime)})
        self.clock.t += seconds

    def hold(self, status, runtime, seconds):
        for _ in range(int(seconds // 5) + 1):
            self.read(status, runtime)

    def test_mains_never_sheds(self):
        self.hold("OL", 1500, 600)
        self.assertEqual(self.agent.shutdowns(), [])

    def test_dip_shorter_than_hold_does_not_fire(self):
        self.hold("OB DISCHRG", 2100, 60)
        self.hold("OB DISCHRG", 1700, 100)     # below 1800 for 100 s only
        self.hold("OB DISCHRG", 1900, 300)
        self.assertEqual(self.agent.shutdowns(), [])
        self.shed_ports.assert_not_called()

    def test_early_then_late(self):
        self.hold("OB DISCHRG", 1700, 125)
        self.assertEqual(self.agent.shutdowns(), ["ups/ha_test/shutdown"])
        self.shed_ports.assert_called_once_with(self.agent, "early")
        self.hold("OB DISCHRG", 2400, 600)     # load dropped, estimate rose: no repeat
        self.hold("OB DISCHRG", 470, 125)
        self.assertEqual(self.agent.shutdowns(), ["ups/ha_test/shutdown", "ups/ha_prod/shutdown"])

    def test_runtime_missing_keeps_hold(self):
        self.hold("OB DISCHRG", 1700, 60)
        self.m._on_failure(RuntimeError("x"))  # no reading: hold neither advances nor resets
        self.clock.t += 5
        self.hold("OB DISCHRG", 1700, 60)
        self.assertEqual(self.agent.shutdowns(), ["ups/ha_test/shutdown"])

    def test_flap_resets_hold(self):
        self.hold("OB DISCHRG", 1700, 100)
        self.read("OL CHRG", 1700)
        self.hold("OB DISCHRG", 1700, 100)
        self.assertEqual(self.agent.shutdowns(), [])

    def test_low_battery_fires_everything(self):
        self.read("OB DISCHRG", 2500)
        self.read("OB DISCHRG LB", 2500)
        self.assertEqual(sorted(self.agent.shutdowns()),
                         ["ups/ha_prod/shutdown", "ups/ha_test/shutdown"])

    def test_restore_after_step_fired(self):
        self.hold("OB DISCHRG", 1700, 125)
        self.hold("OL CHRG", 2000, 125)
        self.restore_ports.assert_called_once()
        _agent, _outage, fired_at, _back = self.restore_ports.call_args.args
        self.assertEqual(list(fired_at), ["early"])
        self.assertFalse(self.m.st["fired"])   # state cleared for the next outage

    def test_short_outage_no_restore(self):
        self.hold("OB DISCHRG", 2100, 30)
        self.hold("OL CHRG", 2100, 125)
        self.restore_ports.assert_not_called()


class _InlineThread:
    def __init__(self, target, args=(), **_):
        self.target, self.args = target, args

    def start(self):
        self.target(*self.args)


class PlanTest(unittest.TestCase):
    def pcfg(self):
        return dsm_power._power_cfg({"power": {"ports": PORTS}})

    def test_only_fired_steps(self):
        with mock.patch.object(dsm_power, "link_state", return_value="up"):
            plan = {i["name"]: i for i in dsm_power.plan_restore(self.pcfg(), {"early": 0}, 600)}
        self.assertEqual(plan["brush"]["action"], "cycle")       # fired 600 s before mains
        self.assertEqual(plan["feedercam"]["action"], "on")
        self.assertEqual(plan["ha-prod"]["action"], "skip")

    def test_link_up_inside_grace_is_left_alone(self):
        with mock.patch.object(dsm_power, "link_state", return_value="up"):
            plan = {i["name"]: i for i in dsm_power.plan_restore(self.pcfg(), {"early": 0}, 60)}
        self.assertEqual(plan["brush"]["action"], "skip")

    def test_link_down_cycles(self):
        with mock.patch.object(dsm_power, "link_state", return_value="down"):
            plan = {i["name"]: i for i in dsm_power.plan_restore(self.pcfg(), {"early": 0}, 60)}
        self.assertEqual(plan["brush"]["action"], "cycle")

    def test_unknown_link_never_cut(self):
        with mock.patch.object(dsm_power, "link_state", return_value="unknown"):
            plan = {i["name"]: i for i in dsm_power.plan_restore(self.pcfg(), {"early": 0}, 9999)}
        self.assertEqual(plan["brush"]["action"], "skip")


if __name__ == "__main__":
    unittest.main()
