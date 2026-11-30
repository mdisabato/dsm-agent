"""
dsm_power.py — PoE port control for dsm-agent (SNMPv3 to the D-Link DGS-1210s).

Two users:
  1. collectors/dsm_ups.py calls shed_ports() when a shed step fires (PoE off
     for ports with off_on_shed, e.g. cameras), and restore_ports() when mains
     has held after an outage in which a step fired, so hosts that halted on
     UPS-1's battery boot again and shed ports come back on. homestone outlives
     every PoE host, so it can also cycle ha-prod's own port.
  2. make_commands(config) adds handlers to the upd_control plane:
       poe_status        read PoE admin + link for every configured port (no changes)
       poe_restore_plan  dry run: what restore_ports() would do if given steps fired
       poe_cycle         power-cycle one configured port (needs commands.allow_poe_cycle)

SNMP (same as the Node-RED "PoE SNMP Controls" flow):
  pethPsePortAdminEnable  1.3.6.1.2.1.105.1.1.1.3.1.<port>   1 = on, 2 = off
  ifOperStatus            1.3.6.1.2.1.2.2.1.8.<port>          1 = up, 2 = down
  SNMPv3 authNoPriv, SHA.

Each port names the ups.shed step it belongs to (shed_step). Safety: a host
port is only cut when its link is down (host halted), or when mains came back
at least power.link_grace_seconds after its step fired and
power.assume_halted_after_grace is true. A port whose step never fired is
never touched. An off_on_shed port is switched on, not cycled.

Needs pysnmp >= 7 in <agent root>/pylib (pip install --target pylib pysnmp). Imported
lazily, so the rest of dsm-agent runs without it.
"""

import asyncio
import logging
import threading
import time
from datetime import datetime

logger = logging.getLogger(__name__)

POE_ADMIN_OID = "1.3.6.1.2.1.105.1.1.1.3.1.{port}"
IF_OPER_OID = "1.3.6.1.2.1.2.2.1.8.{port}"

_cycle_lock = threading.Lock()   # one restore / cycle sequence at a time


# ---------------------------------------------------------------------------
# Config helpers
# ---------------------------------------------------------------------------

def _power_cfg(config):
    p = dict(config.get("power", {}) or {})
    p.setdefault("off_seconds", 10)
    p.setdefault("link_grace_seconds", 120)
    p.setdefault("assume_halted_after_grace", True)
    p.setdefault("ports", [])
    p.setdefault("switches", {})
    p.setdefault("snmp", {})
    return p


def _find_port(pcfg, payload):
    """Match a command payload to a configured port by name, or switch+port."""
    name = (payload.get("target") or payload.get("name") or "").lower()
    sw = str(payload.get("switch", "")).lower()
    num = payload.get("port")
    for p in pcfg["ports"]:
        if name and p.get("name", "").lower() == name:
            return p
        if sw and num is not None and str(p.get("switch", "")).lower() == sw and int(p["port"]) == int(num):
            return p
    return None


# ---------------------------------------------------------------------------
# SNMP
# ---------------------------------------------------------------------------

def _use_pylib():
    """pysnmp lives in <agent root>/pylib (pip install --target), outside
    Synology's python314 package, so DSM package updates can't wipe it."""
    import os
    import sys
    lib = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "pylib")
    if os.path.isdir(lib) and lib not in sys.path:
        sys.path.append(lib)


def _snmp(pcfg, switch, oid, value=None):
    """GET (value None) or SET an Integer. Returns the integer read back."""
    _use_pylib()
    from pysnmp.hlapi.v3arch.asyncio import (
        SnmpEngine, UsmUserData, UdpTransportTarget, ContextData,
        ObjectType, ObjectIdentity, get_cmd, set_cmd,
        usmHMACSHAAuthProtocol, usmNoPrivProtocol,
    )
    from pysnmp.proto.rfc1902 import Integer

    host = pcfg["switches"].get(str(switch).lower())
    if not host:
        raise ValueError(f"unknown switch '{switch}'")
    snmp = pcfg["snmp"]
    if str(snmp.get("auth_protocol", "SHA")).upper() != "SHA":
        raise ValueError("only SHA auth is implemented")
    if not snmp.get("auth_key") or snmp.get("auth_key") == "SET-ME":
        raise ValueError("power.snmp.auth_key is not set in config.yaml")

    async def go():
        engine = SnmpEngine()
        try:
            target = await UdpTransportTarget.create(
                (host, 161),
                timeout=float(snmp.get("timeout", 2)),
                retries=int(snmp.get("retries", 1)),
            )
            user = UsmUserData(
                snmp.get("username", "iotuser"),
                authKey=snmp["auth_key"],
                authProtocol=usmHMACSHAAuthProtocol,
                privProtocol=usmNoPrivProtocol,
            )
            obj = ObjectType(ObjectIdentity(oid)) if value is None \
                else ObjectType(ObjectIdentity(oid), Integer(value))
            cmd = get_cmd if value is None else set_cmd
            return await cmd(engine, user, target, ContextData(), obj)
        finally:
            try:
                engine.close_dispatcher()
            except Exception:
                pass

    err_ind, err_stat, err_idx, binds = asyncio.run(go())
    if err_ind:
        raise RuntimeError(f"SNMP {host}: {err_ind}")
    if err_stat:
        raise RuntimeError(f"SNMP {host}: {err_stat.prettyPrint()} at {err_idx}")
    return int(binds[0][1])


def link_state(pcfg, switch, port):
    """'up', 'down' or 'unknown' (SNMP failed)."""
    try:
        v = _snmp(pcfg, switch, IF_OPER_OID.format(port=int(port)))
        return "up" if v == 1 else "down"
    except Exception as e:
        logger.error(f"link_state {switch}{port}: {e}")
        return "unknown"


def poe_state(pcfg, switch, port):
    """'on', 'off' or 'unknown'."""
    try:
        v = _snmp(pcfg, switch, POE_ADMIN_OID.format(port=int(port)))
        return "on" if v == 1 else "off"
    except Exception as e:
        logger.error(f"poe_state {switch}{port}: {e}")
        return "unknown"


def set_poe(pcfg, switch, port, on):
    _snmp(pcfg, switch, POE_ADMIN_OID.format(port=int(port)), 1 if on else 2)


def cycle_port(pcfg, switch, port):
    """PoE off, wait, PoE on. Always tries to turn the port back on."""
    oid = POE_ADMIN_OID.format(port=int(port))
    _snmp(pcfg, switch, oid, 2)
    try:
        time.sleep(float(pcfg["off_seconds"]))
    finally:
        _snmp(pcfg, switch, oid, 1)


# ---------------------------------------------------------------------------
# Restore after an outage
# ---------------------------------------------------------------------------

def plan_restore(pcfg, fired_at, mains_back, read_links=True):
    """Decide, per configured port, what to do. Returns a list of dicts.

    fired_at: {step name: epoch it fired}. mains_back: epoch mains returned.
    """
    plan = []
    grace = float(pcfg["link_grace_seconds"])
    for p in pcfg["ports"]:
        step = p.get("shed_step")
        t = fired_at.get(step)
        base = {"name": p.get("name"), "switch": p["switch"], "port": p["port"]}
        if t is None:
            plan.append({**base, "link": "not read", "action": "skip",
                         "why": f"step {step} never fired"})
            continue
        if p.get("off_on_shed"):
            plan.append({**base, "link": "not read", "action": "on",
                         "why": f"switched off at step {step}"})
            continue
        since = mains_back - t
        link = link_state(pcfg, p["switch"], p["port"]) if read_links else "not read"
        if link == "down":
            action, why = "cycle", "link down (host halted)"
        elif (pcfg["assume_halted_after_grace"] and since >= grace and link != "unknown"):
            action, why = "cycle", f"step {step} fired {int(since)}s before mains; link {link}"
        else:
            action, why = "skip", f"link {link}; not sure the host halted"
        plan.append({**base, "link": link, "action": action, "why": why})
    return plan


def _status_fn(agent, command):
    base = {"host": agent.device, "command": command, "notification_id": "", "trace": False}

    def status(st, step, msg):
        agent.publish_command_status({**base, "status": st, "step": step, "message": msg,
                                      "timestamp": datetime.now().isoformat()})
    return status


def shed_ports(agent, step_name):
    """Called by dsm_ups when a shed step fires: PoE off for its off_on_shed ports."""
    pcfg = _power_cfg(agent.config)
    ports = [p for p in pcfg["ports"] if p.get("off_on_shed") and p.get("shed_step") == step_name]
    if not ports:
        return
    status = _status_fn(agent, "ups_shed_ports")
    with _cycle_lock:
        done, failed = [], []
        for p in ports:
            try:
                set_poe(pcfg, p["switch"], p["port"], False)
                logger.warning(f"ups_shed: {p.get('name')} {p['switch']}{p['port']}: PoE off")
                done.append(p.get("name"))
            except Exception as e:
                logger.error(f"ups_shed: PoE off {p.get('name')} failed: {e}")
                failed.append(p.get("name"))
        msg = f"Step {step_name}: PoE off {', '.join(done) or 'none'}"
        if failed:
            msg += f"; FAILED: {', '.join(failed)}"
        status("error" if failed else "success", "complete", _fit(msg))


def restore_ports(agent, outage_secs, fired_at, mains_back):
    """Called by dsm_ups when mains has held after an outage in which a step fired."""
    pcfg = _power_cfg(agent.config)
    status = _status_fn(agent, "ups_restore")

    if not pcfg["ports"]:
        logger.warning("ups_restore: no power.ports configured")
        return

    with _cycle_lock:
        status("running", "started",
               f"Mains back after {int(outage_secs) // 60} min (steps {', '.join(fired_at) or 'none'}); "
               f"checking PoE ports")
        plan = plan_restore(pcfg, fired_at, mains_back)
        cycled, on, failed = [], [], []
        for item in plan:
            logger.warning(f"ups_restore: {item['name']} {item['switch']}{item['port']}: "
                           f"{item['action']} ({item['why']})")
            try:
                if item["action"] == "cycle":
                    cycle_port(pcfg, item["switch"], item["port"])
                    cycled.append(item["name"])
                elif item["action"] == "on":
                    set_poe(pcfg, item["switch"], item["port"], True)
                    on.append(item["name"])
            except Exception as e:
                logger.error(f"ups_restore: {item['action']} {item['name']} failed: {e}")
                failed.append(item["name"])
        msg = f"Cycled: {', '.join(cycled) or 'none'}; on: {', '.join(on) or 'none'}"
        if failed:
            msg += f"; FAILED: {', '.join(failed)}"
        status("error" if failed else "success", "complete", _fit(msg))


# ---------------------------------------------------------------------------
# Control-plane commands
# ---------------------------------------------------------------------------

HA_STATE_MAX = 255   # HA drops a sensor state longer than this (shows "unknown")


def _fit(msg):
    """Keep a status message inside HA's sensor state limit."""
    return msg if len(msg) <= HA_STATE_MAX else msg[:HA_STATE_MAX - 1] + "…"


def _short_why(item):
    why = item["why"]
    if why.startswith("step") and why.endswith("never fired"):
        return "not reached"
    if why.startswith("link unknown"):
        return "SNMP failed"
    return f"link {item['link']}"


def make_commands(config):
    pcfg = _power_cfg(config)
    allow_cycle = bool(config.get("commands", {}).get("allow_poe_cycle", False))

    def _status(publish_fn, payload, st, step, msg):
        publish_fn({
            "host": payload.get("host", "unknown"),
            "command": payload.get("action", "unknown"),
            "status": st, "step": step, "message": msg,
            "notification_id": payload.get("notification_id", ""),
            "trace": payload.get("trace", False),
            "timestamp": datetime.now().isoformat(),
        })

    def handle_poe_status(payload, publish_fn):
        _status(publish_fn, payload, "running", "started", "Reading PoE ports")
        groups, unknown = {}, False
        for p in pcfg["ports"]:
            poe = poe_state(pcfg, p["switch"], p["port"])
            link = link_state(pcfg, p["switch"], p["port"])
            logger.info(f"poe_status {p.get('name')} {p['switch']}{p['port']}: poe {poe}, link {link}")
            unknown = unknown or "unknown" in (poe, link)
            groups.setdefault(f"poe {poe}, link {link}", []).append(p.get("name"))
        msg = "; ".join(f"{k}: {', '.join(v)}" for k, v in groups.items()) or "no ports configured"
        _status(publish_fn, payload, "error" if unknown else "success", "complete", _fit(msg))

    def handle_poe_restore_plan(payload, publish_fn):
        steps = payload.get("steps") or sorted({p.get("shed_step") for p in pcfg["ports"]} - {None})
        if isinstance(steps, str):
            steps = [x.strip() for x in steps.split(",") if x.strip()]
        ago = float(payload.get("fired_seconds_ago", 600))
        now = time.time()
        _status(publish_fn, payload, "running", "started",
                f"Dry run: steps {', '.join(steps)} fired {int(ago)}s ago")
        plan = plan_restore(pcfg, {s: now - ago for s in steps}, now)
        for i in plan:
            logger.info(f"poe_restore_plan {i['name']}: {i['action']} ({i['why']}; link {i['link']})")
        cyc = [i["name"] for i in plan if i["action"] == "cycle"]
        on = [i["name"] for i in plan if i["action"] == "on"]
        skip = [f"{i['name']} ({_short_why(i)})" for i in plan if i["action"] == "skip"]
        msg = (f"DRY RUN {', '.join(steps)}: cycle {', '.join(cyc) or 'none'}; "
               f"on {', '.join(on) or 'none'}; skip {', '.join(skip) or 'none'}")
        _status(publish_fn, payload, "success", "complete", _fit(msg))

    def handle_poe_cycle(payload, publish_fn):
        if not allow_cycle:
            _status(publish_fn, payload, "error", "complete", "poe_cycle disabled (commands.allow_poe_cycle)")
            return
        p = _find_port(pcfg, payload)
        if not p:
            _status(publish_fn, payload, "error", "complete", "Port not in power.ports")
            return
        if not _cycle_lock.acquire(blocking=False):
            _status(publish_fn, payload, "error", "complete", "Another PoE cycle is running")
            return
        try:
            _status(publish_fn, payload, "running", "started", f"Cycling {p.get('name')} ({p['switch']}{p['port']})")
            cycle_port(pcfg, p["switch"], p["port"])
            _status(publish_fn, payload, "success", "complete", f"Cycled {p.get('name')}")
        except Exception as e:
            _status(publish_fn, payload, "error", "complete", f"Cycle failed: {e}")
        finally:
            _cycle_lock.release()

    return {
        "poe_status": handle_poe_status,
        "poe_restore_plan": handle_poe_restore_plan,
        "poe_cycle": handle_poe_cycle,
    }
