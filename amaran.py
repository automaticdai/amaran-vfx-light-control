#!/usr/bin/env python3
"""Control amaran lights through the amaran Desktop OpenAPI (WebSocket, protocol v2).

Docs: https://tools.sidus.link/openapi/en/docs/usage

    python amaran.py scan                       # find all lights/groups, save lights.json
    python amaran.py on all                     # wake every light
    python amaran.py cct all 5600 --intensity 500
    python amaran.py hsi "amaran Ace 25c #2" 240 80 --intensity 300
    python amaran.py rgb all 255 0 128
    python amaran.py intensity all 750          # 0..1000 (= 0..100.0 %)
    python amaran.py effect all lightning
    python amaran.py cycle all --period 6       # synchronised RGB rainbow, Ctrl+C to stop
    python amaran.py off all

TARGET is a node_id, a light or group name (case-insensitive), or `all`. `all`
uses a group named "All" when amaran Desktop has one, so every light changes
in a single request; otherwise each fixture is sent the command concurrently.

The API cannot pair new hardware or create groups: add lights in amaran
Desktop first, then run `scan` to pick them up.

The API key is read from --key, $AMARAN_API_KEY, or .env. The host is read
from --host, $AMARAN_HOST, or .env; if unset, 127.0.0.1 is tried and, under
WSL, the Windows host as well.
"""

import argparse
import asyncio
import base64
import colorsys
import itertools
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import websockets
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

PROTOCOL_VERSION = 2
DEFAULT_PORT = 12345
HERE = Path(__file__).resolve().parent
REGISTRY_FILE = HERE / "lights.json"


def generate_token(secret_key: str, timestamp: int | None = None) -> str:
    """base64(iv[12] + tag[16] + AES-256-GCM(unix timestamp)). Valid for 10 s."""
    iv = os.urandom(12)
    now = int(time.time()) if timestamp is None else timestamp
    sealed = AESGCM(base64.b64decode(secret_key)).encrypt(iv, str(now).encode(), None)
    ciphertext, tag = sealed[:-16], sealed[-16:]
    return base64.b64encode(iv + tag + ciphertext).decode()


class ApiError(Exception):
    def __init__(self, code, message, action):
        super().__init__(f"{action}: code {code} ({message})")
        self.code = code


class Client:
    """One WebSocket connection. Requests may be issued concurrently.

    A background task reads every message: responses resolve the matching
    pending request, events are appended to `self.events`.
    """

    def __init__(self, ws, secret_key, timeout=5.0, verbose=False, client_id="amaran_py"):
        self.ws = ws
        self.secret_key = secret_key
        self.timeout = timeout
        self.verbose = verbose
        self.client_id = client_id
        self.events = []
        self._ids = itertools.count(1)
        self._pending = {}
        self._reader = asyncio.create_task(self._read_loop())

    async def close(self):
        self._reader.cancel()
        try:
            await self._reader
        except (asyncio.CancelledError, websockets.ConnectionClosed):
            pass

    async def _read_loop(self):
        try:
            async for raw in self.ws:
                msg = json.loads(raw)
                if self.verbose:
                    print(f"    <- {json.dumps(msg, ensure_ascii=False)}")
                if msg.get("type") == "event":
                    self.events.append(msg)
                elif msg.get("type") == "response":
                    # Error responses omit the top-level request_id and instead
                    # echo the original request under "request".
                    rid = msg.get("request_id", (msg.get("request") or {}).get("request_id"))
                    fut = self._pending.pop(rid, None)
                    if fut and not fut.done():
                        fut.set_result(msg)
        except websockets.ConnectionClosed as e:
            err = e
        else:
            err = websockets.ConnectionClosed(None, None)
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(err)
        self._pending.clear()

    async def request(self, action, node_id=None, args=None, token=None):
        """Send one request and return the response's `data`. Raises ApiError."""
        request_id = next(self._ids)
        msg = {
            "version": PROTOCOL_VERSION,
            "type": "request",
            "client_id": self.client_id,
            "request_id": request_id,
            "action": action,
            # A fresh token is needed per request: tokens expire after 10 s.
            "token": token or generate_token(self.secret_key),
        }
        if node_id is not None:
            msg["node_id"] = node_id
        if args is not None:
            msg["args"] = args
        if self.verbose:
            print(f"    -> {json.dumps({k: v for k, v in msg.items() if k != 'token'})}")
        fut = asyncio.get_running_loop().create_future()
        self._pending[request_id] = fut
        try:
            await self.ws.send(json.dumps(msg))
            resp = await asyncio.wait_for(fut, self.timeout)
        finally:
            self._pending.pop(request_id, None)
        if resp.get("code") != 0:
            raise ApiError(resp.get("code"), resp.get("message"), action)
        return resp.get("data")

    async def drain_events(self, duration):
        """Wait `duration` seconds so events pushed meanwhile land in `self.events`."""
        await asyncio.sleep(duration)


# --- configuration ---------------------------------------------------------

def _dotenv(name):
    env_file = HERE / ".env"
    if env_file.is_file():
        for line in env_file.read_text().splitlines():
            key, sep, value = line.strip().partition("=")
            if sep and key.strip() == name:
                return value.strip().strip("'\"")
    return None


def load_key(cli_key=None):
    return cli_key or os.environ.get("AMARAN_API_KEY") or _dotenv("AMARAN_API_KEY")


def validate_key(key):
    if not key:
        sys.exit("No API key. Pass --key, set AMARAN_API_KEY, or put AMARAN_API_KEY=... in .env")
    try:
        if len(base64.b64decode(key, validate=True)) != 32:
            raise ValueError
    except ValueError:
        sys.exit("API key must be base64 that decodes to 32 bytes (AES-256).")


def _wsl_windows_host():
    """Under WSL2, amaran Desktop runs on Windows, reachable via the default gateway."""
    try:
        if "microsoft" not in Path("/proc/version").read_text().lower():
            return None
        out = subprocess.run(["ip", "route", "show", "default"],
                             capture_output=True, text=True, timeout=2).stdout.split()
        return out[out.index("via") + 1] if "via" in out else None
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def candidate_hosts(cli_host=None):
    host = cli_host or os.environ.get("AMARAN_HOST") or _dotenv("AMARAN_HOST")
    if host:
        return [host]
    hosts = ["127.0.0.1"]
    if wsl := _wsl_windows_host():
        hosts.append(wsl)
    return hosts


async def connect(hosts, port, timeout):
    """Connect to the first reachable host. Returns (websocket, uri)."""
    errors = []
    for host in hosts:
        uri = f"ws://{host}:{port}"
        try:
            return await websockets.connect(uri, open_timeout=timeout), uri
        except (OSError, asyncio.TimeoutError) as e:
            errors.append(f"{uri}: {e}")
    raise ConnectionError("; ".join(errors))


# --- discovery -------------------------------------------------------------

async def discover(c):
    """Return every fixture and group amaran Desktop knows, with config and state."""
    devices, fixtures = await asyncio.gather(c.request("get_device_list"),
                                             c.request("get_fixture_list"))
    fixture_ids = {f["node_id"] for f in fixtures}
    nodes = [{"node_id": d["node_id"], "name": d.get("name"),
              "kind": "fixture" if d["node_id"] in fixture_ids else "group"} for d in devices]
    # get_device_list should include every fixture, but don't drop one if it doesn't.
    listed = {n["node_id"] for n in nodes}
    nodes += [{"node_id": f["node_id"], "name": f.get("name"), "kind": "fixture"}
              for f in fixtures if f["node_id"] not in listed]

    async def fill(node):
        nid = node["node_id"]
        try:
            node["config"] = await c.request("get_node_config", nid)
            node["sleep"], node["intensity"] = await asyncio.gather(
                c.request("get_sleep", nid), c.request("get_intensity", nid))
            node["online"] = True
        except (ApiError, asyncio.TimeoutError) as e:
            node["online"] = False
            node["error"] = str(e)

    await asyncio.gather(*(fill(n) for n in nodes))
    return nodes


def save_registry(nodes, uri):
    data = {"scanned_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "server": uri, "nodes": nodes}
    REGISTRY_FILE.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")


def print_nodes(nodes):
    print(f"{'KIND':8} {'NODE_ID':34} {'NAME':24} {'STATE':10} CAPABILITIES")
    for n in sorted(nodes, key=lambda n: (n["kind"] != "fixture", n["name"] or "")):
        if n.get("online"):
            state = "off" if n["sleep"] else f"on {n['intensity'] / 10:g}%"
            cfg = n["config"]
            caps = [m.upper() for m in ("cct", "hsi", "rgb") if cfg.get(f"{m}_support")]
            if cfg.get("cct_support"):
                caps[0] += f" {cfg.get('cct_min')}-{cfg.get('cct_max')}K"
            caps = ", ".join(caps)
        else:
            state, caps = "offline", n.get("error", "")
        print(f"{n['kind']:8} {n['node_id']:34} {(n['name'] or '?'):24} {state:10} {caps}")


# --- targeting -------------------------------------------------------------

async def resolve_target(c, target):
    """Map TARGET to a list of node_ids."""
    devices, fixtures = await asyncio.gather(c.request("get_device_list"),
                                             c.request("get_fixture_list"))
    nodes = {d["node_id"]: d.get("name") or "" for d in devices + fixtures}
    if target in nodes:
        return [target]
    by_name = [nid for nid, name in nodes.items() if name.lower() == target.lower()]
    if len(by_name) == 1:
        return by_name
    if len(by_name) > 1:
        sys.exit(f"Name {target!r} is ambiguous; use one of the node_ids: {', '.join(by_name)}")
    if target.lower() == "all":
        if not fixtures:
            sys.exit("No fixtures in amaran Desktop.")
        return [f["node_id"] for f in fixtures]
    names = ", ".join(sorted(repr(n) for n in nodes.values()))
    sys.exit(f"No light or group named {target!r}. Known: {names}, or 'all'.")


async def apply(c, node_ids, action, args):
    """Send the same command to every node concurrently. Returns failure count."""
    async def send(nid):
        node_args = args
        if action == "set_hsi" and "intensity" not in args:
            # set_hsi requires intensity; keep each node's current brightness.
            node_args = {**args, "intensity": await c.request("get_intensity", nid)}
        return await c.request(action, nid, node_args)

    results = await asyncio.gather(*(send(nid) for nid in node_ids), return_exceptions=True)
    failed = 0
    for nid, res in zip(node_ids, results):
        if isinstance(res, BaseException):
            failed += 1
            print(f"  {nid}: FAILED {res or type(res).__name__}")
        else:
            print(f"  {nid}: {json.dumps(res, ensure_ascii=False)}")
    return failed


async def save_states(c, node_ids):
    """Return {node_id: (sleep, cct)} so lights can be put back afterwards."""
    states = await asyncio.gather(*(asyncio.gather(c.request("get_sleep", n),
                                                   c.request("get_cct", n)) for n in node_ids))
    return {n: tuple(s) for n, s in zip(node_ids, states)}


async def restore_states(c, saved, group=None):
    """Put lights back in CCT mode with their saved values.

    The API cannot report which mode (CCT/HSI/RGB/effect) was active, so lights
    always end up in CCT mode. If `group` is given and every light had the same
    state, it is restored through the group, which also resyncs the group's own
    state (amaran Desktop tracks it separately from its members).
    """
    def cct_args(cct):
        return {k: cct[k] for k in ("cct", "intensity", "gm") if k in cct}

    states = list(saved.values())
    if group and states and all(st == states[0] for st in states):
        targets = {group: states[0]}
    else:
        targets = saved

    async def restore(node, sleep, cct):
        await c.request("set_cct", node, cct_args(cct))
        await asyncio.sleep(0.25)  # a light handles one request per 200 ms
        await c.request("set_sleep", node, {"sleep": sleep})

    await asyncio.gather(*(restore(n, *st) for n, st in targets.items()))


async def rgb_cycle(c, node_ids, period, step, intensity=None, duration=None):
    """Sweep every node round the colour wheel in lockstep using set_rgb.

    Each step sends the same colour to all targets at once; with a group target
    that is a single request, so every light in the group changes together.
    Steps are scheduled against a fixed clock so the cycle does not drift.
    Returns (steps sent, failed requests).
    """
    start = time.monotonic()
    sent = failed = 0
    while duration is None or time.monotonic() - start < duration:
        hue = ((time.monotonic() - start) / period) % 1.0
        r, g, b = (round(v * 255) for v in colorsys.hsv_to_rgb(hue, 1.0, 1.0))
        args = {"r": r, "g": g, "b": b}
        if intensity is not None:
            args["intensity"] = intensity
        results = await asyncio.gather(*(c.request("set_rgb", n, args) for n in node_ids),
                                       return_exceptions=True)
        failed += sum(isinstance(res, Exception) for res in results)
        sent += 1
        await asyncio.sleep(max(0.0, start + sent * step - time.monotonic()))
    return sent, failed


async def run_cycle(c, a):
    node_ids = await resolve_target(c, a.target)
    fixture_ids = [f["node_id"] for f in await c.request("get_fixture_list")]
    groups = [n for n in node_ids if n not in fixture_ids]
    # Group members can't be listed through the API, so when a group is the
    # target, save every fixture: restoring an untouched light is harmless.
    to_save = fixture_ids if groups else node_ids
    saved = await save_states(c, to_save)
    how = "in one request per step" if len(node_ids) == 1 else f"to {len(node_ids)} lights per step"
    length = f"for {a.duration:g} s" if a.duration else "until Ctrl+C"
    print(f"RGB cycle: {a.period:g} s per loop, a step every {a.step:g} s, {how}, {length}")
    sent = failed = 0
    try:
        await asyncio.gather(*(c.request("set_sleep", n, {"sleep": False}) for n in node_ids))
        sent, failed = await rgb_cycle(c, node_ids, a.period, a.step, a.intensity, a.duration)
    finally:
        print(f"\nStopped. Restoring {len(saved)} lights.")
        await restore_states(c, saved, groups[0] if len(groups) == 1 else None)
    print(f"Sent {sent} steps, {failed} failed requests.")
    return 1 if failed else 0


def build_command(a):
    """Return (action, args) for the parsed CLI arguments."""
    def with_intensity(d):
        if a.intensity is not None:
            d["intensity"] = a.intensity
        return d

    match a.command:
        case "on":
            return "set_sleep", {"sleep": False}
        case "off":
            return "set_sleep", {"sleep": True}
        case "toggle":
            return "toggle_sleep", None
        case "intensity":
            return "set_intensity", {"intensity": a.value}
        case "cct":
            d = {"cct": a.kelvin}
            if a.gm is not None:
                d["gm"] = a.gm
            return "set_cct", with_intensity(d)
        case "hsi":
            return "set_hsi", with_intensity({"hue": a.hue, "sat": a.sat})
        case "rgb":
            return "set_rgb", with_intensity({"r": a.r, "g": a.g, "b": a.b})
        case "effect":
            return "set_system_effect", {"effect_type": a.effect}
    raise AssertionError(a.command)


async def run(a, key):
    ws, uri = await connect(candidate_hosts(a.host), a.port, a.timeout)
    c = Client(ws, key, a.timeout, a.verbose)
    try:
        if a.command in ("scan", "list"):
            nodes = await discover(c)
            print_nodes(nodes)
            if a.command == "scan":
                save_registry(nodes, uri)
                n_fix = sum(n["kind"] == "fixture" for n in nodes)
                print(f"\nRegistered {n_fix} lights and {len(nodes) - n_fix} groups "
                      f"in {REGISTRY_FILE.name}")
            return 0
        if a.command == "cycle":
            return await run_cycle(c, a)
        node_ids = await resolve_target(c, a.target)
        action, args = build_command(a)
        return 1 if await apply(c, node_ids, action, args) else 0
    finally:
        await c.close()
        await ws.close()


def range_int(lo, hi):
    def parse(s):
        v = int(s)
        if not lo <= v <= hi:
            raise argparse.ArgumentTypeError(f"must be in {lo}..{hi}")
        return v
    return parse


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--host", help="amaran Desktop host (default: $AMARAN_HOST, .env, or auto)")
    p.add_argument("--port", type=int, default=DEFAULT_PORT)
    p.add_argument("--key", help="API secret key (default: $AMARAN_API_KEY or .env)")
    p.add_argument("--timeout", type=float, default=5.0, help="seconds to wait per response")
    p.add_argument("-v", "--verbose", action="store_true", help="print every message")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("scan", help=f"discover all lights and groups and save them to {REGISTRY_FILE.name}")
    sub.add_parser("list", help="show all lights and groups without saving")

    def cmd(name, help):
        sp = sub.add_parser(name, help=help)
        sp.add_argument("target", help="node_id, light/group name, or 'all'")
        return sp

    def intensity_opt(sp):
        sp.add_argument("--intensity", type=range_int(0, 1000), help="0..1000 (tenths of a percent)")

    cmd("on", "turn on (wake)")
    cmd("off", "turn off (sleep)")
    cmd("toggle", "toggle on/off")
    cmd("intensity", "set brightness").add_argument("value", type=range_int(0, 1000),
                                                    help="0..1000 (tenths of a percent)")
    sp = cmd("cct", "set white colour temperature")
    sp.add_argument("kelvin", type=int)
    sp.add_argument("--gm", type=range_int(0, 200), help="green/magenta shift, 100 = neutral")
    intensity_opt(sp)
    sp = cmd("hsi", "set hue/saturation (keeps current brightness unless --intensity)")
    sp.add_argument("hue", type=range_int(0, 360))
    sp.add_argument("sat", type=range_int(0, 100))
    intensity_opt(sp)
    sp = cmd("rgb", "set RGB colour")
    for ch in "rgb":
        sp.add_argument(ch, type=range_int(0, 255))
    intensity_opt(sp)
    cmd("effect", "start a built-in effect (see get_system_effect_list)").add_argument("effect")
    sp = cmd("cycle", "cycle colours round the RGB wheel in sync, then restore the lights")
    sp.add_argument("--period", type=float, default=10.0, help="seconds per full loop (default 10)")
    sp.add_argument("--step", type=float, default=0.25,
                    help="seconds between colour updates, at least 0.2 (default 0.25)")
    sp.add_argument("--duration", type=float, help="stop after this many seconds (default: Ctrl+C)")
    intensity_opt(sp)

    a = p.parse_args()
    if a.command == "cycle":
        if a.step < 0.2:
            p.error("--step must be at least 0.2: a light handles one request per 200 ms")
        if a.period <= 0:
            p.error("--period must be positive")
    key = load_key(a.key)
    validate_key(key)
    try:
        sys.exit(asyncio.run(run(a, key)))
    except ConnectionError as e:
        sys.exit(f"Could not connect to amaran Desktop ({e}). Is it running? Try --host.")
    except websockets.ConnectionClosed as e:
        sys.exit(f"Connection closed by server: {e}")
    except asyncio.TimeoutError:
        sys.exit("Timed out waiting for amaran Desktop.")
    except KeyboardInterrupt:
        sys.exit(130)


if __name__ == "__main__":
    main()
