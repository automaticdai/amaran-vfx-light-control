#!/usr/bin/env python3
"""Test program for the amaran Desktop OpenAPI (WebSocket, protocol version 2).

Docs: https://tools.sidus.link/openapi/zh/docs/usage

amaran Desktop must be running; it listens on ws://<host>:12345.
The API secret key is read from --key, $AMARAN_API_KEY, or a .env file.

    python amaran_test.py                 # read-only tests
    python amaran_test.py --write         # also control every light, one by one and
                                          # all at once (state is restored afterwards)
    python amaran_test.py --node 05010-ccdde1 --write
"""

import argparse
import asyncio
import json
import sys
import time

import websockets

from amaran import (PROTOCOL_VERSION, ApiError, Client, candidate_hosts, connect,
                    generate_token, load_key, validate_key)

CLIENT_ID = "amaran_test"
# A device handles at most one request per 200 ms; later requests inside that
# window replace earlier ones, so writes are spaced out before reading back.
DEVICE_SETTLE_S = 0.3

ERR_INVALID_TOKEN = 2001
ERR_TOKEN_EXPIRED = 2002
ERR_NODE_NOT_FOUND = 3001


class Results:
    def __init__(self):
        self.passed = self.failed = self.skipped = 0

    def ok(self, name, detail=""):
        self.passed += 1
        print(f"  PASS  {name}" + (f"  {detail}" if detail else ""))

    def fail(self, name, detail):
        self.failed += 1
        print(f"  FAIL  {name}  {detail}")

    def skip(self, name, reason):
        self.skipped += 1
        print(f"  SKIP  {name}  ({reason})")


def short(data, limit=100):
    text = json.dumps(data, ensure_ascii=False)
    return text if len(text) <= limit else text[: limit - 3] + "..."


async def check(results, name, coro, validate=None):
    """Run one request; PASS if it succeeds and `validate(data)` returns no error."""
    try:
        data = await coro
    except (ApiError, asyncio.TimeoutError) as e:
        results.fail(name, str(e) or "timed out")
        return None
    problem = validate(data) if validate else None
    if problem:
        results.fail(name, f"{problem}; got {short(data)}")
    else:
        results.ok(name, short(data))
    return data


async def expect_error(results, name, coro, code):
    try:
        data = await coro
    except ApiError as e:
        if e.code == code:
            results.ok(name, f"got expected code {code}")
        else:
            results.fail(name, f"expected code {code}, got {e}")
    except asyncio.TimeoutError:
        results.fail(name, "timed out")
    else:
        results.fail(name, f"expected code {code}, but request succeeded: {short(data)}")


def is_list(data):
    return None if isinstance(data, list) else "expected a list"


def has_keys(*keys):
    def validate(data):
        if not isinstance(data, dict):
            return "expected an object"
        missing = [k for k in keys if k not in data]
        return f"missing keys {missing}" if missing else None

    return validate


def equals(expected):
    return lambda data: None if data == expected else f"expected {expected!r}"


def contains(expected):
    def validate(data):
        if not isinstance(data, dict):
            return "expected an object"
        diff = {k: v for k, v in expected.items() if data.get(k) != v}
        return f"expected {diff}" if diff else None

    return validate


async def test_global(c, r):
    print("\n[global queries]")
    await check(r, "get_protocol_versions", c.request("get_protocol_versions"),
                lambda d: None if isinstance(d, list) and PROTOCOL_VERSION in d
                else f"protocol version {PROTOCOL_VERSION} not supported")
    devices = await check(r, "get_device_list", c.request("get_device_list"), is_list)
    fixtures = await check(r, "get_fixture_list", c.request("get_fixture_list"), is_list)
    await check(r, "get_scene_list", c.request("get_scene_list"), is_list)
    await check(r, "get_preset_list", c.request("get_preset_list"),
                lambda d: None if isinstance(d, dict) else "expected an object")
    await check(r, "get_quickshot_list", c.request("get_quickshot_list"), is_list)
    return devices or [], fixtures or []


async def test_errors(c, r):
    print("\n[error handling]")
    await expect_error(r, "invalid token -> 2001",
                       c.request("get_protocol_versions", token="not-a-valid-token"),
                       ERR_INVALID_TOKEN)
    await expect_error(r, "expired token -> 2002",
                       c.request("get_protocol_versions",
                                 token=generate_token(c.secret_key, int(time.time()) - 3600)),
                       ERR_TOKEN_EXPIRED)
    await expect_error(r, "unknown node -> 3001",
                       c.request("get_sleep", node_id="no-such-node"),
                       ERR_NODE_NOT_FOUND)


async def test_node_read(c, r, node):
    print(f"\n[node queries: {node}]")
    config = await check(r, "get_node_config", c.request("get_node_config", node),
                         has_keys("cct_support", "hsi_support", "rgb_support"))
    config = config if isinstance(config, dict) else {}
    await check(r, "get_sleep", c.request("get_sleep", node),
                lambda d: None if isinstance(d, bool) else "expected a boolean")
    await check(r, "get_intensity", c.request("get_intensity", node),
                lambda d: None if isinstance(d, int) and 0 <= d <= 1000 else "expected 0..1000")
    for mode, action, keys in (("cct", "get_cct", ("cct", "intensity")),
                               ("hsi", "get_hsi", ("hue", "sat", "intensity")),
                               ("rgb", "get_rgb", ("r", "g", "b", "intensity"))):
        if config.get(f"{mode}_support", True):
            await check(r, action, c.request(action, node), has_keys(*keys))
        else:
            r.skip(action, f"node does not support {mode.upper()}")
    effects = await check(r, "get_system_effect_list",
                          c.request("get_system_effect_list", node), is_list)
    return config, effects or []


async def test_node_write(c, r, node, config, effects):
    print(f"\n[node control: {node}]")
    try:
        saved_sleep = await c.request("get_sleep", node)
        saved_intensity = await c.request("get_intensity", node)
        saved_cct = await c.request("get_cct", node) if config.get("cct_support", True) else None
    except (ApiError, asyncio.TimeoutError) as e:
        r.fail("save current state", f"{e}; skipping control tests so nothing is left changed")
        return
    print(f"  saved state: sleep={saved_sleep} intensity={saved_intensity} cct={short(saved_cct)}")

    async def step(name, action, args, validate):
        await check(r, name, c.request(action, node, args), validate)
        await asyncio.sleep(DEVICE_SETTLE_S)

    c.events.clear()
    try:
        await step("set_sleep false", "set_sleep", {"sleep": False}, equals(False))
        await step("toggle_sleep", "toggle_sleep", None, equals(True))
        await step("toggle_sleep back", "toggle_sleep", None, equals(False))

        await step("set_intensity 300", "set_intensity", {"intensity": 300}, equals(300))
        await check(r, "get_intensity reads back 300", c.request("get_intensity", node), equals(300))
        await step("increase_intensity +50", "increase_intensity", {"delta": 50}, equals(350))
        await step("increase_intensity -50", "increase_intensity", {"delta": -50}, equals(300))

        if config.get("cct_support", True):
            lo, hi = config.get("cct_min", 2700), config.get("cct_max", 6500)
            cct = min(max(5600, lo), hi - 100)
            await step(f"set_cct {cct}", "set_cct", {"cct": cct}, contains({"cct": cct}))
            await check(r, f"get_cct reads back {cct}", c.request("get_cct", node),
                        contains({"cct": cct}))
            await step("increase_cct +100", "increase_cct", {"delta": 100},
                       contains({"cct": cct + 100}))
        else:
            r.skip("set_cct / increase_cct", "node does not support CCT")

        if config.get("hsi_support", True):
            hsi = {"hue": 240, "sat": 80, "intensity": 300}
            await step("set_hsi", "set_hsi", hsi, contains(hsi))
            await check(r, "get_hsi reads back", c.request("get_hsi", node), contains(hsi))
        else:
            r.skip("set_hsi", "node does not support HSI")

        if config.get("rgb_support", True):
            rgb = {"r": 255, "g": 0, "b": 128}
            await step("set_rgb", "set_rgb", rgb, contains(rgb))
            await check(r, "get_rgb reads back", c.request("get_rgb", node), contains(rgb))
        else:
            r.skip("set_rgb", "node does not support RGB")

        if effects:
            await step(f"set_system_effect {effects[0]}", "set_system_effect",
                       {"effect_type": effects[0]}, equals(effects[0]))
        else:
            r.skip("set_system_effect", "no system effects reported")

        await c.drain_events(0.5)
        seen = sorted({e.get("event") for e in c.events})
        ours = [e for e in c.events if e.get("cause_by") == CLIENT_ID]
        if ours:
            r.ok("events pushed for our changes", f"{len(c.events)} events: {', '.join(seen)}")
        else:
            r.fail("events pushed for our changes",
                   f"no event with cause_by={CLIENT_ID!r}; saw {seen or 'none'}")
    finally:
        # The API cannot report which mode (CCT/HSI/RGB/effect) was active, so the
        # node is put back into CCT mode with its original values where possible.
        print("  restoring saved state")
        try:
            if saved_cct:
                args = {k: saved_cct[k] for k in ("cct", "intensity", "gm") if k in saved_cct}
                await c.request("set_cct", node, args)
                await asyncio.sleep(DEVICE_SETTLE_S)
            await c.request("set_intensity", node, {"intensity": saved_intensity})
            await asyncio.sleep(DEVICE_SETTLE_S)
            await c.request("set_sleep", node, {"sleep": saved_sleep})
            r.ok("restore saved state")
        except (ApiError, asyncio.TimeoutError, websockets.ConnectionClosed) as e:
            r.fail("restore saved state", str(e))


async def read_state(c, node):
    sleep, cct = await asyncio.gather(c.request("get_sleep", node), c.request("get_cct", node))
    return sleep, cct


async def test_all_at_once(c, r, devices, fixtures):
    """Change every fixture with one command and check each one follows."""
    fixture_ids = [f["node_id"] for f in fixtures]
    group = next((d["node_id"] for d in devices
                  if d["node_id"] not in fixture_ids and (d.get("name") or "").lower() == "all"),
                 None)
    how = f"via group 'All' ({group})" if group else "fanned out to every fixture concurrently"
    print(f"\n[all {len(fixture_ids)} lights at once, {how}]")

    try:
        saved = dict(zip(fixture_ids,
                         await asyncio.gather(*(read_state(c, n) for n in fixture_ids))))
    except (ApiError, asyncio.TimeoutError) as e:
        r.fail("save state of every light", f"{e}; skipping so nothing is left changed")
        return
    for n, (sleep, cct) in saved.items():
        print(f"  saved {n}: sleep={sleep} cct={short(cct)}")

    async def send_all(action, args=None):
        targets = [group] if group else fixture_ids
        await asyncio.gather(*(c.request(action, t, args) for t in targets))
        await asyncio.sleep(DEVICE_SETTLE_S)

    async def step(name, action, args, read, validate):
        try:
            await send_all(action, args)
            values = await asyncio.gather(*(c.request(read, n) for n in fixture_ids))
        except (ApiError, asyncio.TimeoutError) as e:
            r.fail(name, str(e) or "timed out")
            return
        wrong = {n: v for n, v in zip(fixture_ids, values) if validate(v)}
        if wrong:
            r.fail(name, f"{len(wrong)}/{len(fixture_ids)} lights did not follow: {short(wrong)}")
        else:
            r.ok(name, f"all {len(fixture_ids)} lights read back {short(values[0])}")

    try:
        await step("all on", "set_sleep", {"sleep": False}, "get_sleep", equals(False))
        await step("all set_cct 4000 @ 40%", "set_cct", {"cct": 4000, "intensity": 400},
                   "get_cct", contains({"cct": 4000, "intensity": 400}))
        await step("all set_intensity 600", "set_intensity", {"intensity": 600},
                   "get_intensity", equals(600))
        hsi = {"hue": 200, "sat": 90, "intensity": 300}
        await step("all set_hsi", "set_hsi", hsi, "get_hsi", contains(hsi))
        rgb = {"r": 0, "g": 255, "b": 64}
        await step("all set_rgb", "set_rgb", rgb, "get_rgb", contains(rgb))
        await step("all off", "set_sleep", {"sleep": True}, "get_sleep", equals(True))
        await step("all on again", "set_sleep", {"sleep": False}, "get_sleep", equals(False))
    finally:
        print("  restoring every light")
        try:
            states = list(saved.values())
            if group and all(s == states[0] for s in states):
                # Restoring through the group also resyncs the group's own state,
                # which amaran Desktop tracks separately from its members.
                sleep, cct = states[0]
                await send_all("set_cct", {k: cct[k] for k in ("cct", "intensity", "gm") if k in cct})
                await send_all("set_sleep", {"sleep": sleep})
            else:
                async def restore(n, sleep, cct):
                    await c.request("set_cct", n, {k: cct[k] for k in ("cct", "intensity", "gm")
                                                   if k in cct})
                    await asyncio.sleep(DEVICE_SETTLE_S)
                    await c.request("set_sleep", n, {"sleep": sleep})

                await asyncio.gather(*(restore(n, *s) for n, s in saved.items()))
                await asyncio.sleep(DEVICE_SETTLE_S)
            after = dict(zip(fixture_ids,
                             await asyncio.gather(*(read_state(c, n) for n in fixture_ids))))
            changed = {n: after[n] for n in fixture_ids if after[n] != saved[n]}
            if changed:
                r.fail("restore every light", f"not restored: {short(changed)}")
            else:
                r.ok("restore every light")
        except (ApiError, asyncio.TimeoutError, websockets.ConnectionClosed) as e:
            r.fail("restore every light", str(e))


async def run(args, key):
    ws, uri = await connect(candidate_hosts(args.host), args.port, args.timeout)
    print(f"Connected to {uri}")
    r = Results()
    c = Client(ws, key, args.timeout, args.verbose, client_id=CLIENT_ID)
    try:
        devices, fixtures = await test_global(c, r)
        await test_errors(c, r)

        nodes = [args.node] if args.node else [f["node_id"] for f in fixtures]
        if not nodes:
            r.skip("node tests", "no fixtures found in amaran Desktop; pass --node to force one")
        names = {d["node_id"]: d.get("name") for d in devices + fixtures}
        for node in nodes:
            print(f"\n=== {node} ({names.get(node, 'unknown name')}) ===")
            config, effects = await test_node_read(c, r, node)
            if args.write:
                await test_node_write(c, r, node, config, effects)
            else:
                r.skip("node control tests", "pass --write to change light state")

        if not args.write:
            r.skip("all-lights-at-once tests", "pass --write to change light state")
        elif args.node:
            r.skip("all-lights-at-once tests", "--node limits the run to one node")
        elif len(fixtures) < 2:
            r.skip("all-lights-at-once tests", "fewer than two fixtures")
        else:
            await test_all_at_once(c, r, devices, fixtures)
    finally:
        await c.close()
        await ws.close()

    print(f"\n{r.passed} passed, {r.failed} failed, {r.skipped} skipped")
    return 1 if r.failed else 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--host", help="amaran Desktop host (default: $AMARAN_HOST, .env, or auto)")
    p.add_argument("--port", type=int, default=12345)
    p.add_argument("--key", help="API secret key (default: $AMARAN_API_KEY or .env)")
    p.add_argument("--node", help="only test this fixture/group node_id (default: every fixture)")
    p.add_argument("--write", action="store_true",
                   help="also run tests that change light state (state is restored afterwards)")
    p.add_argument("--timeout", type=float, default=5.0, help="seconds to wait per response")
    p.add_argument("-v", "--verbose", action="store_true", help="print every message")
    args = p.parse_args()

    key = load_key(args.key)
    validate_key(key)

    try:
        sys.exit(asyncio.run(run(args, key)))
    except (ConnectionError, OSError, asyncio.TimeoutError) as e:
        sys.exit(f"Could not connect to amaran Desktop ({e}). Is it running? Try --host.")
    except websockets.ConnectionClosed as e:
        sys.exit(f"Connection closed by server: {e}")


if __name__ == "__main__":
    main()
