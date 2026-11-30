#!/usr/bin/env python3
"""Test program for the amaran Desktop OpenAPI (WebSocket, protocol version 2).

Docs: https://tools.sidus.link/openapi/zh/docs/usage

amaran Desktop must be running; it listens on ws://<host>:12345.
The API secret key is read from --key, $AMARAN_API_KEY, or a .env file.

    python amaran_test.py                 # read-only tests
    python amaran_test.py --write         # also change light state (restored afterwards)
    python amaran_test.py --node 05010-ccdde1 --write
"""

import argparse
import asyncio
import base64
import json
import os
import sys
import time
from pathlib import Path

import websockets
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

PROTOCOL_VERSION = 2
CLIENT_ID = "amaran_test"
# A device handles at most one request per 200 ms; later requests inside that
# window replace earlier ones, so writes are spaced out before reading back.
DEVICE_SETTLE_S = 0.3

ERR_INVALID_TOKEN = 2001
ERR_TOKEN_EXPIRED = 2002
ERR_NODE_NOT_FOUND = 3001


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
    def __init__(self, ws, secret_key, timeout, verbose):
        self.ws = ws
        self.secret_key = secret_key
        self.timeout = timeout
        self.verbose = verbose
        self.events = []
        self._next_id = 0

    async def request(self, action, node_id=None, args=None, token=None):
        """Send one request and return the response's `data`. Raises ApiError."""
        self._next_id += 1
        request_id = self._next_id
        msg = {
            "version": PROTOCOL_VERSION,
            "type": "request",
            "client_id": CLIENT_ID,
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
        await self.ws.send(json.dumps(msg))
        resp = await asyncio.wait_for(self._wait_response(request_id), self.timeout)
        if resp.get("code") != 0:
            raise ApiError(resp.get("code"), resp.get("message"), action)
        return resp.get("data")

    async def _wait_response(self, request_id):
        # Events are pushed on the same socket, interleaved with responses.
        while True:
            msg = json.loads(await self.ws.recv())
            if self.verbose:
                print(f"    <- {json.dumps(msg, ensure_ascii=False)}")
            if msg.get("type") == "event":
                self.events.append(msg)
            elif msg.get("type") == "response":
                # Error responses omit the top-level request_id and instead echo
                # the original request under "request".
                rid = msg.get("request_id", (msg.get("request") or {}).get("request_id"))
                if rid == request_id:
                    return msg

    async def drain_events(self, duration):
        """Collect events that arrive during `duration` seconds."""
        deadline = time.monotonic() + duration
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                msg = json.loads(await asyncio.wait_for(self.ws.recv(), remaining))
            except asyncio.TimeoutError:
                break
            if msg.get("type") == "event":
                self.events.append(msg)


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


def load_key(cli_key):
    if cli_key:
        return cli_key
    if os.environ.get("AMARAN_API_KEY"):
        return os.environ["AMARAN_API_KEY"]
    env_file = Path(__file__).with_name(".env")
    if env_file.is_file():
        for line in env_file.read_text().splitlines():
            name, sep, value = line.strip().partition("=")
            if sep and name.strip() == "AMARAN_API_KEY":
                return value.strip().strip("'\"")
    return None


async def run(args, key):
    uri = f"ws://{args.host}:{args.port}"
    print(f"Connecting to {uri}")
    r = Results()
    async with websockets.connect(uri, open_timeout=args.timeout) as ws:
        c = Client(ws, key, args.timeout, args.verbose)
        devices, fixtures = await test_global(c, r)
        await test_errors(c, r)

        node = args.node or (fixtures[0]["node_id"] if fixtures else None)
        if node is None:
            r.skip("node tests", "no fixtures found in amaran Desktop; pass --node to force one")
        else:
            names = {d["node_id"]: d.get("name") for d in devices + fixtures}
            print(f"\nUsing node {node} ({names.get(node, 'unknown name')})")
            config, effects = await test_node_read(c, r, node)
            if args.write:
                await test_node_write(c, r, node, config, effects)
            else:
                r.skip("node control tests", "pass --write to change light state")

    print(f"\n{r.passed} passed, {r.failed} failed, {r.skipped} skipped")
    return 1 if r.failed else 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=12345)
    p.add_argument("--key", help="API secret key (default: $AMARAN_API_KEY or .env)")
    p.add_argument("--node", help="node_id of the fixture/group to test (default: first fixture)")
    p.add_argument("--write", action="store_true",
                   help="also run tests that change light state (state is restored afterwards)")
    p.add_argument("--timeout", type=float, default=5.0, help="seconds to wait per response")
    p.add_argument("-v", "--verbose", action="store_true", help="print every message")
    args = p.parse_args()

    key = load_key(args.key)
    if not key:
        sys.exit("No API key. Pass --key, set AMARAN_API_KEY, or put AMARAN_API_KEY=... in .env")
    try:
        if len(base64.b64decode(key, validate=True)) != 32:
            raise ValueError
    except ValueError:
        sys.exit("API key must be base64 that decodes to 32 bytes (AES-256).")

    try:
        sys.exit(asyncio.run(run(args, key)))
    except (OSError, asyncio.TimeoutError) as e:
        sys.exit(f"Could not connect to ws://{args.host}:{args.port} ({e}). Is amaran Desktop running?")
    except websockets.ConnectionClosed as e:
        sys.exit(f"Connection closed by server: {e}")


if __name__ == "__main__":
    main()
