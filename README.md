# amaran-vfx-light-control

Control amaran lights from the command line through the
[amaran Desktop OpenAPI](https://tools.sidus.link/openapi/en/docs/usage)
(WebSocket, protocol version 2). Turn lights on and off, and set colour
temperature, HSI, RGB, brightness and built-in effects, on one light or on
all of them at once.

- `amaran.py` is the command-line tool and a reusable Python client.
- `amaran_test.py` tests the API against your lights.

## Requirements

- Python 3.10 or newer
- amaran Desktop running, with your lights paired in it. It serves the API
  on port 12345.
- An API secret key: see [How to Apply](https://tools.sidus.link/openapi/en/docs/apply)
  in the OpenAPI docs.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Put your API secret key in a `.env` file in the project root:

```
AMARAN_API_KEY=your-base64-secret-key
```

`.env` is gitignored. You can also pass the key with `--key` or set it in the
`AMARAN_API_KEY` environment variable.

### Host

By default the tools connect to `127.0.0.1`. Under WSL2, where amaran Desktop
runs on Windows, they also try the Windows host automatically. To use a
different machine, pass `--host`, or add `AMARAN_HOST=192.168.1.20` to `.env`.

## Usage

### Find your lights

```bash
python3 amaran.py scan    # list every light and group, and save them to lights.json
python3 amaran.py list    # list them without saving
```

```
KIND     NODE_ID                            NAME                     STATE      CAPABILITIES
fixture  400U5-55C99F                       amaran Ace 25c #1        on 25%     CCT 2300-10000K, HSI, RGB
...
group    1e8e6bb1e4e111f186a82c7ba0d221fb   All                      on 25%     CCT 2300-10000K, HSI, RGB
```

The API cannot pair new lights or create groups. Add lights and groups in
amaran Desktop first, then run `scan` again to pick them up.

### Control lights

Every command takes a target: a `node_id`, a light or group name
(case-insensitive, quoted if it has spaces), or `all`.

```bash
python3 amaran.py on all
python3 amaran.py off all
python3 amaran.py toggle "amaran Ace 25c #2"

python3 amaran.py intensity all 750                  # brightness 0..1000 (750 = 75%)
python3 amaran.py cct all 5600 --intensity 500       # white at 5600K, 50%
python3 amaran.py cct all 3200 --gm 110              # green/magenta shift, 100 = neutral
python3 amaran.py hsi all 240 80                     # hue 0..360, saturation 0..100
python3 amaran.py rgb "amaran Ace 25c #1" 255 0 128  # each channel 0..255
python3 amaran.py effect all lightning               # built-in effect
```

`--intensity` is optional on `cct`, `hsi` and `rgb`. Without it, each light
keeps its current brightness. Run `python3 amaran.py <command> -h` for each
command's options, and `-v` to print every message sent and received.

### Example: synchronised RGB cycling

`cycle` sweeps the lights round the colour wheel together:

```bash
python3 amaran.py cycle all                                # 10 s per loop, until Ctrl+C
python3 amaran.py cycle all --period 4 --intensity 300     # faster, at 30% brightness
python3 amaran.py cycle all --period 6 --duration 60       # stop after one minute
python3 amaran.py cycle "amaran Ace 25c #3" --period 2     # a single light
```

Each step sends one `set_rgb` colour to every target at the same moment. With
the "All" group that is a single request, so the lights stay in lockstep. Steps
follow a fixed clock, so the loop does not drift over time. The default step is
0.25 s (`--step`, minimum 0.2) because a light handles at most one request every
200 ms. When the cycle ends or you press Ctrl+C, the lights are restored to
their earlier on/off state, colour temperature and brightness, in CCT mode.

### Controlling all lights at once

The target `all` uses a group named "All" if amaran Desktop has one. Then one
request changes every light in the group together. Without that group, the
command is sent to every light concurrently, which takes a few tens of
milliseconds for a handful of lights. For the tightest sync, create a group
named "All" in amaran Desktop.

amaran Desktop stores a group's state separately from its lights. If you
change lights one by one after sending a command to the group, reading the
group returns the last values sent to the group, not what the lights are
doing now.

## Testing

```bash
python3 amaran_test.py            # read-only: queries, error codes, each light's state
python3 amaran_test.py --write    # also change every light, one by one and all at once
python3 amaran_test.py --node 400U5-55C99F --write   # only one light
```

`--write` physically changes your lights. Each light's on/off state, colour
temperature and brightness are saved first and restored afterwards. The API
cannot report which colour mode (CCT, HSI, RGB or effect) a light was in, so
lights are always left in CCT mode.

The script exits with status 0 when every test passes and 1 otherwise.

## API notes

- Each request carries a token made by encrypting the current Unix time with
  the secret key (AES-256-GCM). Tokens expire after 10 seconds, so the tools
  make a new one for every request.
- A light processes at most one request every 200 ms. If several requests
  reach the same light within that window, only the last one takes effect.
- Error responses don't have a top-level `request_id`. The original request
  is echoed under `request` instead, and the client matches on that.

## License

MIT. See [LICENSE](LICENSE).
