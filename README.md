# 🏀 Scorebug API — Quick Start & Reference

## Setup

```bash
# No npm install needed — uses only Node.js built-ins
node server.js
```

Then open:
- **Control panel** → http://localhost:3000/control.html
- **OBS Browser Source** → http://localhost:3000/overlay.html  (1920×1080, transparent bg)

> **File mode**: You can still open the HTML files directly without the server.
> Everything works via localStorage + BroadcastChannel in that case — you just won't have the API.

---

## REST API

All endpoints accept/return JSON. All origins are CORS-allowed.

### `GET /api/state`
Returns the full current state.
```json
{
  "state":   { ... },
  "logos":   { "homeLogoData": null, "awayLogoData": null },
  "display": { ... }
}
```

### `POST /api/state`
Merge-patch any game state fields. Send only the fields you want to change.

```bash
curl -X POST http://localhost:3000/api/state \
  -H "Content-Type: application/json" \
  -d '{"homeScore": 42, "gameClock": "4:22"}'
```

**State fields:**

| Field | Type | Description |
|-------|------|-------------|
| `homeAbbr` | string | Home abbreviation (max 3 chars) |
| `homeName` | string | Home full name |
| `homeScore` | number | Home score (≥ 0) |
| `homeColor` | string | Hex color e.g. `#C8102E` |
| `homeTimeouts` | number | Remaining timeouts (0–7) |
| `homeFouls` | number | Foul count |
| `homeBonus` | boolean | In bonus |
| `homeDoubleBonus` | boolean | In double bonus |
| `awayAbbr` | string | Away abbreviation |
| `awayName` | string | Away full name |
| `awayScore` | number | Away score |
| `awayColor` | string | Hex color |
| `awayTimeouts` | number | Remaining timeouts |
| `awayFouls` | number | Foul count |
| `awayBonus` | boolean | In bonus |
| `awayDoubleBonus` | boolean | In double bonus |
| `quarter` | number | Period number (1–6) |
| `gameClock` | string | `"MM:SS"` e.g. `"8:42"` |
| `shotClock` | number | Shot clock value (0–24) |
| `clockRunning` | boolean | Whether clock is ticking |
| `possession` | string | `"home"` \| `"away"` \| `"none"` |
| `period` | string | `"Q1"` \| `"Q2"` \| `"Q3"` \| `"Q4"` \| `"OT"` \| `"2OT"` |

---

### `POST /api/logos`
Set team logos as base64 data URIs.

```bash
curl -X POST http://localhost:3000/api/logos \
  -H "Content-Type: application/json" \
  -d '{"homeLogoData": "data:image/png;base64,..."}'
```

| Field | Type | Description |
|-------|------|-------------|
| `homeLogoData` | string | `data:image/png;base64,...` or `null` |
| `awayLogoData` | string | `data:image/png;base64,...` or `null` |

---

### `POST /api/display`
Toggle overlay elements on/off.

```bash
curl -X POST http://localhost:3000/api/display \
  -H "Content-Type: application/json" \
  -d '{"showShotClock": false, "showFouls": true}'
```

| Field | Type | Description |
|-------|------|-------------|
| `showShotClock` | boolean | Show shot clock |
| `showTimeouts` | boolean | Show timeout pips |
| `showFouls` | boolean | Show foul count & bonus |
| `showTeamName` | boolean | Show team name subtitle |
| `showTeamLogo` | boolean | Show logo / color swatch |
| `showPossession` | boolean | Show possession indicator |
| `showPeriod` | boolean | Show period label |

---

### `POST /api/reset`
Resets all game state and logos to defaults. Display toggles are preserved.

```bash
curl -X POST http://localhost:3000/api/reset
```

---

### `GET /api/schema`
Returns field names, types, and descriptions for all endpoints — useful for auto-generating OCR mappings.

---

## SSE Stream  (`GET /api/events`)

Connect to receive real-time push updates. No polling needed.

```javascript
const es = new EventSource('http://localhost:3000/api/events');
es.addEventListener('state', (e) => {
  const { state, logos, display } = JSON.parse(e.data);
  console.log('Score:', state.homeScore, '-', state.awayScore);
});
```

- An initial full snapshot is sent immediately on connect
- Subsequent events fire only when state changes
- `logos` is included only when logo data actually changed (it's large)
- A `: keep-alive` comment is sent every 15s to prevent proxy timeouts

---

## OCR Integration Pattern

Your OCR program can POST at whatever rate it reads — the server debounces
rapid updates with `setImmediate` so 1000 POSTs/sec are merged into ~1
broadcast per event loop tick (sub-millisecond batching).

**Recommended Python pattern:**

```python
import requests, time

API = "http://localhost:3000/api/state"

def push(fields: dict):
    """Fire-and-forget — don't block on slow network."""
    try:
        requests.post(API, json=fields, timeout=0.5)
    except Exception:
        pass

# Your OCR loop:
while True:
    home_score, away_score, clock = read_scoreboard_ocr()
    push({
        "homeScore": home_score,
        "awayScore": away_score,
        "gameClock": clock,
    })
    # No need to throttle — server handles it
    time.sleep(0.001)  # 1ms
```

**For even lower latency**, use a persistent `requests.Session` and keep-alive:

```python
import requests, threading

session = requests.Session()
session.headers.update({"Content-Type": "application/json"})

def push(fields):
    threading.Thread(
        target=lambda: session.post("http://localhost:3000/api/state", json=fields),
        daemon=True
    ).start()
```
