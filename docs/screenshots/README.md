# Screenshots

Captured from the running stack against **live Chennai MTC data** — no mockups, no
placeholder content. Every figure on screen came from the real pipeline.

Regenerate with [`docs/capture-screenshots.mjs`](../capture-screenshots.mjs); see
[Recapturing](#recapturing) below.

All desktop shots are 2880×1800 (1440×900 at 2× DPI). Mobile is 1170×2532 (iPhone-class,
390×844 at 3×).

| File | Size | Shows | Use it for |
|---|---|---|---|
| `01-splash.png` | 2880×1800 | Animated bus splash on launch | Hero / first impression |
| `02-dashboard.png` | 2880×1800 | Main dashboard above the fold | **Primary portfolio image** |
| `03-dashboard-full.png` | 2880×5492 | Entire page, top to bottom | Full-page scroll preview |
| `04-kafka-pipeline.png` | 2880×1800 | Live Kafka architecture diagram | **The technical centrepiece** |
| `05-route-cards.png` | 2880×1800 | Route grid, filters, search, sort | UI / component work |
| `06-add-route-modal.png` | 2880×1800 | Add-route dialog with validation | Forms and interaction design |
| `07-delay-alert-popup.png` | 2880×1800 | Delay alert with animated mascot | Motion / illustration work |
| `08-delay-history-chart.png` | 2880×1800 | Hand-built SVG delay chart | Data visualisation |
| `09-mobile.png` | 1170×2532 | Mobile viewport | Responsive design |
| `10-mobile-full.png` | 1170×10458 | Full mobile page | Responsive, full scroll |

## Which two to lead with

If your portfolio only has room for a couple:

1. **`02-dashboard.png`** — establishes what the product is at a glance.
2. **`04-kafka-pipeline.png`** — the differentiator. It is a live view of the broker, and
   the `route-delays` row shows **P0 = 3.8k, P3 = 3.2k and the other four partitions at
   zero**. That is not a stylised diagram: only two route keys exist, and `murmur2(key) % 6`
   sends them to exactly those two partitions. The caption underneath states the mapping and
   confirms it against the broker's own non-empty partitions.

   Talking point: *"the diagram computes partitions with Kafka's real partitioner and
   verifies itself against the broker."*

## Worth knowing when you write captions

- The delay figures read **"min early"** because Chennai buses were genuinely running ahead
  of schedule at capture time. Not a bug, and arguably a better demonstration than a
  contrived delay — the app reports what is true. Recapture during heavier traffic if you
  want red `SEVERE` cards.
- The connection chip reads **LIVE** in every shot; the capture waits for the SSE stream to
  connect before firing, so nothing is caught mid-handshake.
- `07` shows the mascot with sample copy so the component is visible on demand rather than
  waiting for a real severe delay to occur.

## Recapturing

Needs the stack running and Chrome with a debug port open.

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.apps.local.yml up -d
```

```bash
"C:\Program Files\Google\Chrome\Application\chrome.exe" --headless=new --disable-gpu --hide-scrollbars --remote-debugging-port=9222 --user-data-dir=%TEMP%\tp-capture about:blank
```

```bash
node docs/capture-screenshots.mjs docs/screenshots 9222
```

It drives Chrome over the DevTools Protocol rather than the `--screenshot` flag, because the
app never goes idle — infinite CSS animations plus 4s and 20s polling intervals mean
`--virtual-time-budget` hangs indefinitely. CDP also allows waiting for real data, opening
dialogs, and capturing full-page rather than just the viewport.
