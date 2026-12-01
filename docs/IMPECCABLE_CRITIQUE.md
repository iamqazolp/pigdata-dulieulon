# Impeccable UI Critique — PigData Fraud Monitor (`serving/static/`)

## 1. Design Direction
- **Product:** Real-time financial fraud monitor for Big Data pipeline operators (`Binance`, `Bitcoin`, `Fraud Injector`).
- **Character:** `exact, quiet, technical`
- **World:** Financial telemetry & systems observability desk — cool light graphite-slate neutrals (`#f5f7f9` page, `#ffffff` surfaces, `#eef1f5` raised controls, `rgba(15, 23, 42, 0.08)` hairlines).
- **Typography:** `IBM Plex Sans` (400 / 500 / 600) + `IBM Plex Mono` (`tabular-nums` for every figure, timestamp, latency, and address). Zero uppercase tracked headers, zero weights 700–900.
- **Color Restraint:** Single intentional deep teal accent (`#0f766e`) for active selection, F1 emphasis, and primary series; muted semantic green (`#15803d`) and crimson (`#b91c1c`) reserved solely for `TP` / `FP` labels.
- **Low-Text Discipline:** Zero paragraphs, zero hero subtitles, zero emojis, zero nested cards, zero decorative icons or sparklines inside KPI cards.

## 2. Automated Audit (`impeccable detect`) & Visual Critique Log

### Round 1 — Initial Build (`desktop_v1_tps`, `desktop_v1_acc`, `mobile_v1`)
- **Automated scan (`impeccable detect`):**
  - Primary anti-patterns: **0** (desktop `1440×900`, mobile `390×844`, static files).
  - Advisories caught:
    1. `[flat-type-hierarchy]` — `body 13px`, `h2 16px`, `h1 18px` (max step `1.23:1`, below `1.25:1`).
    2. `[em-dash-overuse]` — 9 literal `—` placeholder characters in static `index.html`.
- **Visual & UX Critique (Playwright screenshots):**
  3. **Right x-axis tick clipped (`High`):** `02:06:00` clipped to `02:06:(` at `pad.right = 16` with `text-anchor="middle"`.
  4. **Accuracy chart vertical range (`Medium-High`):** `0–100%` Y-axis squashed `87–93%` precision/recall curves into the top 10% of the plot.
  5. **Split-row height mismatch (`Medium`):** `Top addresses` stopped ~60px short of the `Throughput` chart bottom (`align-items: start`).
  6. **Mobile horizontal overflow (`Medium`):** `documentElement.scrollWidth > clientWidth` at `390×844`; `104.1 ev/s` wrapped onto 2 lines and `Latest alerts` clipped the `Label` column.
  7. **Unit & hover polish (`Low-Medium`):** BTC alert rows lacked `BTC` suffix (unlike `Thresholds`), and points used native `<title>` tooltips instead of an inline readout.

### Round 2 — Fixes Applied
1. Raised `h1.brand-name` to `22px` (`22 / 16 = 1.375:1`), eliminating `flat-type-hierarchy`.
2. Replaced static `—` placeholders with `0` / `Loading` initial states, eliminating `em-dash-overuse`.
3. Anchored chart x-ticks (`start` / `middle` / `end`) and widened `pad.right = 20`, fixing tick clipping completely.
4. Switched `Live accuracy` Y-axis to dynamic domain (`80% / 85% / 90% / 95% / 100%` in 25% grid steps) with live hover readout in `.chart-foot`.
5. Set `.split-row { align-items: stretch; }` and `.panel { min-width: 0; }` so both split rows balance cleanly on desktop and never overflow on mobile.
6. Styled `ev/s` with `.kpi-unit` (`16px` desktop / `13px` mobile, `white-space: nowrap`), hid `Time` & `Latency` columns below `640px`, and tightened mobile topbar spacing.
7. Standardized `BTC` / `$` currency suffixes across `Latest alerts` and `Thresholds`.

### Final Verification Result
| Check | Viewport / Scope | Result |
|---|---|---|
| `impeccable detect` (Desktop) | `http://127.0.0.1:13002` · `1440×900` | **Exit 0 · 0 anti-patterns · 0 advisories** |
| `impeccable detect` (Mobile) | `http://127.0.0.1:13002` · `390×844` | **Exit 0 · 0 anti-patterns · 0 advisories** |
| Horizontal Overflow Check | `390×844` (Playwright DOM check) | **`False` (0px overflow)** |
| Visual Inspection | `docs/charts/dashboard_*.png` | Balanced rows, crisp tabular numbers, zero clipping |

## 3. Dashboard Screenshots

### Desktop — Overview & Throughput (`1440×900`)
![Dashboard Desktop Overview](charts/dashboard_desktop.png)

### Desktop — Live Accuracy: Precision & Recall (`1440×900`)
![Dashboard Accuracy View](charts/dashboard_accuracy.png)

### Desktop — Rule Filter (`Amount`) (`1440×900`)
![Dashboard Filtered View](charts/dashboard_filtered.png)

### Mobile — Responsive Portrait (`390×844`)
![Dashboard Mobile View](charts/dashboard_mobile.png)
