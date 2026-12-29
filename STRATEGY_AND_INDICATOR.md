# Strategy & Indicator Specification — Small Float Momentum

Combines the real-time scanner logic from `C:\Claude\Stock Scanner` with the **SMB Capital Low-Float Momentum** setup (*"If I were starting over with a small account, this is the ONE setup I'd use"*, YouTube: `https://www.youtube.com/watch?v=1mAsLvzsQmM`).

## 1. Core Thesis

Low-float momentum stocks experience explosive moves when sudden buying interest collides with limited share supply, often amplified by momentum buyers, late chasers, and trapped short sellers. Rather than chasing the first spike, the indicator waits for a **tight consolidation base holding above VWAP with declining volume**, then confirms entry on a **volume-expanding breakout** with a clearly defined technical stop and risk-based position size.

## 2. Combined Scanner Rules

All tickers are filtered to common stocks (`CS`) and ADRs (`ADRC`) — ETFs, warrants, units, and OTC are excluded.

### Original Stock Scanner Rules
| Scan | Rule Summary |
| --- | --- |
| **HOD Momentum** | `$1–$20`, Float `≤ 50M` (blank allowed by default), Chg `≥ 5%`, Time-adjusted RVOL `≥ 2x`, Vol `≥ 50K`, 5m Vol `≥ 10K`. Repeats merged over 5s (capped). |
| **Gappers** | Price `≥ $1`, Gap `≥ 4%`, Vol `≥ 50K`. Uses last price before 09:30 ET, official open after 09:30 ET. |
| **PMH Break** | `09:30–09:45 ET`: 1-min close above **both** PMH and PDH, RVOL `≥ 1.5x`, Avg Vol `≥ 300K`, bar vol `≥ 2x` recent average. Once per symbol per day. |
| **Halts** | LULD Halt (`i=17`) and Resume (`i=18`) events (real-time Stocks Advanced feed). |

### Video Scanners (SMB Capital)
| Scanner | Filter Logic |
| --- | --- |
| **S1 — Premarket Movers** | `$1–$20`, PM Chg `≥ 20%`, PM Vol `≥ 500K`, Float `≤ 50M` |
| **S2 — High Relative Volume** | `$1–$20`, Chg `≥ 25%`, Vol `≥ 1M`, Simple Day RVOL (`cum_vol / 20d_avg`) `≥ 5.0x` *(recommended starting scanner)* |
| **S3 — Near HOD Above VWAP** | `$1–$20`, Chg `≥ 20%`, Vol `≥ 2M`, `Price > VWAP`, Distance from HOD `≤ 20%` |

## 3. Automated Chart Indicator Math (`app/indicator.py`)

### Session VWAP
Calculated cumulatively from `04:00 ET` using typical price:

$$\text{VWAP}_t = \frac{\sum_{k=1}^{t} \left(\frac{H_k + L_k + C_k}{3}\right) \cdot V_k}{\sum_{k=1}^{t} V_k}$$

### Valid Consolidation Base (`[i..j]`)
A window of closed 1-minute bars (`8 ≤ length ≤ 60`) qualifies as a base when all hold:
1. **Tight range:** $(\text{range\_high} - \text{range\_low}) / \text{range\_low} \times 100 \le 15\%$
2. **Holds above VWAP:** at least `80%` of closes `≥ VWAP`, last `3` bars all close `≥ VWAP`, and `range_low ≥ min(VWAP) × 0.985`
3. **Near session high:** `(running_high - range_high) / running_high × 100 ≤ 20%`
4. **Declining volume:** either second-half avg volume `≤ 0.85 ×` first-half avg volume, OR base avg volume `≤ 0.70 ×` the 5-bar pre-base impulse avg volume.

### Volume-Confirmed Breakout
On the bar following a valid base (or live forming bar):
- `Close > range_high`
- `Volume ≥ 2.5 × base_avg_vol`
- **Grade:** `A+` (`≥ 4.0x`), `A` (`≥ 3.0x`), `B` (`≥ 2.5x`)

### Entry, Stop & Position Size
- `Entry = range_high + $0.01`
- `Stop  = range_low  - $0.01`
- `Risk/Share = max($0.01, Entry - Stop)`
- `Shares = floor(Risk Budget / Risk/Share)` (default budget `$50`, adjustable live in UI)
- `2R Target = Entry + 2 × Risk/Share`
- `3R Target = Entry + 3 × Risk/Share`

### Upside LULD Halt Trailing Stop
If a stock halts up (`LULD 17`) after a breakout at a price above `Entry`:
- `Trail Stop = halt_price - $0.01`
- Displayed as an amber dashed `HALT STOP` line on the chart and promoted to the top of the **Setups** queue (`HALT_TRAIL`).

## 4. Video Reference Examples

| Ticker | Example Setup | Simulated in `run_demo.bat`? |
| --- | --- | --- |
| **JEM** | `$1.85 → $17.20`, 29-min base `$5.39–$5.93` above VWAP, `4.22x` breakout vol, halt at `$7.09` | Yes (base → breakout ~25s → halt ~55s → resume higher) |
| **XHG** | Reclaimed VWAP, base under `$4.83` HOD, `8x+` breakout vol | Yes (base → breakout ~75s) |
| **AKAN** | `380K` avg vol, `89M` day vol (`235x` RVOL), base `$0.97–$1.08` with ~75% vol contraction, `8x` breakout vol | Yes (base → breakout ~110s) |
