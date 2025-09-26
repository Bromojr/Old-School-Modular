# Alpaca WebSocket + Trade-Based Aggregation + Partial-Bar Trading

This guide teaches another AI agent how to connect to Alpaca WebSocket feeds, aggregate real-time trades into higher-timeframe bars using the same rules as this project, and enable partial-bar trading safely.

Audience: AI agents or developers implementing real-time event-driven trading pipelines.

## Scope and Goals
- Subscribe to Alpaca StockDataStream trades (SIP feed recommended)
- Aggregate trades into N-minute bars exactly as in this project (start-labeled bars)
- Finalize bars with a short grace period and reopen on late trades
- Support optional partial-bar trading with correct gating and signal timing
- Maintain UTC internally; convert only for UX (e.g., plots)

## High-Level Pipeline
1) WebSocket receives trade events for the symbol
2) Each trade is forwarded to the Aggregator
3) Aggregator assigns the trade to a timeframe bucket and updates the in-memory bar
4) When a bucket boundary is crossed, schedule finalize with a short grace period
5) Finalization inserts the finalized bar, computes signals, and invokes callbacks
6) If partial-bar trading is enabled, partial updates may also invoke callbacks

### Minimal end-to-end flow (event-driven)
- StockDataStream(trades) → on_trade(trade)
- Aggregator.append_trade(trade)
- Aggregator updates active partial bar
- On boundary: schedule finalize (grace); calculate signals; callback finalized bar
- If partial allowed: callback partial bar updates at configured cadence

## WebSocket Subscription
- Use Alpaca `StockDataStream` and subscribe to trade events for the target symbol.
- Use SIP feed when possible for best coverage.

Example (from this project):
<augment_code_snippet path="modules/data_stream.py" mode="EXCERPT">
````python
from alpaca.data.live import StockDataStream
...
self.stream = StockDataStream(
    api_key=secrets.APCA_API_KEY_ID,
    secret_key=secrets.APCA_API_SECRET_KEY,
    feed=DataFeed.SIP,
)
````
</augment_code_snippet>

Forward each trade to the Aggregator:
<augment_code_snippet path="modules/data_stream.py" mode="EXCERPT">
````python
# Inside trade callback
if self.aggregator:
    await self.aggregator.append_trade(trade)
````
</augment_code_snippet>

## Trade-Based Aggregation Rules
The Aggregator bins trades into higher-timeframe bars using consistent, start-labeled timestamps so historical and live bars align one-to-one by timestamp.

Key rules implemented here:
- Start-labeled bars: a bar labeled T covers [T .. T+timeframe)
- Bucket key = floor(timestamp / timeframe_minutes)
- Session awareness: label bars with session_type (pre, regular, post) for clarity
- snap_to_boundaries: if True, ignore trades before first aligned boundary
- reopen_for_late_trades: cancel pending finalize if late trades arrive within grace
- Hybrid safety: a timer finalizes at the natural boundary as a safety net

Excerpts:
<augment_code_snippet path="modules/aggregator.py" mode="EXCERPT">
````python
class Aggregator:
    # append trade into active bucket; on boundary, schedule finalize
    async def append_trade(self, trade):
        # 1) bucket key  2) finalize old  3) update O/H/L/C/Vol  4) partial upsert
````
</augment_code_snippet>

<augment_code_snippet path="modules/aggregator.py" mode="EXCERPT">
````python
self._request_finalize_current_aggregator()
# Reopen if late trades arrive within grace
self._pending_finalize_task = loop.create_task(self._delayed_finalize())
````
</augment_code_snippet>

<augment_code_snippet path="modules/aggregator.py" mode="EXCERPT">
````python
async def finalize_active_aggregator(self):
    # mark finalized=1, upsert, compute signals, enqueue, callback
    self._completed_bars.append(agg_bar_obj)
````
</augment_code_snippet>

## Partial-Bar Trading Policy
Partial bars are the in-progress bar within the current timeframe window. You may trade on partial bars only when explicitly enabled and at the correct cadence.

Controls (from config via Aggregator):
- SIGNAL_CALCULATION_MODE: one of
  - "FINALIZED_ONLY" → calculate signals only for finalized bars
  - "TICK" → calculate signals every trade
  - "<seconds>" → calculate signals at most once every N seconds
- ALLOW_PARTIAL_BAR_TRADING: boolean gate; if False, do not callback on partial bars

Behavior:
- Finalized bars always compute signals and can trigger trading
- Partial-bar callbacks require BOTH:
  - ALLOW_PARTIAL_BAR_TRADING = True
  - SIGNAL_CALCULATION_MODE != "FINALIZED_ONLY"

Excerpts:
<augment_code_snippet path="modules/aggregator.py" mode="EXCERPT">
````python
self._signal_calc_mode = getattr(bot_config, 'SIGNAL_CALCULATION_MODE', 'FINALIZED_ONLY')
self._allow_partial_trading = getattr(bot_config, 'ALLOW_PARTIAL_BAR_TRADING', False)
````
</augment_code_snippet>

<augment_code_snippet path="modules/aggregator.py" mode="EXCERPT">
````python
if finalized == 0:
    if self._allow_partial_trading and self._on_aggregated_bar_callback:
        self._schedule_callback(bar_obj)
````
</augment_code_snippet>

## Callback Contract
Register a single callback that receives both finalized and (optional) partial bars.
- The bar object fields include: `timestamp`, `open`, `high`, `low`, `close`, `volume`, `trade_count`, `vwap`, `finalized` (0/1), `session_type`, and `table_name`.

Set the callback:
<augment_code_snippet path="modules/data_stream.py" mode="EXCERPT">
````python
self.aggregator.set_on_aggregated_bar_callback(
    self._on_aggregated_bar_finalized
)
````
</augment_code_snippet>

Bar object shape:
<augment_code_snippet path="modules/aggregator.py" mode="EXCERPT">
````python
# AggregatedBar fields
bar_obj.finalized = row_data["finalized"]
bar_obj.table_name = self._aggregator_table_name
````
</augment_code_snippet>

Trading logic should branch on `bar.finalized == 1` vs partial. If partial trading is enabled, ensure your order sizing and risk checks handle mid-bar updates safely.

## Timestamping and Timezones
- Normalize all ingestion and storage to UTC; use timezone-aware `datetime` values
- Convert only for UI/plotting
- The Aggregator computes a bar boundary timestamp (start-labeled) to match historical data exactly

## Warmup/Backfill for Signal Readiness
To avoid NaNs and ensure correct signals at startup:
- Fetch sufficient historical bars for the configured timeframe and indicators
- Ensure that your latest historical bar aligns with the Aggregator’s timestamping
- Start streaming and aggregation after warmup is complete
- Only enable trading once the primary signal is present for the latest bar

## Robustness and Health
- Connection watchdog + automatic reconnection for the WebSocket
- Backpressure-safe: do minimal work in the trade callback; heavier work in Aggregator
- Idempotent upserts: partial bars UPDATE the same row; finalized bars set `finalized=1`
- Hybrid finalize: both event-driven grace and a timer safety-net at natural boundaries

## Minimal Integration Pseudocode
Use this as a compact blueprint for another agent:
<augment_code_snippet mode="EXCERPT">
````python
# 1) Warmup historical data for timeframe/signals
historical = HistoricalData(...)
historical.warmup(symbol, timeframe, lookback)

# 2) Create aggregator with same parameters
agg = Aggregator(
    aggregated_timeframe_str=timeframe,  # e.g., "5Min"
    snap_to_boundaries=False,
    historical_data=historical,
)
agg.set_on_aggregated_bar_callback(on_bar)

# 3) Start WebSocket and route trades to aggregator
stream = StockDataStream(api_key=..., secret_key=..., feed=DataFeed.SIP)
stream.subscribe_trades(symbol, lambda t: asyncio.create_task(agg.append_trade(t)))
await stream.run()

# 4) Handle bars
async def on_bar(bar):
    if bar.finalized == 1:
        await trading_logic.handle_finalized_bar(bar)
    else:
        # Optional partial-bar trading if enabled and cadence allows
        await trading_logic.handle_partial_bar(bar)
````
</augment_code_snippet>

## Behavioral Guarantees and Edge Cases
- Late trades: within grace window, finalization is canceled and the bar is updated
- Session flips: if session_type changes (pre→regular→post), the aggregator rotates bars
- Snap-to-boundaries=True: no partials before a clean boundary is seen
- Duplicate finalization is prevented with internal locks and flags
- Partial bar frequency: governed by SIGNAL_CALCULATION_MODE; avoid per-trade if too noisy

## Testing Checklist (for another AI agent)
- Startup:
  - Warmup loads and produces valid signals for last historical bar
  - First partial bar arrives and upserts (finalized=0) without duplicate rows
- Finalization:
  - Bar finalizes exactly at boundary + grace; signals computed once
  - Late trade within grace reopens/cancels pending finalize correctly
- Partial Trading:
  - Disabled path: no partial callbacks
  - Enabled path: callbacks respect cadence; decisions don’t spam orders mid-bar
- Timezones:
  - All internal timestamps are UTC; plotting/UI convert to local as needed

## Acceptance Criteria
- WebSocket stream remains healthy with automatic reconnection
- Aggregation produces start-labeled bars that match historical timestamps
- Finalized bars always compute signals and trigger callbacks
- Partial-bar callbacks only occur when allowed and at the configured cadence
- Trading logic cleanly branches on `bar.finalized`
- No market orders if your strategy forbids them; use your order manager’s pegged limits

## Grace Period: definition and implementation

What “grace” means
- A small delay after the natural bar boundary (e.g., 10:15:00 for a 15‑minute bar) before finalizing.
- Purpose: absorb late or out‑of‑order trades caused by jitter/latency/clock skew so they still count in the bar that just ended.

How it works in this Aggregator
- At boundary: schedule finalize for boundary + grace.
<augment_code_snippet path="modules/aggregator.py" mode="EXCERPT">
````python
def _request_finalize_current_aggregator(self):
    if not self.reopen_for_late_trades:
        asyncio.create_task(self.finalize_active_aggregator()); return
    if self._pending_finalize_task and not self._pending_finalize_task.done():
        self._pending_finalize_task.cancel()
    self._pending_finalize_task = asyncio.get_running_loop().create_task(self._delayed_finalize())
````
</augment_code_snippet>

- Grace wait (delayed finalize):
<augment_code_snippet path="modules/aggregator.py" mode="EXCERPT">
````python
async def _delayed_finalize(self):
    delay_sec = self.grace_period_us / 1e6
    try:
        await asyncio.sleep(delay_sec)
    except asyncio.CancelledError:
        return
    asyncio.create_task(self.finalize_active_aggregator())
````
</augment_code_snippet>

- During grace: a trade for the just‑ended bucket cancels pending finalize, updates the bar, and reschedules finalize.
<augment_code_snippet path="modules/aggregator.py" mode="EXCERPT">
````python
if self._pending_finalize_task and self.reopen_for_late_trades:
    self._pending_finalize_task.cancel()
    self._pending_finalize_task = None
self._update_aggregator_trade(trade)
````
</augment_code_snippet>

- After grace elapses: finalize (finalized=1), compute signals, and emit the finalized callback.
<augment_code_snippet path="modules/aggregator.py" mode="EXCERPT">
````python
async def finalize_active_aggregator(self):
    async with self._safe_finalization_lock():
        row = {..., "finalized": 1, ...}
        await self._upsert_aggregator_row(df_final, self._aggregator_table_name, is_partial=False)
        self._completed_bars.append(agg_bar_obj)
````
</augment_code_snippet>

Why it matters
- Too small grace: miss slightly late trades → misalignment vs historical; churn from reopen/cancel.
- Too large grace: delays your finalized signals/trades unnecessarily.
- Typical range (SIP equities): 0.5–2.0 seconds. Tune using observed late‑trade distribution.

Implementation knobs
- grace_period_us (microseconds): total delay after boundary before finalizing.
- reopen_for_late_trades (bool): if true, allow cancel/reschedule during grace when late trades arrive.
- snap_to_boundaries (bool): if true, ignore pre‑boundary partials before the first aligned boundary.
- Hybrid safety timer: separate natural‑boundary timer ensures finalization even if boundary events are missed.

Agent implementation checklist
- Compute bucket by trade.timestamp in UTC; use start‑labeled boundary.
- On boundary: schedule finalize with grace; start new active bar for the next bucket.
- During grace: cancel pending finalize if a trade belongs to the prior bucket; update and reschedule.
- On grace end: finalize once, compute signals, emit callback; do not reopen finalized bars.
- Keep trade callback lightweight; do DB/signal work in the Aggregator.

### Recommended defaults and quick-start config

For equities on SIP feed (typical):
- reopen_for_late_trades: True (allows cancel/reschedule within grace)
- grace_period_us: 1_500_000 (≈ 1.5 seconds). Tune within 0.5–2.0s based on observed late-trade distribution
- snap_to_boundaries: False (accept initial partials); set True only if you must ignore pre-boundary partials
- Safety timer: enable a natural-boundary finalize timer as a backup to event-driven finalization

Example Aggregator construction:
<augment_code_snippet path="modules/aggregator.py" mode="EXCERPT">
````python
agg = Aggregator(
    aggregated_timeframe_str="5Min",
    snap_to_boundaries=False,
    historical_data=historical,
    reopen_for_late_trades=True,
    grace_period_us=1_500_000,
)
````
</augment_code_snippet>

If you centralize settings, read these from your config and pass them into Aggregator at construction time; avoid hardcoding in multiple places.



## Event Flow Diagram (for agents)
```mermaid
sequenceDiagram
    autonumber
    participant WS as Alpaca StockDataStream
    participant AGG as Aggregator
    participant DB as DataCache/DB
    participant SIG as Signal Calc
    participant TL as Trading Logic

    WS->>AGG: Trade(symbol, price, size, ts)
    AGG->>AGG: Update in-memory partial bar (O/H/L/C/Vol/cnt)
    AGG-->>DB: Upsert partial bar (finalized=0) [optional]
    AGG-->>SIG: Compute signals (per mode) [optional]
    AGG-->>TL: on_bar(partial) [only if allowed]

    note over AGG: Boundary crossed
    AGG->>AGG: Schedule finalize (grace)
    WS-->>AGG: Late trade within grace? cancel + update

    AGG->>AGG: Finalize bar (finalized=1)
    AGG->>DB: Upsert finalized bar
    AGG->>SIG: Compute signals (always)
    AGG->>TL: on_bar(finalized)
```

## Expanded Testing Playbook
- Unit: Aggregator bucketing
  - Given trades spanning N minutes, verify bucket keys map to start-labeled timestamps
  - Verify snap_to_boundaries=True ignores pre-boundary trades
- Unit: Finalization mechanics
  - Boundary triggers a finalize task; late trade within grace cancels and updates; timer safety finalizes when no more events arrive
- Unit: Partial updates
  - Partial bar upsert updates the same row (no duplicates) with finalized=0
  - Partial callback only when ALLOW_PARTIAL_BAR_TRADING=True and mode != FINALIZED_ONLY
- Unit: Signal timing
  - Finalized bars always compute signals
  - Partial bars compute signals per SIGNAL_CALCULATION_MODE cadence
- Integration: Stream → Aggregator → DB → Trading Logic
  - Simulate a sequence of trades across 2+ buckets; assert exactly one finalized callback per bucket and zero/expected number of partial callbacks depending on config
  - Validate that timestamps of finalized bars match historical start-labeled values
- Edge cases
  - Session flip (pre→regular→post) rotates bars and preserves alignment
  - Reconnection: temporary WS drop resumes without double finalization or missed finalize
  - Empty minute (no trades): no bar created; next trade creates next bucket with correct start label
- Performance
  - Trade callback remains O(1) with minimal awaits
  - No unbounded queues; memory stable during bursty periods

## Do / Don’t for Agents
- Do
  - Use UTC everywhere internally; convert only for presentation
  - Use start-labeled timestamps so live bars match historical bars exactly
  - Gate partial-bar trading with ALLOW_PARTIAL_BAR_TRADING and respect SIGNAL_CALCULATION_MODE
  - Keep trade callback lightweight; push work into Aggregator
  - Use pegged limits (never market orders) if strategy prohibits market orders
  - Cancel opposing open orders before exits; allow exits regardless of buying power
- Don’t
  - Don’t compute signals on stale datasets that exclude the current bar
  - Don’t emit partial callbacks when FINALIZED_ONLY is set
  - Don’t create new rows for partial updates—upsert the same timestamped row
  - Don’t assume local timezones for storage or comparison
  - Don’t finalize twice for the same bucket; use internal locks/flags

## Troubleshooting & Diagnostics
- Duplicate partial rows
  - Cause: timestamp precision mismatch or missing upsert
  - Check: partial upsert uses the bar boundary timestamp (floored to seconds) and same table name
- Finalized bar missing signals
  - Cause: signals computed before upsert or without including current row
  - Fix: compute signals after upsert; include current row in calc when needed
- Live vs historical misalignment
  - Cause: using trade timestamp instead of boundary timestamp
  - Fix: use start-labeled boundary for both live and historical paths
- No partial callbacks
  - Check ALLOW_PARTIAL_BAR_TRADING and SIGNAL_CALCULATION_MODE != FINALIZED_ONLY
  - Ensure aggregator callback is set before starting the stream
- WebSocket stalls or closes
  - Use watchdog logs; ensure close() is awaited with a short timeout; enable auto-reconnect
- Timezone confusion
  - Ensure all persisted timestamps are timezone-aware UTC; only UI converts to local

---
References (click to view in repo):
- modules/data_stream.py (StockDataStream, callback wiring)
- modules/aggregator.py (trade-based aggregation, finalize/partial policies)
- README.md (project structure)
