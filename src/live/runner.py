"""One `DeploymentRunner` = one activated strategy: the live counterpart of
`BacktestEngine` for a single trade (intraday / sequential day, a BTST
today+tomorrow pair, or one positional expiry cycle).

Feature parity with the backtest engine, same rules, live prices:
  * strike selection (points / closest premium / premium range / ATM %),
    expiry labels (weekly / next weekly / monthly / next monthly), positional
    cycles (entry/exit N calendar weekdays before expiry, all legs on the
    cycle's expiry);
  * conditional entries: simple momentum (instrument or underlying, points
    or percent, up/down) and range breakout (instrument or underlying,
    High/Low, range window entry_time..range_end_time; BTST "tomorrow",
    positional N-days-before-expiry windows);
  * observation -> sequential legs (the parent is watched, never traded;
    its momentum / range trigger enters the sequential_leg, resolved fresh
    at that moment, with its own optional momentum / range);
  * per-leg SL / target (POINTS, PERCENT, UNDERLYING_*), trailing SL;
  * per-leg re-entries after SL / target: RE_ASAP(_REVERSE) = fresh strike
    now, RE_COST(_REVERSE) = same contract when price returns to cost,
    RE_MOMENTUM(_REVERSE) = fresh strike + the leg's momentum rule,
    LAZY_LEG = the lazy_leg definition (own side/type/strike/re-entries);
  * overall SL / target / trailing on combined MTM, overall re-entry
    RE_ASAP / RE_MOMENTUM (+REVERSE, flipping the side held at the breach);
  * BTST / positional carry days: monitoring resumes at delay_restart_time
    when is_delay_restart is on; square-off at exit_time on exit_date;
  * stop monitoring (is_stop_monitoring + stop_monitoring_time): from that
    clock time to the end of each day nothing is monitored and nothing
    enters; resting / open orders are cancelled, waits sleep until the next
    carry day's restart; open legs exit at exit_time.

Price-driven work happens inside feed callbacks on the event loop; order
placement runs in tasks so a slow broker never blocks a tick. Persistence
goes through the engine's ordered `DbWriter`.
"""
from src.core.modules import asyncio, time, math, datetime, date, timedelta, Optional, Any
from src.core import config
from src.core import constant
from src.core.constant import (
    QUANTITY, COST_BUFFER_PCT, OVERNIGHT_PAUSE_SECS, OVERNIGHT_REASON, RESTART_REASON, TERMINAL_STATUSES,
    MARGIN_ERROR_MARKERS, PREMIUM_TYPES, UNDERLYING_TYPES, OPEN_STATUSES, PENDING_STATUSES, MULTIDAY_TYPES,
    EXIT_RETRY_BASE_SECS, EXIT_RETRY_MAX_SECS, EXIT_RETRY_TRANSIENT_SECS, TRANSIENT_BROKER_MARKERS,
    SESSION_LOST_ERROR, NOT_RESTARTED_REASON, ENTRY_UNRESOLVED_ERROR,
)
from src.core.logger import get_logger
from src.live import deployment_store as store
from src.live.deployment_store import RESUME_HINT, is_resumable
from src.live.execution import (
    ExecutionSettings, LegExecution, limit_price, order_limit_price, mpp_price, round_tick, stop_limit_prices,
)
from src.live.strike_resolver import map_option_type, normalize_expiry_type, candidate_strikes, select_strike, PremiumNotMatched
from src.live.xts_client import SEG_BSEFO, SEG_BSECM, XTSError, XTSTransportError
from src.live.feed import Key, Candle
from src.live.brokers import Broker, OrderUpdate
from src.live.timeutil import (
    now_ist, today_ist, parse_hms, hms, at, secs_now, MARKET_CLOSE_SECS, MARKET_OPEN_SECS, to_naive_ist,
    weekdays_before_expiry, is_trading_day, next_trading_day, IST,
)

logger = get_logger(__name__)

LAST_EXIT_SECS = MARKET_CLOSE_SECS - 30           # never plan an exit later than 30 s before the close (15:39:30)
RESTART_EARLIEST_SECS = MARKET_OPEN_SECS + 5


def _prepare_meta(raw: dict, leg_number: int) -> dict:
    """Engine-ready copy of a leg definition (mapped option type, canonical
    expiry label). Nested lazy / sequential definitions stay raw and are
    prepared when they come into play."""
    meta = dict(raw)
    meta["leg_number"] = leg_number
    meta["_option_type"] = map_option_type(raw.get("option_type"))
    meta["_expiry_type"] = normalize_expiry_type(raw.get("expiry_type"))
    return meta


class LegState:
    __slots__ = (
        "leg_number", "meta", "attempt", "contract", "key", "side", "lots", "qty", "status", "kind",
        "entry_order_id", "entry_price", "entry_ts", "spot_at_entry", "sl", "tgt", "base_sl", "best_move",
        "trail_step", "trail_gain", "exit_order_id", "exit_price", "exit_ts", "exit_reason", "pnl",
        "live_leg_id", "error", "reentry_sl_left", "reentry_tgt_left", "entry_payload",
        "option_type", "entry_mode", "wait", "watch_key", "trigger", "trigger_up", "range_hi", "range_lo",
        "range_end_dt", "range_high_side", "wait_deadline", "seq_meta", "trade_id",
        "exit_fails", "next_exit_try", "last_exit_error", "wait_saved_at", "reconcile_miss",
        "exit_at_close", "enter_at_close", "exited_at_close",
        "ref_price", "sl_order_id", "sl_payload", "sl_busy", "next_trail_at",
    )

    def __init__(self, leg_number: int, meta: dict, attempt: int, side: str, entry_mode: str = "ENTRY",
                 kind: str = "trade"):
        self.leg_number, self.meta, self.attempt, self.side = leg_number, meta, attempt, side
        self.kind = kind                          # trade | observation
        self.entry_mode = entry_mode
        self.contract = None
        self.key: Key | None = None
        self.option_type = meta.get("_option_type") or "CE"
        self.lots = int(meta.get("lot_size") or 1)
        self.qty = 0
        self.status = "pending"                   # pending | waiting | entering | open | exiting | closed | error | skipped | done
        self.entry_order_id = self.exit_order_id = None
        self.entry_price = self.exit_price = None
        self.entry_ts = self.exit_ts = None
        self.spot_at_entry = None
        self.sl = self.tgt = self.base_sl = None
        self.best_move = 0.0
        self.trail_step = self.trail_gain = None
        self.exit_reason = None
        self.pnl = 0.0
        self.live_leg_id = None
        self.error = None
        self.reentry_sl_left = int(meta.get("reentry_sl_value") or 0) if meta.get("is_reentry_sl") else 0
        self.reentry_tgt_left = int(meta.get("reentry_target_value") or 0) if meta.get("is_reentry_target") else 0
        self.entry_payload = None
        # conditional-entry state
        self.wait: str | None = None              # momentum | range | cost
        self.watch_key: Key | None = None
        self.trigger: float | None = None
        self.trigger_up: bool = True
        self.range_hi = self.range_lo = None
        self.range_end_dt = None
        self.range_high_side = True
        self.wait_deadline = None
        self.seq_meta: dict | None = None         # observation legs: the sequential_leg to enter on trigger
        self.trade_id = 0                         # overall "trade" index (bumps on overall re-entry)
        self.exit_fails = 0                       # failed exit attempts (rejected / not filled)
        self.next_exit_try = 0.0                  # epoch before which SL/target must not re-fire an exit
        self.last_exit_error = None               # reason of the last failed exit (repeats are logged, not evented)
        self.exit_at_close: str | None = None     # "stoploss" | "target" triggered by the spot, exit pending at the close
        self.enter_at_close = False               # underlying momentum met, entry pending at the close
        self.exited_at_close = False              # the exit was sent at a candle close (its re-entry is immediate)
        self.wait_saved_at = 0.0                  # last time the pending wait (range hi/lo) was written to the DB
        self.reconcile_miss = 0                   # consecutive broker position checks that did not show this leg
        self.ref_price = None                     # intended entry price (tgt_sl_ref_price = TRIGGER)
        self.sl_order_id = None                   # the stop-loss resting at the broker as an SL-L order
        self.sl_payload = None
        self.sl_busy = False                      # an SL-L modify is in flight
        self.next_trail_at = 0.0                  # epoch of the next trailing-stop application

    @property
    def direction(self) -> int:
        return 1 if self.side == "BUY" else -1

    @property
    def spot_bullish(self) -> bool:
        return (self.option_type == "CE") == (self.side == "BUY")

    @property
    def is_open(self) -> bool:
        return self.status in OPEN_STATUSES

    def unrealised(self, ltp: float | None) -> float:
        if not self.is_open or self.entry_price is None or ltp is None:
            return 0.0
        return (ltp - self.entry_price) * self.direction * self.qty

    def tag(self, kind: str) -> str:
        return f"L{self.leg_number}A{self.attempt}{kind}"


class DeploymentRunner:
    REENTRY_CUTOFF_SECS = constant.REENTRY_CUTOFF_SECS
    STALE_LTP_SECS = constant.STALE_LTP_SECS
    STALE_WARN_EVERY_SECS = constant.STALE_WARN_EVERY_SECS
    RECONCILE_EVERY_SECS = constant.RECONCILE_EVERY_SECS
    RECONCILE_GRACE_SECS = constant.RECONCILE_GRACE_SECS

    def __init__(self, engine, dep: dict, feed, broker: Broker, restore: bool = False):
        self.engine = engine
        self.feed = feed
        self.store = feed.store
        self.broker = broker
        self.master = engine.master
        self.db = engine.db
        self.dep = dep
        self.id: int = dep["deployment_id"]
        self.user_id: int = dep["user_id"]
        self.restore = restore
        snap = dep["strategy_snapshot"]
        self.strategy: dict = snap["strategy"]
        self.leg_defs: list[dict] = [_prepare_meta(l, i) for i, l in enumerate(snap["legs"], start=1)]
        self.settings = ExecutionSettings.from_dict(dep["settings"])
        self.mode = dep["mode"]
        self.venue = "broker" if self.mode == "live" else "paper broker"
        self.trade_date: date = _as_date(dep["trade_date"])
        self.exit_date: date = _as_date(dep["exit_date"])
        self.strategy_type = str(self.strategy.get("strategy_type", "intraday")).lower()
        self.is_positional = self.strategy_type.startswith("positional")
        self.is_btst = self.strategy_type == "btst"
        self.is_multiday = self.is_btst or self.is_positional
        self.entry_secs = parse_hms(self.strategy["entry_time"]) \
            + int(self.strategy.get("entry_delay") or 0) * 60
        # Strategy execution time: advance the entry by up to 59 s (AlgoTest rule).
        # "Delay entry by" is applied per leg when its order is placed.
        self._exec_time_note = None
        if self.settings.strategy_execution_time:
            try:
                exec_secs = parse_hms(self.settings.strategy_execution_time)
            except (ValueError, IndexError):
                exec_secs = None
            if exec_secs is not None and self.entry_secs - 59 <= exec_secs <= self.entry_secs:
                self.entry_secs = exec_secs
            else:
                self._exec_time_note = (f"strategy_execution_time {self.settings.strategy_execution_time} ignored: it must be "
                                        f"within 59 s before the entry time {hms(self.entry_secs)}")
        self._leg_settings: dict[int, ExecutionSettings] = {}
        self.exit_secs = min(parse_hms(self.strategy["exit_time"])
                             + int(self.strategy.get("exit_delay") or 0) * 60, LAST_EXIT_SECS)
        self.entry_dt = at(self.trade_date, self.entry_secs)
        self.exit_dt = at(self.exit_date, self.exit_secs)
        self.cycle_expiry: date | None = None    # positional: the cycle's settlement expiry
        self.delay_restart_secs = None
        if self.is_multiday and self.strategy.get("is_delay_restart") and self.strategy.get("delay_restart_time"):
            self.delay_restart_secs = parse_hms(self.strategy["delay_restart_time"])
        self.stop_secs = None
        if self.strategy.get("is_stop_monitoring") and self.strategy.get("stop_monitoring_time"):
            self.stop_secs = parse_hms(self.strategy["stop_monitoring_time"])
        self._stopped_on: date | None = None      # the day whose stop-monitoring clean-up already ran

        self.status: str = dep["status"]
        self.status_reason: str | None = dep.get("status_reason")
        reason = self.status_reason or ""
        self.overnight_paused = (self.status == "paused" and reason.startswith(OVERNIGHT_REASON)) \
            or (self.status == "scheduled" and reason.startswith(RESTART_REASON))
        self.paused = self.status == "paused" or self.overnight_paused
        # recoverable error (AlgoTest's Error state): a later attempt (re-entry / lazy leg /
        # a wait that fired) failed; the open legs keep running, Resume retries the failed ones
        self.halted = is_resumable(dep)
        self.failed_legs: list[LegState] = []
        self._resuming = False                    # a Resume retry window is running
        self._resume_until: datetime | None = None
        self.last_unpaused: datetime | None = None
        self.restart_at: str | None = snap.get("restart_at")   # latest Restart, pending or done; never cleared
        self.legs: list[LegState] = []
        self._by_key: dict[Key, list[LegState]] = {}      # open legs by contract key
        self._waiting: list[LegState] = []                # legs with a pending conditional entry
        self._pending_reentries: list[tuple[LegState, str]] = []   # CANDLE_CLOSE: re-entries deferred to the candle close
        self._listening: set[Key] = set()
        self._subscribed: set[Key] = set()
        self.realised = float(dep.get("realised_pnl") or 0)
        self._trade_id = 0
        self._task: asyncio.Task | None = None
        self._done = asyncio.Event()
        self._restored = asyncio.Event()          # set once the legs are loaded (a restore) or not needed
        self._squaring = False
        self._entering = False
        self._armed = False
        self._pending_tasks: set[asyncio.Task] = set()
        self._overall_reentry_left = 0
        self._overall_reverse = False
        self._overall_mode = "RE_ASAP"
        self._overall = None
        self.last_error: str | None = None
        self._last_reconcile = time.time()        # first periodic position check one full interval after start
        self.updated = time.time()

    def start(self):
        self._task = asyncio.get_running_loop().create_task(self.run(), name=f"deployment-{self.id}")
        return self._task

    async def pause(self):
        if self.status not in ("running", "scheduled"):
            return
        self.paused = True
        self._set_status("paused", "paused by user")
        self._event("Paused: no new entries or exits until resumed")

    async def resume(self, restart_at: int | None = None):
        if self.overnight_paused:
            # Restart of a BTST / positional hold (the morning dialog): monitoring comes
            # back and, if legs never entered yesterday, their Resume retry starts too
            if self.status not in ("paused", "scheduled"):
                return
            when = self._restart_when(restart_at)
            self._set_restart_at(when or now_ist())
            if when is None:
                self._go_live()
            else:
                self._spawn(self._scheduled_restart(when))
            return
        if self.halted:
            await self._resume_failed()
            return
        if self.status not in ("paused", "scheduled") or not self.paused:
            return
        self.paused = False
        self._set_status("running", None)
        self._event("Resumed")

    def _failed_nums(self) -> str:
        return ", ".join(str(l.leg_number) for l in self.failed_legs)

    def _hint(self) -> str:
        """Suffix that marks a status reason as 'legs await Resume' (is_resumable)."""
        return f"; leg(s) {self._failed_nums()} not entered {RESUME_HINT}" if self.halted else ""

    def _restart_when(self, restart_at: int | None) -> datetime | None:
        """'Restart Strategy' dialog: a restart time of day. Already past ->
        restart now (after the close: the same time next trading day); before the
        open the restart waits for 09:15:05 so stops are placed on live quotes."""
        if restart_at is not None and not (RESTART_EARLIEST_SECS <= restart_at <= LAST_EXIT_SECS):
            raise ValueError(f"restart_at must be between {hms(RESTART_EARLIEST_SECS)} and {hms(LAST_EXIT_SECS)}")
        secs = restart_at if restart_at is not None else RESTART_EARLIEST_SECS
        now = now_ist()
        when = at(now.date(), secs)
        if when <= now:
            if secs_now() < MARKET_CLOSE_SECS:
                return None
            when = at(next_trading_day(now.date()), secs)
        if when >= self.exit_dt:
            raise ValueError(f"restart at {when:%Y-%m-%d %H:%M:%S} is after the exit time ({self.exit_date} {hms(self.exit_secs)})")
        return when

    def _set_restart_at(self, when: datetime):
        stamp = f"{when:%Y-%m-%d %H:%M:%S}"
        if stamp != self.restart_at:
            self.restart_at = stamp
            self.db.submit(store.set_restart_at, self.id, stamp)

    async def _scheduled_restart(self, when: datetime):
        self._set_restart_at(when)
        self._set_status("scheduled", f"{RESTART_REASON}{when:%Y-%m-%d %H:%M:%S}{self._hint()}")
        self._event(f"Restart scheduled at {when:%Y-%m-%d %H:%M:%S}")
        await asyncio.sleep(max(0.0, (when - now_ist()).total_seconds()))
        if self.active and self.status == "scheduled" and self.overnight_paused:
            self._go_live()

    def _go_live(self):
        """The restart moment: monitoring on, status running, the day-1 SL-L
        orders (DAY validity, gone overnight) put back at the broker. Legs that
        never entered before the pause get their Resume retry right away."""
        self.paused = self.overnight_paused = False
        self.last_unpaused = now_ist()
        if self.halted:
            self._set_status("error", f"restarted{self._hint()}")
            self._event(f"Restarted -- open legs monitored; retrying leg(s) {self._failed_nums()} that never entered", "warn")
        else:
            self._set_status("running", "restarted")
            self._event("Restarted")
        for leg in self.legs:
            if self._broker_sl_ok(leg):
                self._spawn(self._place_sl_order(leg))
        if self.halted:
            self._spawn(self._resume_after_restart())

    async def _resume_after_restart(self):
        try:
            await self._resume_failed()
        except ValueError as e:
            self._event(f"Retry of leg(s) {self._failed_nums()} not started: {e}", "warn")

    async def _pause_overnight(self):
        """15:45 on a carry day: monitoring stops, resting stops are
        cancelled, the position stays at the broker until the user restarts."""
        for leg in self.legs:
            if leg.status == "open" and leg.sl_order_id:
                try:
                    await self.broker.cancel(leg.sl_order_id, "")
                except XTSError:
                    pass
                leg.sl_order_id = leg.sl_payload = None
                self._persist_leg(leg)
        self.paused = self.overnight_paused = True
        self._set_status("paused", f"{OVERNIGHT_REASON} on {next_trading_day(today_ist())}{self._hint()}")
        self._event("Strategy has been paused -- market closed; restart it before the open to continue monitoring"
                    + (f" (leg(s) {self._failed_nums()} never entered: the restart retries them)" if self.halted else ""), "warn")

    async def cancel_deployment(self):
        """AlgoTest 'Cancel Deployment' on a scheduled / paused strategy: no further
        orders; an open position stays at the broker for the user."""
        await self.switch_to_manual("cancelled", status="cancelled")

    async def squareoff(self, reason: str = "manual"):
        await self._squareoff_all(reason)
        if self.active:
            self._finish("squared_off", reason)

    async def switch_to_manual(self, reason: str = "manual", status: str = "manual"):
        """AlgoTest 'Switch to Manual': disconnect the strategy. Open positions stay at the
        broker for the user to manage; our resting / pending orders are cancelled and no
        further orders are generated."""
        if not self.active:
            return
        self._squaring = True
        for leg in self.legs:
            if leg.status in ("open", "exiting"):
                filled = None
                for oid in (leg.sl_order_id, leg.exit_order_id if leg.status == "exiting" else None):
                    if not oid:
                        continue
                    try:
                        await self.broker.cancel(oid, "")
                    except XTSError as e:
                        await self.broker.refresh_order(oid)
                        latest = self.broker.tracker.latest(oid)
                        if latest is not None and latest.status == "Filled":
                            filled = latest
                        else:
                            self._event(f"Leg {leg.leg_number}: could not cancel order {oid} ({e}) -- cancel it at the broker", "warn")
                if filled is not None:
                    leg.sl_order_id = None
                    self._close_leg(leg, filled.avg_price, "stoploss")
                    continue
                leg.sl_order_id = leg.sl_payload = None
                leg.exit_price, leg.exit_ts, leg.exit_reason = self.store.ltp(leg.key), now_ist(), "manual"
                leg.pnl = round(leg.unrealised(leg.exit_price), 2)
                leg.status = "manual"
                self._persist_leg(leg)
                self._event(f"Leg {leg.leg_number}: {leg.side} {leg.qty} {getattr(leg.contract, 'symbol', '')} handed over to manual at {leg.exit_price}")
            elif leg.status == "waiting":
                leg.status, leg.error = "skipped", "switched to manual before the entry condition was met"
                self._persist_wait(leg, "cancelled")
                self._persist_leg(leg)
            elif leg.status == "entering" and leg.entry_order_id:
                try:
                    await self.broker.cancel(leg.entry_order_id, leg.entry_payload.get("orderUniqueIdentifier", ""))
                except XTSError:
                    pass
        self._waiting.clear()
        self._finish(status, reason)

    async def stop(self):
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass

    @property
    def active(self) -> bool:
        return self.status not in TERMINAL_STATUSES or self.halted

    def unrealised(self) -> float:
        return sum(leg.unrealised(self.store.ltp(leg.key)) for leg in self.legs if leg.key and leg.is_open)

    def snapshot(self) -> dict:
        legs = []
        for leg in self.legs:
            if leg.kind == "observation" and leg.status == "done":
                continue
            ltp = self.store.ltp(leg.key) if leg.key else None
            legs.append({
                "leg_number": leg.leg_number, "attempt": leg.attempt, "status": leg.status,
                "symbol": getattr(leg.contract, "symbol", None), "side": leg.side, "qty": leg.qty,
                "entry_price": leg.entry_price, "entry_date": _day(leg.entry_ts), "entry_time": _clock(leg.entry_ts),
                "initial_sl": leg.base_sl, "stoploss": leg.sl, "target": leg.tgt, "ltp": ltp,
                "exit_price": leg.exit_price, "exit_date": _day(leg.exit_ts), "exit_time": _clock(leg.exit_ts),
                "exit_reason": leg.exit_reason,
                "pnl": round(leg.pnl if leg.status in ("closed", "manual") else leg.unrealised(ltp), 2),
                "wait": leg.wait, "trigger": leg.trigger, "error": leg.error,
            })
        unreal = self.unrealised()
        return {
            "deployment_id": self.id, "user_id": self.user_id, "strategy_id": self.dep["strategy_id"],
            "strategy_name": self.dep.get("strategy_name"), "version": self.dep["version"], "mode": self.mode,
            "strategy_type": self.strategy_type, "status": self.status, "status_reason": self.status_reason,
            "resumable": self.halted and self.status == "error" and not self._resuming,
            "resume_until": self._resume_until.strftime("%H:%M:%S") if self._resuming and self._resume_until else None,
            "trade_date": str(self.trade_date), "exit_date": str(self.exit_date),
            "cycle_expiry": str(self.cycle_expiry) if self.cycle_expiry else None,
            "entry_time": hms(self.entry_secs), "exit_time": hms(self.exit_secs),
            "stop_monitoring_time": hms(self.stop_secs) if self.stop_secs is not None else None,
            "monitoring_stopped": self._monitoring_stopped(),
            "realised_pnl": round(self.realised, 2), "unrealised_pnl": round(unreal, 2),
            "mtm": round(self.realised + unreal, 2), "legs": legs, "updated": self.updated,
            "last_unpaused": self.last_unpaused.strftime("%Y-%m-%d %H:%M:%S") if self.last_unpaused else None,
            "restart_at": self.restart_at,
            # overall risk as currently armed (overall_sl is the TRAILED stop, as a positive MTM distance)
            "overall_sl": (self._overall or {}).get("sl_now", (self._overall or {}).get("sl")),
            "overall_target": (self._overall or {}).get("tgt"),
            "overall_best_mtm": (self._overall or {}).get("best"),
        }

    async def run(self):
        try:
            if self.restore:
                try:
                    await self._restore()
                finally:
                    self._restored.set()
            else:
                self._restored.set()
                if self._exec_time_note:
                    self._event(self._exec_time_note, "warn")
                if not self._plan_dates():
                    return
                if not self._dte_allowed():
                    return
                if not await self._wait_for_entry():
                    return
                await self._enter_all(reverse=False, mode="ENTRY")
            if self.active:
                await self._monitor_until_exit()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception(f"[RUN {self.id}] failed: {e}")
            self._event(f"Runner failed: {e}", "error")
            try:
                await self._squareoff_all("runner_error")
            except Exception as e2:
                logger.error(f"[RUN {self.id}] square-off after failure also failed: {e2}")
            self._finish("error", str(e)[:300])
        finally:
            self._disarm()
            for t in list(self._pending_tasks):
                t.cancel()
            await self._release_subscriptions()
            self._done.set()

    def _plan_dates(self) -> bool:
        """Positional: pick the expiry cycle and the entry/exit days (the
        strategy's rule, or the dates chosen in the activation dialog); rewrite
        the deployment row so restarts and the UI see the real dates."""
        if not self.is_positional:
            return True
        chosen = (self.strategy.get("entry_date_override"), self.strategy.get("exit_date_override"))
        plan = positional_cycle(self.master, self.strategy, self.exit_secs,
                                _as_date(chosen[0]) if chosen[0] else None, _as_date(chosen[1]) if chosen[1] else None)
        if plan is None:
            self._finish("error", "no positional expiry cycle ahead in the contract master")
            return False
        expiry, entry_date, exit_date = plan
        self.cycle_expiry = expiry
        self.trade_date, self.exit_date = entry_date, exit_date
        self.entry_dt, self.exit_dt = at(entry_date, self.entry_secs), at(exit_date, self.exit_secs)
        self.db.submit(store.update_deployment_dates, self.id, entry_date, exit_date)
        self._event(f"Positional cycle: expiry {expiry}, entry {entry_date} {hms(self.entry_secs)}, "
                    f"exit {exit_date} {hms(self.exit_secs)}")
        return True

    def _dte_allowed(self) -> bool:
        """Execution Days in DTE mode: run only when today's trading days to
        the weekly expiry (0 = expiry day) is one of `execution_dte`."""
        if self.settings.execution_days_mode != "dte":
            return True
        expiry = self.cycle_expiry or next((e for e in self.master.expiries if e >= self.trade_date), None)
        if expiry is None:
            self._finish("error", "no expiry listed to compute days-to-expiry")
            return False
        dte, d = 0, self.trade_date
        while d < expiry:
            d += timedelta(days=1)
            if is_trading_day(d):
                dte += 1
        if dte in self.settings.execution_dte:
            self._event(f"DTE {dte} (expiry {expiry}) is an execution day")
            return True
        self._finish("cancelled", f"today is DTE {dte} (expiry {expiry}); strategy runs on DTE {list(self.settings.execution_dte)}")
        return False

    async def _wait_for_entry(self) -> bool:
        now = now_ist()
        if now >= self.exit_dt:
            self._finish("completed", "activated after exit time -- nothing to do")
            return False
        if now < self.entry_dt:
            self._set_status("scheduled", f"entry at {self.entry_dt:%Y-%m-%d %H:%M:%S}")
            while True:
                if not self.active:
                    return False              # cancelled / squared off / switched to manual before the entry
                remaining = (self.entry_dt - now_ist()).total_seconds()
                if remaining <= 0:
                    break
                await asyncio.sleep(min(remaining, 30.0))
        if not await self._wait_for_predecessor():
            return False
        if now >= self.entry_dt:
            self._event(f"Activated after entry time {hms(self.entry_secs)} -- entering now", "warn")
        return True

    PREDECESSOR_POLL_SECS = constant.PREDECESSOR_POLL_SECS

    async def _wait_for_predecessor(self) -> bool:
        """The same strategy may still hold an older multi-day deployment that
        exits today: this one enters only after it has finished."""
        waiting_on = None
        while True:
            if not self.active:
                return False
            older = [d for d in await asyncio.to_thread(store.active_deployments_of, self.user_id, self.dep["strategy_id"])
                     if d["deployment_id"] < self.id]
            if not older:
                if waiting_on is not None:
                    self._event(f"Deployment {waiting_on} has exited -- entering now")
                return True
            pred = older[0]["deployment_id"]
            if now_ist() >= self.exit_dt:
                self._finish("completed", f"deployment {pred} did not exit before the exit time -- nothing to do")
                return False
            if pred != waiting_on:
                waiting_on = pred
                self._set_status("scheduled", f"waiting for deployment {pred} to exit")
            await asyncio.sleep(self.PREDECESSOR_POLL_SECS)

    def _expiry_for(self, meta: dict) -> date | None:
        if self.is_positional:
            return self.cycle_expiry
        labels = self.master.resolve_expiries(self.trade_date, exclude_same_day=self.is_btst)
        return labels.get(meta["_expiry_type"])

    async def _spot(self) -> float | None:
        key = self.engine.index_key
        if key is None:
            return None
        if key not in self._subscribed:
            await self.feed.subscribe([key])
            self._subscribed.add(key)
        for _ in range(20):
            ltp = self.store.ltp(key)
            if ltp:
                return ltp
            await asyncio.sleep(0.1)
        return None

    async def _resolve_contract(self, leg: LegState):
        """Pick the leg's contract NOW (spot, strike criteria, live quotes),
        subscribe it and size the order. Raises ValueError when impossible."""
        meta = leg.meta
        leg.option_type = meta["_option_type"]
        expiry = self._expiry_for(meta)
        if expiry is None:
            raise ValueError(f"no {meta['_expiry_type']} expiry listed")
        strikes = self.master.strikes(expiry, leg.option_type)
        if strikes.size == 0:
            raise ValueError(f"no {leg.option_type} strikes for expiry {expiry}")
        step = self.master.ladder_step(expiry, leg.option_type)
        spot = await self._spot()
        if spot is None:
            raise ValueError("SENSEX index LTP unavailable (set LIVE_SENSEX_INDEX_ID / check the feed)")
        cands = candidate_strikes(meta, leg.option_type, spot, strikes, step)
        keys, contracts = [], {}
        for s in cands:
            c = self.master.contract(expiry, s, leg.option_type)
            if c is not None:
                contracts[s] = c
                keys.append((c.segment, c.instrument_id))
        if not keys:
            raise ValueError("candidate strikes are not in the contract master")
        # premium-based criteria scan a window through REST quotes (no
        # subscription slots); only the chosen contract gets subscribed.
        if len(keys) > 1:
            await self.feed.snapshot(keys)
        else:
            await self.feed.subscribe(keys)
        quotes = {s: self.store.ltp((c.segment, c.instrument_id)) for s, c in contracts.items()}
        strike, money = select_strike(meta, leg.option_type, spot, strikes, step, quotes)
        contract = contracts.get(strike) or self.master.contract(expiry, strike, leg.option_type)
        if contract is None:
            raise ValueError(f"strike {strike} not in master")
        leg.contract = contract
        leg.key = (contract.segment, contract.instrument_id)
        if len(keys) > 1:
            await self.feed.subscribe([leg.key])
        self._subscribed.add(leg.key)
        # the binary market data API's subscription ack carries no quote: fetch the LTP once
        # over REST so momentum / range legs have their base price (entries fall back to it too)
        if self.store.ltp(leg.key) is None:
            await self.feed.snapshot([leg.key])
        quotes[strike] = self.store.ltp(leg.key)
        lot_units = contract.lot_size or self.master.lot_size or QUANTITY
        leg.qty = leg.lots * self.settings.qty_multiplier * (1 if config.LIVE_ORDER_QTY_IN_LOTS else lot_units)
        if contract.freeze_qty and not config.LIVE_ORDER_QTY_IN_LOTS and leg.qty > contract.freeze_qty:
            raise ValueError(f"quantity {leg.qty} exceeds the exchange freeze quantity {contract.freeze_qty} -- reduce lots")
        what = "observes" if leg.kind == "observation" else leg.side
        self._event(f"Leg {leg.leg_number}: {what} {leg.lots}x {contract.symbol} ({money}, spot {spot:.0f}, LTP {quotes.get(strike)})")
        return spot

    def _resolve_failed(self, leg: LegState, e: Exception, what: str):
        """No strike near the requested premium = the leg is simply not entered (skipped);
        anything else is an entry error."""
        skipped = isinstance(e, PremiumNotMatched)
        leg.status, leg.error = ("skipped" if skipped else "error"), str(e)
        self._event(f"Leg {leg.leg_number}: {what} -- {e}", "warn" if skipped else "error")

    def _next_attempt(self, leg_number: int) -> int:
        return 1 + sum(1 for l in self.legs if l.leg_number == leg_number and l.kind == "trade")

    async def _enter_all(self, reverse: bool, mode: str, held_sides: dict | None = None):
        """Start every leg definition: plain legs enter now, conditional legs
        arm their wait, observation legs arm their trigger. `mode` ENTRY for
        the initial entry, else OVERALL_<re-entry mode>."""
        self._entering = True
        try:
            self.paused = False
            self._set_status("running", None)
            self._trade_id += 1
            self._overall = None
            immediate: list[LegState] = []
            for meta in self.leg_defs:
                seq_cfg = meta.get("sequential_leg")
                if seq_cfg and mode == "ENTRY":
                    # observation leg: watched, never traded
                    leg = LegState(meta["leg_number"], meta, 0, "OBS", entry_mode="OBSERVATION", kind="observation")
                    leg.seq_meta = _prepare_meta(seq_cfg, meta["leg_number"])
                    leg.trade_id = self._trade_id
                    self.legs.append(leg)
                    try:
                        await self._resolve_contract(leg)
                        if not self._arm_condition(leg, meta):
                            raise ValueError("observation leg needs simple momentum or range breakout as trigger")
                    except Exception as e:
                        self._resolve_failed(leg, e, "observation cannot start")
                    continue
                base = _prepare_meta(seq_cfg, meta["leg_number"]) if seq_cfg else meta   
                side = str(base.get("position_type", "BUY")).upper()
                if held_sides and base["leg_number"] in held_sides:
                    side = held_sides[base["leg_number"]]
                if reverse:
                    side = _flip(side)
                leg = LegState(base["leg_number"], base, self._next_attempt(base["leg_number"]), side, entry_mode=mode)
                leg.trade_id = self._trade_id
                self.legs.append(leg)
                try:
                    await self._resolve_contract(leg)
                except Exception as e:
                    self._resolve_failed(leg, e, "cannot resolve contract")
                    continue
                use_momentum = base.get("is_simple_momentum") and (mode == "ENTRY" or mode.startswith("OVERALL_RE_MOMENTUM"))
                if use_momentum and self._arm_condition(leg, base, momentum_only=True):
                    continue
                if mode == "ENTRY" and base.get("is_range_breakout") and self._arm_condition(leg, base):
                    continue
                immediate.append(leg)
            self._arm()
            await self._place_entries(immediate)
            # legs whose condition could not even be armed count as failed entries
            rejected = [l for l in self.legs if l.trade_id == self._trade_id and l.kind == "trade"
                        and l.status == "error" and l not in immediate]
            await self._after_entries(immediate + rejected)
        finally:
            self._entering = False

    async def _after_entries(self, batch: list[LegState]):
        failed = [l for l in batch if l.status == "error"]
        filled = [l for l in batch if l.is_open]
        if not failed:
            self._recompute_overall()
            return
        margin = [l for l in failed if any(m in str(l.error or "").lower() for m in MARGIN_ERROR_MARKERS)]
        initial = [l for l in failed if l.entry_mode in ("ENTRY", "SEQUENTIAL") or l.entry_mode.startswith("OVERALL_")]
        nums = ", ".join(str(l.leg_number) for l in failed)
        # AlgoTest "Auto Sq Off on Margin Error": a leg the broker rejected for margin squares
        # off every filled / open leg and ends the strategy. Any other failure -- and a margin
        # failure with the toggle off -- halts: the open legs keep running, Resume retries.
        if margin and self.settings.squareoff_on_margin_error and (filled or self._any_open()):
            self._event(f"Leg(s) {nums} margin error -- squaring off the filled leg(s)", "error")
            await self._squareoff_all("margin_error")
            self._finish("error", f"leg(s) {nums} margin error: {failed[0].error}")
            return
        # broker session ended (no order reached the broker) or already awaiting Resume: the
        # failed leg joins the Resume retry, the deployment is never ended here
        keep = self.halted or any(SESSION_LOST_ERROR in str(l.error or "") for l in failed)
        if initial and not filled and not self._any_open() and not self._waiting and not keep:
            self._finish("error", f"no leg could enter: {failed[0].error}")
            return
        self._halt(failed)
        self._recompute_overall()

    def _halt(self, failed: list[LegState]):
        """AlgoTest's Error state for a failed later attempt (re-entry, lazy leg, a wait that
        fired while in error): the open legs keep their stop / target / trailing monitoring, no
        new entry is fired, and Resume retries exactly these legs."""
        for l in failed:
            if l not in self.failed_legs:
                self.failed_legs.append(l)
        self.halted = True
        nums = ", ".join(str(l.leg_number) for l in self.failed_legs)
        self._set_status("error", f"leg(s) {nums} entry failed: {failed[-1].error} {RESUME_HINT}")
        self._event(f"Leg(s) {nums} entry failed -- the other legs continue; Resume retries the failed leg(s)", "error")

    RESUME_RETRY_SECS = constant.RESUME_RETRY_SECS
    RESUME_RETRY_GAP_SECS = constant.RESUME_RETRY_GAP_SECS

    async def _resume_failed(self):
        """Resume on a strategy in error: for RESUME_RETRY_SECS (one minute) the legs
        that never entered are placed again and again at the price available now --
        their condition was already met when they failed -- while the open legs keep
        running; an order still unfilled when the window ends is cancelled. Then the
        strategy is either running (all entered) or in error again with Resume offered
        once more. The window is capped at the market close and the exit time; after
        the exit time Resume acts as Square Off."""
        if self._resuming:
            raise ValueError(f"retry in progress until {self._resume_until:%H:%M:%S}")
        now = now_ist()
        if now >= self.exit_dt:
            await self.squareoff("resume after exit time")
            return
        if not is_trading_day(now.date()) or not (MARKET_OPEN_SECS <= secs_now() < MARKET_CLOSE_SECS):
            raise ValueError(f"market is closed -- Resume between {hms(MARKET_OPEN_SECS)[:5]} and {hms(MARKET_CLOSE_SECS)[:5]} on a trading day")
        if self._monitoring_stopped():
            raise ValueError(f"stop monitoring time {hms(self.stop_secs)[:5]} has passed -- no entry for the rest of the day")
        deadline = min(now + timedelta(seconds=self.RESUME_RETRY_SECS), at(now.date(), MARKET_CLOSE_SECS), self.exit_dt)
        retry, self.failed_legs = self.failed_legs, []
        self._resuming, self._resume_until = True, deadline
        nums = ", ".join(str(l.leg_number) for l in retry)
        self._set_status("error", f"retrying leg(s) {nums} until {deadline:%H:%M:%S} {RESUME_HINT}")
        self._event(f"Resumed -- retrying leg(s) {nums} until {deadline:%H:%M:%S}")
        try:
            results = await asyncio.gather(*(self._retry_until(old, deadline) for old in retry))
        finally:
            self._resuming, self._resume_until = False, None
        # back to running first: _after_entries re-halts (error + Resume) if any leg still failed
        self.halted = False
        self._set_status("running", f"resumed -- retried leg(s) {nums}")
        await self._after_entries(list(results))

    async def _retry_until(self, old: LegState, deadline: datetime) -> LegState:
        """One failed leg inside the Resume window: place it, and on a failure place it
        again after RESUME_RETRY_GAP_SECS until the deadline. Each placement is a new
        attempt row. A MARGIN rejection ends the retry at once (the toggle decides the
        rest in _after_entries); an order unfilled at the deadline is cancelled."""
        while True:
            leg = LegState(old.leg_number, old.meta, self._next_attempt(old.leg_number), old.side, entry_mode="RESUME")
            leg.trade_id, leg.reentry_sl_left, leg.reentry_tgt_left = old.trade_id, old.reentry_sl_left, old.reentry_tgt_left
            self.legs.append(leg)
            try:
                await self._resolve_contract(leg)
            except Exception as e:
                self._resolve_failed(leg, e, "cannot resolve contract")
            if leg.status == "waiting":
                return leg                                  # armed as a condition again
            if leg.status != "error" and leg.status != "skipped":
                remaining = (deadline - now_ist()).total_seconds()
                if remaining <= 1:
                    leg.status, leg.error = "error", "retry window ended before the order could be placed"
                    return leg
                await self._place_entry(leg, timeout=remaining)
            if leg.status != "error":
                return leg
            if any(m in str(leg.error or "").lower() for m in MARGIN_ERROR_MARKERS) or SESSION_LOST_ERROR in str(leg.error or ""):
                return leg
            remaining = (deadline - now_ist()).total_seconds()
            if remaining <= self.RESUME_RETRY_GAP_SECS + 1:
                return leg
            self._event(f"Leg {leg.leg_number}: retry failed ({leg.error}) -- trying again in {self.RESUME_RETRY_GAP_SECS}s", "warn")
            await asyncio.sleep(self.RESUME_RETRY_GAP_SECS)
            old = leg

    def _any_open(self) -> bool:
        return any(l.is_open for l in self.legs)

    async def _place_entries(self, legs: list[LegState]):
        if not legs:
            return
        # every leg is sent at the same moment, no buy-before-sell ordering
        await asyncio.gather(*(self._place_entry(l) for l in legs))

    async def _place_entry(self, leg: LegState, timeout: float | None = None):
        """`timeout` overrides the 50 s fill wait (a Resume retry waits only until its window ends)."""
        ls = self._ls(leg.leg_number)
        if ls.delay_entry_sec and leg.entry_mode == "ENTRY":
            await asyncio.sleep(ls.delay_entry_sec)       # "Delay entry by", per leg
        if self._squaring or now_ist() >= self.exit_dt:
            leg.status, leg.error = "skipped", "exit time reached before entry"
            return
        if self._monitoring_stopped():                           # AlgoTest: no entry after the stop monitoring time
            leg.status, leg.error = "skipped", f"stop monitoring time {hms(self.stop_secs)} reached before entry"
            self._event(f"Leg {leg.leg_number}: {leg.error}", "warn")
            return
        if self.halted and leg.entry_mode != "RESUME":          # AlgoTest: no leg is fired while in error
            leg.status, leg.error = "error", "strategy in error -- not fired; Resume retries it"
            leg.live_leg_id = await asyncio.to_thread(store.insert_leg, self._leg_row(leg))
            self._event(f"Leg {leg.leg_number}: {leg.error}", "warn")
            return
        ltp = self.store.ltp(leg.key)
        if not ltp:
            await self.feed.snapshot([leg.key])
            ltp = self.store.ltp(leg.key)
        if not ltp:
            leg.status, leg.error = "error", "no LTP for the contract"
            self._event(f"Leg {leg.leg_number}: no LTP for {leg.contract.symbol}", "error")
            return
        self._warn_if_stale(leg, "entry")
        # the price the strategy MEANT to enter at: the momentum / cost level when the
        # wait was on this contract's premium, else the LTP now (tgt_sl_ref_price = TRIGGER)
        leg.ref_price = leg.trigger if (leg.trigger is not None and leg.watch_key == leg.key) else ltp
        order_type = ls.entry_order_type
        _, bid, ask = self.store.quote(leg.key)
        price = order_limit_price(ltp, leg.side, order_type, ls.entry_limit_buffer, ls.buffer_kind("entry"),
                                  leg.contract.tick_size, bid, ask)
        tag = f"D{self.id}{leg.tag('E')}"[:20]
        payload = self.broker.build_order(
            segment="BSEFO", instrument_id=leg.contract.instrument_id, side=leg.side, quantity=leg.qty,
            order_type="LIMIT", product=ls.product, limit_price=price, tag=tag)
        leg.entry_payload = payload
        leg.status = "entering"
        leg.live_leg_id = await asyncio.to_thread(store.insert_leg, self._leg_row(leg))
        self.db.submit(store.log_order, deployment_id=self.id, live_leg_id=leg.live_leg_id, app_order_id=None,
                       unique_tag=tag, action="place", side=leg.side, order_type=order_type, quantity=leg.qty,
                       price=price or ltp, status="sent", payload=payload)
        try:
            app_id = await self.broker.place(payload)
        except XTSError as e:
            leg.status, leg.error = "error", _order_failure("entry", e)
            self._event(f"Leg {leg.leg_number}: {leg.error}", "error")
            self._persist_leg(leg)
            return
        leg.entry_order_id = app_id
        self._persist_leg(leg)
        convert = ls.entry_convert_to_market_sec
        if timeout and convert:
            convert = max(1, min(convert, int(timeout)))
        upd = await self._await_fill(leg, app_id, payload, convert,
                                     ls.entry_limit_buffer, ls.buffer_kind("entry"), order_type, timeout=timeout)
        if upd is None or upd.status != "Filled" or upd.filled_qty <= 0:
            if self._monitoring_stopped():                       # cancelled by _stop_monitoring_today: not an error
                leg.status, leg.error = "skipped", f"entry order cancelled at the stop monitoring time {hms(self.stop_secs)}"
                self._event(f"Leg {leg.leg_number}: {leg.error}", "warn")
                self._persist_leg(leg)
                return
            reason = (upd.reason if upd else "") or (f"not filled within {int(timeout or self.ORDER_TIMEOUT_SECS)}s" if upd is None
                                                    else upd.status.lower())
            leg.status, leg.error = "error", f"entry {reason}"
            self._event(f"Leg {leg.leg_number}: entry failed -- {reason}", "error")
            self._persist_leg(leg)
            return
        if upd.filled_qty < leg.qty:
            self._event(f"Leg {leg.leg_number}: partially filled {upd.filled_qty}/{leg.qty}; running with the filled quantity", "warn")
            leg.qty = upd.filled_qty
        self._on_entry_filled(leg, upd.avg_price or ltp)

    CHASE_STEP_SECS = constant.CHASE_STEP_SECS
    # AlgoTest's rule (the banner in the execution dialog): a limit / SL-L order still open
    # after this long is cancelled and the leg is an entry error. LIVE_ORDER_TIMEOUT_SECONDS in .env.
    ORDER_TIMEOUT_SECS = config.LIVE_ORDER_TIMEOUT_SECONDS

    def _mpp(self, leg: LegState, side: str, fallback: float) -> float:
        ltp, bid, ask = self.store.quote(leg.key)
        return mpp_price(ltp or fallback, side, bid, ask, leg.contract.tick_size)

    async def _modify_to_mpp(self, leg: LegState, app_id: str, payload: dict) -> None:
        price = self._mpp(leg, payload["orderSide"], float(payload.get("limitPrice") or 0))
        await self.broker.modify(app_id, payload, order_type="LIMIT", limit_price=price)

    async def _chase(self, leg: LegState, app_id: str, payload: dict, convert_sec: int,
                     buffer: float, buffer_type: str, order_type: str = "LIMIT") -> OrderUpdate | None:
        """AlgoTest's "convert to market after": keep re-pricing the open limit
        to LTP +/- buffer every CHASE_STEP_SECS; once `convert_sec` has passed
        without a fill, re-price it as an MPP order."""
        deadline = time.monotonic() + convert_sec
        side = payload["orderSide"]
        while True:
            upd = await self.broker.wait_terminal(app_id, min(self.CHASE_STEP_SECS, max(0.2, deadline - time.monotonic())))
            if upd is not None:
                return upd
            try:
                if time.monotonic() >= deadline:
                    self._event(f"Leg {leg.leg_number}: order {app_id} not filled in {convert_sec}s -- converting to MPP", "warn")
                    await self._modify_to_mpp(leg, app_id, payload)
                    return await self.broker.wait_terminal(app_id, 15.0)
                ltp = self.store.ltp(leg.key)
                _, bid, ask = self.store.quote(leg.key)
                new = order_limit_price(ltp, side, order_type, buffer, buffer_type, leg.contract.tick_size, bid, ask) if ltp else None
                if new and new != payload.get("limitPrice"):
                    await self.broker.modify(app_id, payload, order_type="LIMIT", limit_price=new)
            except XTSError as e:
                await self.broker.refresh_order(app_id)         # it may have filled between the wait and the modify
                latest = self.broker.tracker.latest(app_id)
                if latest is not None and latest.terminal:
                    return latest
                self._event(f"Leg {leg.leg_number}: re-pricing order {app_id} failed -- {e}", "warn")
                if time.monotonic() >= deadline:
                    return await self.broker.wait_terminal(app_id, 5.0)

    async def _await_fill(self, leg: LegState, app_id: str, payload: dict, convert_sec: int = 0,
                          buffer: float = 0.0, buffer_type: str = "POINTS", order_type: str = "LIMIT",
                          timeout: float | None = None) -> OrderUpdate | None:
        timeout = timeout or self.ORDER_TIMEOUT_SECS
        if convert_sec > 0:
            upd = await self._chase(leg, app_id, payload, convert_sec, buffer, buffer_type, order_type)
        else:
            upd = await self.broker.wait_terminal(app_id, timeout)
        if upd is None:
            self._event(f"Leg {leg.leg_number}: order {app_id} open after {int(timeout)}s -- cancelling", "warn")
            try:
                await self.broker.cancel(app_id, payload.get("orderUniqueIdentifier", ""))
            except XTSError as e:
                logger.warning(f"[RUN {self.id}] cancel {app_id} failed: {e}")
            upd = await self.broker.wait_terminal(app_id, 5.0)
            if upd is None:
                latest = self.broker.tracker.latest(app_id)
                if latest is not None and latest.filled_qty > 0:
                    upd = OrderUpdate(app_id, "Filled", latest.filled_qty, latest.avg_price, "partial after cancel", latest.tag)
        if upd is not None:
            self.db.submit(store.log_order, deployment_id=self.id, live_leg_id=leg.live_leg_id, app_order_id=app_id,
                           unique_tag=payload.get("orderUniqueIdentifier", ""), action="update", side=payload.get("orderSide"),
                           order_type=payload.get("orderType"), quantity=payload.get("orderQuantity"),
                           price=payload.get("limitPrice"), status=upd.status, filled_qty=upd.filled_qty,
                           avg_price=upd.avg_price, reason=upd.reason, payload=upd.raw)
            if upd.status == "Cancelled" and upd.filled_qty > 0:
                upd = OrderUpdate(app_id, "Filled", upd.filled_qty, upd.avg_price, "partial then cancelled", upd.tag, upd.raw)
        return upd

    def _on_entry_filled(self, leg: LegState, price: float):
        leg.entry_price = round(price, 2)
        leg.entry_ts = now_ist()
        leg.spot_at_entry = self.store.ltp(self.engine.index_key) if self.engine.index_key else None
        leg.status = "open"
        leg.sl = leg.base_sl = self._level(leg, "stoploss")
        leg.tgt = self._level(leg, "target")
        self._init_trailing(leg)
        self._by_key.setdefault(leg.key, []).append(leg)
        self._event(f"Leg {leg.leg_number}: {leg.side} {leg.qty} {leg.contract.symbol} filled @ {leg.entry_price}"
                    + (f", SL {leg.sl}" if leg.sl else "") + (f", TGT {leg.tgt}" if leg.tgt else ""))
        self._persist_leg(leg)
        self._listen(leg.key)
        self._recompute_overall()
        if self._broker_sl_ok(leg):
            self._spawn(self._place_sl_order(leg))      # rest the stop-loss at the broker as an SL-L order

    def _wait_deadline(self, kind: str, tomorrow: bool = False) -> datetime:
        """Every conditional entry (momentum / range / at-cost) and re-entry may
        fill until just before the exit -- for BTST / positional that includes
        the carry days (live-only rule; the backtest engine scans day 1)."""
        return self.exit_dt - timedelta(seconds=self.REENTRY_CUTOFF_SECS)

    def _arm_condition(self, leg: LegState, meta: dict, momentum_only: bool = False) -> bool:
        """Turn the leg into a waiting one per its momentum / range settings.
        Returns False when the leg has no condition (enter immediately)."""
        if meta.get("is_simple_momentum"):
            mtype = str(meta.get("momentum_type") or "").upper()
            value = float(meta.get("momentum_value") or 0)
            underlying = mtype.startswith("UNDERLYING")
            watch = self.engine.index_key if underlying else leg.key
            base = self.store.ltp(watch)
            if base is None or not mtype.endswith(("_UP", "_DOWN")):
                leg.status, leg.error = "error", f"momentum base price unavailable ({mtype})"
                self._event(f"Leg {leg.leg_number}: {leg.error}", "error")
                return True
            up = mtype.endswith("_UP")
            if "PERCENT" in mtype:
                trigger = base * (1 + (value if up else -value) / 100)
            else:
                trigger = base + (value if up else -value)
            leg.wait, leg.watch_key, leg.trigger, leg.trigger_up = "momentum", watch, round(trigger, 2), up
            leg.wait_deadline = self._wait_deadline("momentum")
            self._start_wait(leg, f"momentum {mtype} {value}: waits for {'>=' if up else '<='} {leg.trigger} (base {base})")
            return True
        if momentum_only:
            return False
        if meta.get("is_range_breakout"):
            underlying = str(meta.get("range_breakout_type") or "instrument").lower() == "underlying"
            leg.watch_key = self.engine.index_key if underlying else leg.key
            leg.range_high_side = str(meta.get("range_on") or "high").lower() == "high"
            end_secs = parse_hms(meta.get("range_end_time"))
            end_day = meta.get("range_end_day")
            tomorrow = False
            if self.is_positional and self.cycle_expiry and str(end_day or "").strip().lstrip("-").isdigit():
                end_date = weekdays_before_expiry(self.cycle_expiry, int(end_day))
            elif self.is_btst and str(end_day or "today").strip().lower() == "tomorrow":
                end_date, tomorrow = self.exit_date, True
            else:
                end_date = self.trade_date
            leg.range_end_dt = at(end_date, end_secs)
            if leg.range_end_dt <= now_ist():
                leg.status, leg.error = "error", (f"range window already over: range_end_time {hms(end_secs)} on {end_date} "
                                                  f"is before the entry at {now_ist():%H:%M:%S}")
                self._event(f"Leg {leg.leg_number}: {leg.error} -- range_end_time must be after the moment the leg starts", "error")
                return True
            if leg.range_end_dt >= self.exit_dt:
                leg.status, leg.error = "error", "range window ends after exit_time -- no room to enter"
                self._event(f"Leg {leg.leg_number}: {leg.error}", "error")
                return True
            leg.wait = "range"
            leg.range_hi = leg.range_lo = None
            leg.wait_deadline = self._wait_deadline("range", tomorrow)
            self._start_wait(leg, f"range breakout on {'spot' if underlying else 'premium'} "
                                  f"{'High' if leg.range_high_side else 'Low'}, window until {leg.range_end_dt:%Y-%m-%d %H:%M}")
            return True
        return False

    def _arm_cost_wait(self, leg: LegState, cost: float, exited_above: bool):
        """RE_COST: same contract, enter when the price comes back to cost."""
        leg.wait, leg.watch_key, leg.trigger = "cost", leg.key, round(cost, 2)
        leg.trigger_up = not exited_above          # exited above cost -> wait for price <= cost
        leg.wait_deadline = self._wait_deadline("cost")
        self._start_wait(leg, f"RE_COST waits for price to return to {leg.trigger}")

    def _start_wait(self, leg: LegState, what: str):
        leg.status = "waiting"
        self._waiting.append(leg)
        self._listen(leg.watch_key)
        self._event(f"Leg {leg.leg_number}: {what}")
        self._persist_wait(leg, "waiting")

    WAIT_SAVE_EVERY_SECS = constant.WAIT_SAVE_EVERY_SECS

    def _persist_wait(self, leg: LegState, status: str):
        """Write the pending wait so a restart can re-arm it exactly (contract,
        trigger, range so far, deadline, and the leg definition itself)."""
        c = leg.contract
        row = {
            "deployment_id": self.id, "leg_number": leg.leg_number, "attempt": leg.attempt, "kind": leg.wait or "",
            "leg_kind": leg.kind, "entry_mode": leg.entry_mode, "side": leg.side,
            "instrument_id": getattr(c, "instrument_id", None),
            "watch_segment": leg.watch_key[0] if leg.watch_key else None,
            "watch_instrument_id": leg.watch_key[1] if leg.watch_key else None,
            "quantity": leg.qty, "lots": leg.lots, "trigger_price": leg.trigger, "trigger_up": leg.trigger_up,
            "range_hi": leg.range_hi, "range_lo": leg.range_lo, "range_end_at": to_naive_ist(leg.range_end_dt),
            "range_high_side": leg.range_high_side, "deadline": to_naive_ist(leg.wait_deadline),
            "trade_id": leg.trade_id, "reentry_sl_left": leg.reentry_sl_left, "reentry_tgt_left": leg.reentry_tgt_left,
            "meta": {"leg": leg.meta, "seq_meta": leg.seq_meta}, "status": status,
        }
        leg.wait_saved_at = time.time()
        self.db.submit(store.upsert_wait, row)

    def _check_waits(self, key: Key, price: float, ts: float):
        if not self._waiting or self._squaring or self.paused:
            return
        can_fire = self._gate_open()
        now = now_ist()
        for leg in list(self._waiting):
            if leg.watch_key != key or leg.status != "waiting":
                continue
            if leg.wait == "range" and now <= leg.range_end_dt:
                leg.range_hi = price if leg.range_hi is None else max(leg.range_hi, price)
                leg.range_lo = price if leg.range_lo is None else min(leg.range_lo, price)
                if ts - leg.wait_saved_at >= self.WAIT_SAVE_EVERY_SECS:
                    self._persist_wait(leg, "waiting")
                continue
            if not can_fire:
                continue
            if leg.wait_deadline and now >= leg.wait_deadline:
                self._waiting.remove(leg)
                leg.status, leg.error = "skipped", "condition not met before the deadline"
                self._event(f"Leg {leg.leg_number}: {leg.wait} condition never met -- skipped", "warn")
                self._persist_wait(leg, "skipped")
                continue
            hit = False
            if leg.wait == "momentum":
                hit = price >= leg.trigger if leg.trigger_up else price <= leg.trigger
            elif leg.wait == "cost":
                hit = price >= leg.trigger if leg.trigger_up else price <= leg.trigger
            elif leg.wait == "range":
                if leg.range_hi is None:
                    continue
                hit = price >= leg.range_hi if leg.range_high_side else price <= leg.range_lo
            if hit:
                self._waiting.remove(leg)
                self._persist_wait(leg, "done")
                kind, leg.wait = leg.wait, None
                leg.status = "done" if leg.kind == "observation" else "pending"
                if self.settings.trade_monitoring == "CANDLE_CLOSE" and kind == "momentum" and key == self.engine.index_key \
                        and (leg.kind == "observation" or leg.entry_mode in ("ENTRY", "SEQUENTIAL")):
                    leg.enter_at_close = True
                    self._event(f"Leg {leg.leg_number}: condition met at {price} -- entry at the candle close")
                    continue
                self._event(f"Leg {leg.leg_number}: condition met at {price}")
                self._spawn(self._enter_sequential(leg) if leg.kind == "observation" else self._enter_conditional(leg))

    async def _enter_conditional(self, leg: LegState):
        try:
            await self._place_entry(leg)
        except Exception as e:
            # a background task: an unexpected failure must end as a leg error, never as a leg left 'entering'
            logger.exception(f"[RUN {self.id}] leg {leg.leg_number} entry failed: {e}")
            leg.status, leg.error = "error", f"entry failed -- {e}"
            self._event(f"Leg {leg.leg_number}: {leg.error}", "error")
            self._persist_leg(leg)
        await self._after_entries([leg])

    async def _enter_sequential(self, obs: LegState):
        """The observation triggered: resolve the sequential leg fresh, then
        enter it (or arm its own momentum / range)."""
        meta = obs.seq_meta
        leg = LegState(meta["leg_number"], meta, self._next_attempt(meta["leg_number"]),
                       str(meta.get("position_type", "BUY")).upper(), entry_mode="SEQUENTIAL")
        leg.trade_id = self._trade_id
        self.legs.append(leg)
        try:
            await self._resolve_contract(leg)
        except Exception as e:
            self._resolve_failed(leg, e, "sequential leg cannot resolve")
            await self._after_entries([leg])
            return
        if self._arm_condition(leg, meta):
            return
        await self._enter_conditional(leg)

    def _level(self, leg: LegState, kind: str) -> float | None:
        m = leg.meta
        if not m.get(f"is_{kind}"):
            return None
        ltype = str(m.get(f"{kind}_type") or "POINTS").upper()
        value = float(m.get(f"{kind}_value") or 0)
        if kind == "target":
            direction, spot_dir = leg.direction, (1 if leg.spot_bullish else -1)
        else:
            direction, spot_dir = -leg.direction, (-1 if leg.spot_bullish else 1)
        tick = leg.contract.tick_size if leg.contract else 0.05
        # Tgt/SL ref price: TRADED = the fill, TRIGGER = the price the strategy meant to enter at
        base = leg.entry_price
        if self._ls(leg.leg_number).tgt_sl_ref_price == "TRIGGER" and leg.ref_price:
            base = leg.ref_price
        if ltype == "POINTS":
            return round_tick(base + direction * value, tick)
        if ltype == "PERCENT":
            return round_tick(base * (1 + direction * value / 100), tick)
        if leg.spot_at_entry is None:
            self._event(f"Leg {leg.leg_number}: {kind} type {ltype} needs the index LTP -- ignored", "warn")
            return None
        if ltype == "UNDERLYING_POINTS":
            return round(leg.spot_at_entry + spot_dir * value, 2)
        if ltype == "UNDERLYING_PERCENT":
            return round(leg.spot_at_entry * (1 + spot_dir * value / 100), 2)
        self._event(f"Leg {leg.leg_number}: unsupported {kind}_type {ltype}", "warn")
        return None

    def _init_trailing(self, leg: LegState):
        m = leg.meta
        if not m.get("is_trail_sl") or leg.sl is None or str(m.get("stoploss_type", "")).upper() in UNDERLYING_TYPES:
            return
        ttype = str(m.get("trail_sl_type") or "POINTS").upper()
        moves, gain = m.get("instrument_moves"), m.get("stoploss_moves")
        if not moves or gain is None:
            return
        if ttype == "POINTS":
            leg.trail_step, leg.trail_gain = float(moves), float(gain)
        elif ttype == "PERCENT":
            leg.trail_step = round(leg.entry_price * float(moves) / 100, 2)
            leg.trail_gain = round(leg.sl * float(gain) / 100, 2)
        if leg.trail_step is not None and leg.trail_step <= 0:
            leg.trail_step = None

    def _recompute_overall(self):
        """Overall SL/target thresholds on the legs of the CURRENT trade that
        have filled; PERCENT types scale with the entry value, which grows as
        conditional legs join (the engine tracks entry_value bar by bar)."""
        s = self.strategy
        has_sl, has_tgt = bool(s.get("is_strategy_sl")), bool(s.get("is_strategy_target"))
        if not has_sl and not has_tgt:
            self._overall = None
            return
        legs = [l for l in self.legs if l.trade_id == self._trade_id and l.entry_price and l.kind == "trade"
                and l.status in ("open", "exiting", "closed")]
        entry_value = sum(abs(l.entry_price * l.qty) for l in legs)
        if entry_value <= 0:
            return

        def threshold(ttype, value):
            if value is None:
                return None
            ttype = str(ttype or "POINTS").upper()
            if ttype in ("PERCENT", "TOTAL_PREMIUM_PERCENT"):
                return round(entry_value * abs(float(value)) / 100, 2)
            return abs(float(value))

        prev = self._overall or {}
        ov = {
            "sl": threshold(s.get("strategy_sl_type"), s.get("strategy_sl_value")) if has_sl else None,
            "tgt": threshold(s.get("strategy_target_type"), s.get("strategy_target_value")) if has_tgt else None,
            "best": prev.get("best", 0.0), "trail_step": None, "trail_gain": None, "entry_value": entry_value,
        }
        if s.get("is_overall_trail_sl") and ov["sl"]:
            ttype = str(s.get("overall_trail_sl_type") or "POINTS").upper()
            moves, gain = s.get("overall_instrument_move"), s.get("overall_stoploss_move")
            if moves and gain is not None:
                if ttype in ("POINTS", "MTM"):
                    ov["trail_step"], ov["trail_gain"] = float(moves), float(gain)
                elif ttype == "PERCENT":
                    ov["trail_step"] = round(ov["sl"] * float(moves) / 100, 2)
                    ov["trail_gain"] = round(ov["sl"] * float(gain) / 100, 2)
        changed = prev.get("sl") != ov["sl"] or prev.get("tgt") != ov["tgt"]
        self._overall = ov
        if self._trade_id == 1 and not prev and self._overall_reentry_left == 0:
            if s.get("is_overall_reentry_sl") and s.get("overall_reentry_sl_value"):
                self._overall_reentry_left = int(s["overall_reentry_sl_value"])
                self._overall_mode = str(s.get("overall_reentry_sl_type") or "RE_ASAP").upper()
            elif s.get("is_overall_reentry_target") and s.get("overall_reentry_target_value"):
                self._overall_reentry_left = int(s["overall_reentry_target_value"])
                self._overall_mode = str(s.get("overall_reentry_target_type") or "RE_ASAP").upper()
            self._overall_reverse = self._overall_mode.endswith("REVERSE")
        if changed:
            parts = []
            if ov["sl"]:
                parts.append(f"overall SL {ov['sl']:.0f}")
            if ov["tgt"]:
                parts.append(f"overall target {ov['tgt']:.0f}")
            if parts:
                self._event("Armed " + ", ".join(parts) + f" (entry value {entry_value:.0f})")

    def _arm(self):
        self._armed = True
        if self.engine.index_key:
            self._listen(self.engine.index_key)

    def _listen(self, key: Key | None):
        if key is None or key in self._listening:
            return
        self._listening.add(key)
        self.store.on_tick(key, self._on_tick)
        if self.settings.trade_monitoring == "CANDLE_CLOSE":
            self.store.on_candle(key, self._on_candle)

    def _disarm(self):
        for key in list(self._listening):
            self.store.off_tick(key, self._on_tick)
            self.store.off_candle(key, self._on_candle)
        self._listening.clear()
        self._armed = False

    def _monitoring_stopped(self) -> bool:
        """Past stop_monitoring_time for today: no SL / target / trailing / overall check,
        no entry or re-entry until the next trading day (AlgoTest 'Stop Monitoring After')."""
        return self.stop_secs is not None and secs_now() >= self.stop_secs

    def _gate_open(self) -> bool:
        """Monitoring is on: not past today's stop-monitoring time and, on the
        carry days of a BTST / positional hold, past the open or delay_restart_time."""
        if self._monitoring_stopped():
            return False
        if not self.is_multiday:
            return True
        today = today_ist()
        if today <= self.trade_date:
            return True
        s = secs_now()
        if s < MARKET_OPEN_SECS:
            return False
        if self.delay_restart_secs is not None and s < self.delay_restart_secs:
            return False
        return True

    def _on_tick(self, key: Key, price: float, ts: float):
        if self._squaring:
            return
        self._check_waits(key, price, ts)
        if self.paused or not self._gate_open():
            return
        for leg in self._by_key.get(key, ()):
            self._check_leg(leg, price)
        if key == self.engine.index_key:
            for legs in self._by_key.values():
                for leg in legs:
                    if leg.status == "open" and (str(leg.meta.get("stoploss_type", "")).upper() in UNDERLYING_TYPES
                                                 or str(leg.meta.get("target_type", "")).upper() in UNDERLYING_TYPES):
                        self._check_leg(leg, self.store.ltp(leg.key) or leg.entry_price, price)
        
        self._check_overall(hwm_only=self.settings.trade_monitoring != "LTP")

    def _on_candle(self, key: Key, candle: Candle):
        """CANDLE_CLOSE monitoring, AlgoTest's rules: the SENSEX candle (it ticks every
        second) is the minute clock. At its close: exits whose underlying condition fired
        during the minute go out, underlying-momentum entries that fired go in, deferred
        re-entries (Re-ASAP / Re-Momentum / Re-Cost) start, and the overall SL / target /
        trailing stop is judged. In LTP mode everything is judged on ticks."""
        if self.paused or self._squaring or not self._gate_open():
            return
        if self.settings.trade_monitoring == "LTP" or key != self.engine.index_key:
            return
        for leg in [l for l in self.legs if l.exit_at_close and l.status == "open"]:
            reason, leg.exit_at_close, leg.exited_at_close = leg.exit_at_close, None, True
            leg.status = "exiting"
            self._event(f"Leg {leg.leg_number}: candle close -- exiting on the underlying {reason}")
            self._spawn(self._exit_leg(leg, reason))
        for leg in [l for l in self.legs if l.enter_at_close]:
            leg.enter_at_close = False
            self._event(f"Leg {leg.leg_number}: candle close -- entering on the underlying momentum")
            self._spawn(self._enter_sequential(leg) if leg.kind == "observation" else self._enter_conditional(leg))
        pending, self._pending_reentries = self._pending_reentries, []
        for leg, reason in pending:
            self._spawn(self._maybe_reenter(leg, reason))
        self._check_overall()

    def _check_leg(self, leg: LegState, price: float, spot: float | None = None):
        if leg.status != "open" or price is None:
            return
        if leg.next_exit_try and time.time() < leg.next_exit_try:
            return                                 # a failed exit is cooling down -- no order storm
        m = leg.meta
        if leg.trail_step:
            # Monitoring CONTINUOUS: trail on the best price seen since the last
            # application. DELAYED: only the LTP at the end of each interval counts
            # (a spike that fades inside the interval is ignored). Either way the
            # stop is applied -- and the SL-L order modified -- once per trail_frequency_sec.
            ls = self._ls(leg.leg_number)
            now_t = time.time()
            favorable = (price - leg.entry_price) * leg.direction
            if ls.trail_monitoring == "CONTINUOUS" and favorable > leg.best_move:
                leg.best_move = favorable
            if now_t >= leg.next_trail_at:
                leg.next_trail_at = now_t + ls.trail_frequency_sec
                if ls.trail_monitoring == "DELAYED" and favorable > leg.best_move:
                    leg.best_move = favorable
                steps = math.floor(leg.best_move / leg.trail_step)
                new_sl = leg.base_sl + leg.direction * steps * leg.trail_gain
                if (leg.direction > 0 and new_sl > leg.sl) or (leg.direction < 0 and new_sl < leg.sl):
                    leg.sl = round_tick(new_sl, leg.contract.tick_size)
                    self.db.submit(store.update_leg, leg.live_leg_id, stoploss_price=leg.sl)
                    if leg.sl_order_id:
                        self._spawn(self._modify_sl_order(leg))
        sl_type = str(m.get("stoploss_type") or "POINTS").upper()
        tgt_type = str(m.get("target_type") or "POINTS").upper()
        if spot is None and (sl_type in UNDERLYING_TYPES or tgt_type in UNDERLYING_TYPES):
            spot = self.store.ltp(self.engine.index_key) if self.engine.index_key else None
        hit, via_spot = None, False
        if leg.sl is not None and leg.sl_order_id:
            # the stop rests at the broker as an SL-L order: the exchange triggers it.
            # Only step in if the price has run THROUGH its limit (triggered but unfilled).
            lim = float(leg.sl_payload.get("limitPrice") or 0)
            if lim and ((leg.direction > 0 and price < lim) or (leg.direction < 0 and price > lim)):
                hit = "stoploss"
        elif leg.sl is not None:
            if sl_type in PREMIUM_TYPES:
                if (leg.direction > 0 and price <= leg.sl) or (leg.direction < 0 and price >= leg.sl):
                    hit = "stoploss"
            elif spot is not None:
                if (leg.spot_bullish and spot <= leg.sl) or (not leg.spot_bullish and spot >= leg.sl):
                    hit, via_spot = "stoploss", True
        if hit is None and leg.tgt is not None:
            if tgt_type in PREMIUM_TYPES:
                if (leg.direction > 0 and price >= leg.tgt) or (leg.direction < 0 and price <= leg.tgt):
                    hit = "target"
            elif spot is not None:
                if (leg.spot_bullish and spot >= leg.tgt) or (not leg.spot_bullish and spot <= leg.tgt):
                    hit, via_spot = "target", True
        if hit and via_spot and self.settings.trade_monitoring == "CANDLE_CLOSE":
            # AlgoTest: an underlying SL / target is checked on LTP, the trade is taken at the candle close
            if leg.exit_at_close is None:
                leg.exit_at_close = hit
                self._event(f"Leg {leg.leg_number}: underlying {hit} triggered at spot {spot} "
                            f"(level {leg.sl if hit == 'stoploss' else leg.tgt}) -- exit at the candle close")
            return
        if hit:
            leg.status = "exiting"
            msg = f"Leg {leg.leg_number}: {hit} hit at {price} (level {leg.sl if hit == 'stoploss' else leg.tgt})"
            if leg.exit_fails:                     # a retry of an already-breached stop: log only
                logger.info(f"[RUN {self.id}] {msg} -- exit attempt {leg.exit_fails + 1}")
            else:
                self._event(msg)
            self._spawn(self._exit_leg(leg, hit))

    def _trade_realised(self) -> float:
        return sum(l.pnl for l in self.legs if l.trade_id == self._trade_id and l.status == "closed")

    def _check_overall(self, hwm_only: bool = False):
        if self._squaring:
            return
        ov = self._overall
        if not ov:
            return
        mtm = self._trade_realised() + self.unrealised()
        sl = ov["sl"]
        if sl is not None and ov["trail_step"] and mtm > ov["best"]:
            ov["best"] = mtm                       # the trailing high-water mark updates on every tick in both modes
        if hwm_only:
            return                                 # CANDLE_CLOSE: the stop / target / trail are judged at the candle close
        if sl is not None and ov["trail_step"]:
            steps = math.floor(max(ov["best"], 0) / ov["trail_step"])
            # engine rule: every `trail_step` of best profit tightens the stop by
            # `trail_gain`, never past break-even (threshold clipped at 0)
            sl = max(ov["sl"] - steps * ov["trail_gain"], 0.0)
            if sl != ov.get("sl_now", ov["sl"]):
                self._event(f"Overall SL trailed: best MTM {ov['best']:.0f} -> {steps} step(s), "
                            f"stop now at MTM {-sl:.0f} (was {-ov.get('sl_now', ov['sl']):.0f})")
            ov["sl_now"] = sl
        if sl is not None and mtm <= -sl:
            self._event(f"Overall stop-loss hit: MTM {mtm:.0f} (threshold {-sl:.0f})", "warn")
            self._squaring = True          # claim the breach NOW: the next tick must not fire it again
            self._spawn(self._overall_hit("overall_stoploss"))
            return
        if ov["tgt"] is not None and mtm >= ov["tgt"]:
            self._event(f"Overall target hit: MTM {mtm:.0f} (threshold {ov['tgt']:.0f})")
            self._squaring = True          # claim the breach NOW: the next tick must not fire it again
            self._spawn(self._overall_hit("overall_target"))

    async def _overall_hit(self, reason: str):
        held = {l.leg_number: l.side for l in self.legs if l.trade_id == self._trade_id and l.kind == "trade" and l.side in ("BUY", "SELL")}
        await self._squareoff_all(reason)
        if not self.active:                # a manual square-off finished the deployment meanwhile
            return
        if self._overall_reentry_left > 0 and not self._monitoring_stopped() \
                and now_ist() < self.exit_dt - timedelta(seconds=self.REENTRY_CUTOFF_SECS):
            self._overall_reentry_left -= 1
            self._event(f"Overall re-entry {self._overall_mode} ({self._overall_reentry_left} left)")
            self._squaring = False
            await self._enter_all(reverse=self._overall_reverse, mode=f"OVERALL_{self._overall_mode}", held_sides=held)
        else:
            self._finish("squared_off", reason)

    async def _finish_after_squareoff(self, reason: str):
        await self._squareoff_all(reason)
        self._finish("squared_off", reason)

    async def _exit_leg(self, leg: LegState, reason: str):
        if leg.status not in ("open", "exiting"):
            return
        if getattr(self.broker, "session_lost", False):
            # no order can reach the broker: a resting SL-L stays as it is and the exit is retried
            leg.status, leg.error = "open", f"exit order not sent -- {SESSION_LOST_ERROR}"
            self._exit_problem(leg, f"Leg {leg.leg_number}: {leg.error}. Position still open!")
            self._exit_failed(leg)
            self._persist_leg(leg)
            return
        leg.status = "exiting"
        side = _flip(leg.side)
        ltp = self.store.ltp(leg.key) or leg.entry_price
        self._warn_if_stale(leg, "exit")
        if self.store.age(leg.key) > self.STALE_LTP_SECS:
            self._check_broker_quote(leg, f"{reason} exit")
        ls = self._ls(leg.leg_number)
        order_type = ls.exit_order_type
        _, bid, ask = self.store.quote(leg.key)
        price = order_limit_price(ltp, side, order_type, ls.exit_limit_buffer, ls.buffer_kind("exit"),
                                  leg.contract.tick_size, bid, ask)
        tag = f"D{self.id}{leg.tag('X')}"[:20]
        app_id = payload = None
        # A stop-loss already resting at the broker is REUSED: the SL-L order is
        # modified into this exit (target, exit time, square-off, overall rule, or a
        # stop the market ran through) instead of sending a second order.
        sl_oid, sl_payload = leg.sl_order_id, leg.sl_payload
        if sl_oid:
            leg.sl_order_id = None                       # take the order over from its watcher
            latest = self.broker.tracker.latest(sl_oid)
            if latest is not None and latest.status == "Filled":
                self._close_leg(leg, latest.avg_price or ltp, "stoploss")
                return
            try:
                await self.broker.modify(sl_oid, sl_payload, order_type="LIMIT", limit_price=price)
                app_id, payload = sl_oid, sl_payload
                self._event(f"Leg {leg.leg_number}: SL-L order {sl_oid} at the {self.venue} converted to the {reason} exit (limit {price})")
            except XTSError as e:
                await self.broker.refresh_order(sl_oid)
                latest = self.broker.tracker.latest(sl_oid)
                if latest is not None and latest.status == "Filled":      # the stop filled first
                    self._close_leg(leg, latest.avg_price or ltp, "stoploss")
                    return
                self._event(f"Leg {leg.leg_number}: could not convert SL-L order {sl_oid} ({e}) -- cancelling it and sending a fresh exit", "warn")
                try:
                    await self.broker.cancel(sl_oid, sl_payload.get("orderUniqueIdentifier", ""))
                except XTSError as e2:
                    self._event(f"Leg {leg.leg_number}: SL-L order {sl_oid} could not be cancelled ({e2}) -- check the broker terminal", "error")
        if app_id is None:
            payload = self.broker.build_order(
                segment="BSEFO", instrument_id=leg.contract.instrument_id, side=side, quantity=leg.qty,
                order_type="LIMIT", product=ls.product, limit_price=price, tag=tag)
            self.db.submit(store.log_order, deployment_id=self.id, live_leg_id=leg.live_leg_id, app_order_id=None,
                           unique_tag=tag, action="place", side=side, order_type=order_type, quantity=leg.qty,
                           price=price, status="sent", reason=reason, payload=payload)
            try:
                app_id = await self.broker.place(payload)
            except XTSError as e:
                leg.status, leg.error = "open", _order_failure("exit", e)
                self._exit_problem(leg, f"Leg {leg.leg_number}: {leg.error.upper() if not isinstance(e, XTSTransportError) else leg.error}. Position still open!")
                self._exit_failed(leg)
                self._persist_leg(leg)
                return
        leg.exit_order_id = app_id
        if ls.exit_convert_to_market_sec > 0:
            upd = await self._chase(leg, app_id, payload, ls.exit_convert_to_market_sec,
                                    ls.exit_limit_buffer, ls.buffer_kind("exit"), order_type)
        else:
            upd = await self.broker.wait_terminal(app_id, self.ORDER_TIMEOUT_SECS)
        if upd is None or upd.status != "Filled":
            # an exit must never be left resting: re-price it to MPP, then cancel + fresh MPP order
            self._exit_problem(leg, f"Leg {leg.leg_number}: exit limit {_order_outcome(upd)} -- re-pricing as MPP", "warn",
                               reason=_order_outcome(upd))
            try:
                if upd is None:
                    await self._modify_to_mpp(leg, app_id, payload)
                    upd = await self.broker.wait_terminal(app_id, 15.0)
                if upd is None or upd.status != "Filled":
                    mkt = dict(payload, orderType="LIMIT",
                               limitPrice=self._mpp(leg, side, ltp),
                               orderUniqueIdentifier=(tag + "M")[:20])
                    if upd is None:
                        try:
                            await self.broker.cancel(app_id, tag)
                        except XTSError:
                            pass
                    app_id = await self.broker.place(mkt)
                    leg.exit_order_id = app_id
                    upd = await self.broker.wait_terminal(app_id, 15.0)
            except XTSError as e:
                self._exit_problem(leg, f"Leg {leg.leg_number}: market exit failed -- {e}", reason=str(e))
        if upd is not None:
            self.db.submit(store.log_order, deployment_id=self.id, live_leg_id=leg.live_leg_id, app_order_id=app_id,
                           unique_tag=tag, action="update", side=side, order_type=order_type, quantity=leg.qty,
                           price=price, status=upd.status, filled_qty=upd.filled_qty, avg_price=upd.avg_price,
                           reason=upd.reason, payload=upd.raw)
        if upd is None or upd.status != "Filled":
            leg.status, leg.error = "open", f"exit {_order_outcome(upd)}"
            self._exit_problem(leg, f"Leg {leg.leg_number}: EXIT {_order_outcome(upd).upper()} -- position still open, square off manually")
            self._check_broker_quote(leg, "exit not filled")
            self._exit_failed(leg)
            self._persist_leg(leg)
            return
        self._close_leg(leg, upd.avg_price or ltp, reason)

    def _close_leg(self, leg: LegState, price: float, reason: str):
        """Book a filled exit exactly once, whichever path saw it first (the
        exit order, or the SL-L order filling at the broker)."""
        if leg.status == "closed":
            return
        leg.exit_price = round(price, 2)
        leg.exit_ts = now_ist()
        leg.exit_reason = reason
        leg.pnl = round((leg.exit_price - leg.entry_price) * leg.direction * leg.qty, 2)
        leg.status = "closed"
        leg.sl_order_id = None
        self.realised += leg.pnl
        self._event(f"Leg {leg.leg_number}: exit {_flip(leg.side)} @ {leg.exit_price} ({reason}) PnL {leg.pnl:+.2f}"
                    + (f" -- filled after {leg.exit_fails} failed attempt(s)" if leg.exit_fails else ""))
        self._persist_leg(leg)
        self.db.submit(store.set_realised_pnl, self.id, self.realised)
        if leg.key in self._by_key and leg in self._by_key[leg.key]:
            self._by_key[leg.key].remove(leg)
        if reason in ("stoploss", "target") and not self._squaring:
            # AlgoTest CANDLE_CLOSE: Re-ASAP / Re-Momentum / Re-Cost start at the candle close after the
            # exit; an exit that itself went out at the close re-enters immediately after it
            if self.settings.trade_monitoring == "CANDLE_CLOSE" and not leg.exited_at_close:
                self._pending_reentries.append((leg, reason))
                self._event(f"Leg {leg.leg_number}: re-entry waits for the candle close")
            else:
                self._spawn(self._maybe_reenter(leg, reason))

    def _ls(self, leg_number: int) -> LegExecution:
        """The leg-level execution settings this leg runs with."""
        ls = self._leg_settings.get(leg_number)
        if ls is None:
            ls = self._leg_settings[leg_number] = self.settings.for_leg(leg_number)
        return ls

    def _broker_sl_ok(self, leg: LegState) -> bool:
        """AlgoTest sends the stop as an SL-L order in advance. We do the same
        when the stop is a premium level, exits are LIMIT type, monitoring is
        on LTP (a resting order cannot wait for a candle close) and the broker
        lists StopLimit; otherwise the stop stays in software."""
        ls = self._ls(leg.leg_number)
        return (leg.sl is not None and leg.status == "open" and not leg.sl_order_id
                and not self._monitoring_stopped()           # past the stop monitoring time: no resting stop today
                and str(leg.meta.get("stoploss_type") or "POINTS").upper() in PREMIUM_TYPES
                and ls.exit_order_type == "LIMIT"            # MPP exits: AlgoTest keeps the stop in software, no SL-L / buffers
                and ls.sl_order_at_broker                    # premium stops are tick-judged in BOTH monitoring modes
                and getattr(self.broker, "supports_stop_limit", None) is not False)

    def _sl_prices(self, leg: LegState) -> tuple[float, float]:
        ls = self._ls(leg.leg_number)
        return stop_limit_prices(leg.sl, _flip(leg.side), ls.exit_trigger_buffer, ls.exit_limit_buffer,
                                 ls.buffer_kind("exit"), leg.contract.tick_size)

    async def _place_sl_order(self, leg: LegState):
        ls = self._ls(leg.leg_number)
        side = _flip(leg.side)
        trigger, limit = self._sl_prices(leg)
        tag = f"D{self.id}{leg.tag('S')}"[:20]
        payload = self.broker.build_order(
            segment="BSEFO", instrument_id=leg.contract.instrument_id, side=side, quantity=leg.qty,
            order_type="STOPLIMIT", product=ls.product, limit_price=limit, stop_price=trigger, tag=tag)
        self.db.submit(store.log_order, deployment_id=self.id, live_leg_id=leg.live_leg_id, app_order_id=None,
                       unique_tag=tag, action="place", side=side, order_type="STOPLIMIT", quantity=leg.qty,
                       price=limit, status="sent", reason=f"stoploss trigger {trigger}", payload=payload)
        try:
            app_id = await self.broker.place(payload)
        except XTSError as e:
            self._event(f"Leg {leg.leg_number}: {_order_failure('SL-L', e)} -- the stop-loss stays in software", "warn")
            return
        if leg.status != "open":                     # the leg closed while the order was being placed
            try:
                await self.broker.cancel(app_id, tag)
            except XTSError:
                pass
            return
        leg.sl_order_id, leg.sl_payload = app_id, payload
        self._event(f"Leg {leg.leg_number}: stop-loss resting at the {self.venue} as SL-L {side} -- trigger {trigger}, limit {limit}")
        self._persist_leg(leg)
        self._spawn(self._watch_sl_order(leg, app_id))

    SL_REFRESH_EVERY_SECS = constant.SL_REFRESH_EVERY_SECS

    async def _watch_sl_order(self, leg: LegState, app_id: str):
        quiet = 0.0
        while leg.sl_order_id == app_id and leg.status in ("open", "exiting"):
            upd = await self.broker.tracker.wait_terminal(app_id, 5.0)
            if upd is None:
                quiet += 5.0
                if quiet >= self.SL_REFRESH_EVERY_SECS:
                    quiet = 0.0
                    await self.broker.refresh_order(app_id)
                continue
            if leg.sl_order_id != app_id:            # _exit_leg took the order over
                return
            self.db.submit(store.log_order, deployment_id=self.id, live_leg_id=leg.live_leg_id, app_order_id=app_id,
                           unique_tag=(leg.sl_payload or {}).get("orderUniqueIdentifier", ""), action="update",
                           side=_flip(leg.side), order_type="STOPLIMIT", quantity=leg.qty, status=upd.status,
                           filled_qty=upd.filled_qty, avg_price=upd.avg_price, reason=upd.reason, payload=upd.raw)
            if upd.status == "Filled":
                self._event(f"Leg {leg.leg_number}: stop-loss order filled at the {self.venue} @ {upd.avg_price}")
                self._close_leg(leg, upd.avg_price or leg.sl, "stoploss")
            else:
                leg.sl_order_id = leg.sl_payload = None
                self._event(f"Leg {leg.leg_number}: SL-L order {upd.status.lower()} by the broker ({upd.reason or 'no reason'}) "
                            f"-- the stop-loss is back in software", "warn")
                self._persist_leg(leg)
            return

    async def _modify_sl_order(self, leg: LegState):
        """Trailing: move the resting SL-L order to the new stop."""
        if leg.sl_busy or not leg.sl_order_id:
            return
        leg.sl_busy = True
        try:
            trigger, limit = self._sl_prices(leg)
            await self.broker.modify(leg.sl_order_id, leg.sl_payload, order_type="STOPLIMIT",
                                     limit_price=limit, stop_price=trigger)
            self._event(f"Leg {leg.leg_number}: SL-L order trailed -- stop {leg.sl}, trigger {trigger}, limit {limit}")
        except XTSError as e:
            self._event(f"Leg {leg.leg_number}: could not trail the SL-L order ({e})", "warn")
        finally:
            leg.sl_busy = False

    async def _squareoff_all(self, reason: str):
        self._squaring = True
        exits = []
        for leg in self.legs:
            if leg.status == "open":
                leg.status = "exiting"
                exits.append(self._exit_leg(leg, reason))
            elif leg.status == "waiting":
                leg.status, leg.error = "skipped", f"square-off ({reason}) before the entry condition was met"
                self._persist_wait(leg, "cancelled")
                if leg in self._waiting:
                    self._waiting.remove(leg)
            elif leg.status == "entering" and leg.entry_order_id:
                try:
                    await self.broker.cancel(leg.entry_order_id, leg.entry_payload.get("orderUniqueIdentifier", ""))
                except XTSError:
                    pass
        if exits:
            await asyncio.gather(*exits, return_exceptions=True)
        stuck = [l.leg_number for l in self.legs if l.status in ("open", "exiting")]
        if stuck:
            self._event(f"Legs still open after square-off: {stuck}", "error")

    async def _maybe_reenter(self, leg: LegState, reason: str):
        m = leg.meta
        mode = str(m.get("reentry_sl_type" if reason == "stoploss" else "reentry_target_type") or "").upper()
        left = leg.reentry_sl_left if reason == "stoploss" else leg.reentry_tgt_left
        if left <= 0 or not mode or self.paused or self._squaring or self.halted or self._monitoring_stopped() \
                or now_ist() >= self.exit_dt - timedelta(seconds=self.REENTRY_CUTOFF_SECS):
            return
        sl_left = leg.reentry_sl_left - (1 if reason == "stoploss" else 0)
        tgt_left = leg.reentry_tgt_left - (1 if reason == "target" else 0)

        if mode == "LAZY_LEG":
            cfg = m.get("lazy_leg")
            if not cfg:
                self._event(f"Leg {leg.leg_number}: LAZY_LEG re-entry configured but no lazy_leg definition", "warn")
                return
            lazy = _prepare_meta(cfg, leg.leg_number)
            new = LegState(leg.leg_number, lazy, leg.attempt + 1, str(lazy.get("position_type", "BUY")).upper(), entry_mode="LAZY_LEG")
            # the lazy leg carries its OWN re-entry budget (engine: current_leg_meta = lazy_leg_meta)
        else:
            side = _flip(leg.side) if mode.endswith("REVERSE") else leg.side
            new = LegState(leg.leg_number, m, leg.attempt + 1, side, entry_mode=mode)
            new.reentry_sl_left, new.reentry_tgt_left = sl_left, tgt_left
        new.trade_id = self._trade_id
        self.legs.append(new)
        self._event(f"Leg {leg.leg_number}: re-entry #{new.attempt} ({mode}, SL {new.reentry_sl_left} / TGT {new.reentry_tgt_left} left)")

        if mode.startswith("RE_COST"):
            new.option_type, new.contract, new.key, new.qty = leg.option_type, leg.contract, leg.key, leg.qty
            self._arm_cost_wait(new, leg.entry_price, exited_above=leg.exit_price > leg.entry_price)
            return
        try:
            await self._resolve_contract(new)          # RE_ASAP / RE_MOMENTUM / LAZY_LEG: fresh strike now
        except Exception as e:
            self._resolve_failed(new, e, "re-entry cannot resolve contract")
            await self._after_entries([new])                # a failed re-entry = error state with Resume
            return
        if mode.startswith("RE_MOMENTUM") or mode == "LAZY_LEG":
            if self._arm_condition(new, new.meta, momentum_only=True):
                return
        await self._enter_conditional(new)

    async def _monitor_until_exit(self):
        while self.active:
            now = now_ist()
            if now >= self.exit_dt:
                if self.overnight_paused:
                    self._event(f"Exit time {hms(self.exit_secs)} on {self.exit_date} reached while paused -- strategy was not restarted", "error")
                    await self.switch_to_manual(NOT_RESTARTED_REASON, status="error")
                    break
                self._event(f"Exit time {hms(self.exit_secs)} on {self.exit_date} reached -- squaring off")
                await self._squareoff_all("exit_time")
                self._finish("squared_off", "exit_time")
                break
            if self.stop_secs is not None and self._stopped_on != now.date() and secs_now() >= self.stop_secs:
                self._stopped_on = now.date()
                await self._stop_monitoring_today()
            if self.is_multiday and not self.paused and now.date() < self.exit_date and secs_now() >= OVERNIGHT_PAUSE_SECS:
                await self._pause_overnight()
            if self.mode == "live" and time.time() - self._last_reconcile >= self.RECONCILE_EVERY_SECS \
                    and is_trading_day(now.date()) and MARKET_OPEN_SECS <= secs_now() <= MARKET_CLOSE_SECS \
                    and not getattr(self.broker, "session_lost", False):
                self._last_reconcile = time.time()
                await self._reconcile_with_broker("periodic")
            for leg in self.legs:                      # once a second: open legs priced on old ticks
                if leg.status == "open":
                    self._warn_if_stale(leg, "monitoring")
            pending = any(l.status in PENDING_STATUSES or l.is_open for l in self.legs)
            if not pending and not self._entering and not self.halted and self.legs and self._overall_reentry_left == 0:
                self._finish("completed", "all legs closed")
                break
            await asyncio.sleep(min(1.0, max(0.05, (self.exit_dt - now).total_seconds())))

    async def _stop_monitoring_today(self):
        """AlgoTest 'Stop Monitoring After' (once per day, from _monitor_until_exit): the
        resting SL-L orders and any open entry order are cancelled; _gate_open is closed
        for the rest of the day, so no stop / target / trailing / overall check and no
        (re-)entry fires. Waiting legs (momentum / range / at-cost, deferred candle-close
        actions) stay armed but asleep: on a BTST / positional carry day they resume on
        the first tick after the restart, an intraday one is skipped at exit_time as usual.
        Open legs stay as they are and still square off at exit_time; the morning restart
        (_go_live) puts the SL-L orders back."""
        cancelled = []
        for leg in self.legs:
            if leg.status == "open" and leg.sl_order_id:
                try:
                    await self.broker.cancel(leg.sl_order_id, "")
                except XTSError as e:
                    self._event(f"Leg {leg.leg_number}: SL-L order {leg.sl_order_id} could not be cancelled ({e}) "
                                f"-- cancel it at the {self.venue}", "warn")
                leg.sl_order_id = leg.sl_payload = None
                self._persist_leg(leg)
                cancelled.append(leg.leg_number)
            elif leg.status == "entering" and leg.entry_order_id:
                try:
                    await self.broker.cancel(leg.entry_order_id, leg.entry_payload.get("orderUniqueIdentifier", ""))
                except XTSError:
                    pass                                # _place_entry books the outcome as skipped
        asleep = [l.leg_number for l in self._waiting if l.status == "waiting"]
        detail = []
        if cancelled:
            detail.append(f"SL-L order(s) of leg(s) {', '.join(map(str, cancelled))} cancelled")
        if asleep:
            detail.append(f"pending entry of leg(s) {', '.join(map(str, asleep))} "
                          + ("resumes after the restart" if self.is_multiday and today_ist() < self.exit_date else "is void"))
        self._event(f"Stop monitoring time {hms(self.stop_secs)} reached -- no stop-loss / target / entry "
                    f"monitoring for the rest of the day; open position exits at {hms(self.exit_secs)} on {self.exit_date}"
                    + (" (" + "; ".join(detail) + ")" if detail else ""), "warn")

    async def _restore(self):
        rows = await asyncio.to_thread(store.list_legs, self.id)
        pending = await asyncio.to_thread(store.list_waits, self.id)
        if self.is_positional and self.status == "scheduled" and not self.overnight_paused:
            if not self._plan_dates():
                return
        if not rows and not pending and self.status in ("scheduled", "running", "paused"):
            self._event("Worker restarted before entry -- resuming schedule")
            self._restored.set()
            if await self._wait_for_entry():
                await self._enter_all(reverse=False, mode="ENTRY")
            return
        self._event("Worker restarted -- restoring open legs and pending conditional entries from the database", "warn")
        if self.is_positional and self.cycle_expiry is None:
            for r in rows:
                if r.get("expiry"):
                    self.cycle_expiry = _as_date(r["expiry"])
                    break
        book = {}
        try:
            for row in await self.broker.order_book():
                book[str(row.get("AppOrderID"))] = row
        except Exception as e:
            self._event(f"Order book unavailable during restore: {e}", "warn")
        self._trade_id = 1
        used: dict[int, list[int]] = {}                  # leg_number -> [SL re-entries used, target re-entries used]
        prev_exit: dict[int, str | None] = {}            # leg_number -> exit_reason of the previous attempt
        overall_seen: dict[int, int] = {}                # leg_number -> OVERALL_* re-entries seen so far
        for r in rows:
            meta = self.leg_defs[r["leg_number"] - 1] if 0 < r["leg_number"] <= len(self.leg_defs) else {}
            if meta.get("sequential_leg"):
                meta = _prepare_meta(meta["sequential_leg"], r["leg_number"])
            mode = r.get("entry_mode") or "ENTRY"
            if mode == "LAZY_LEG" and meta.get("lazy_leg"):
                meta = _prepare_meta(meta["lazy_leg"], r["leg_number"])
            leg = LegState(r["leg_number"], meta, r["attempt"], r["side"], entry_mode=mode)
            # the re-entry budget is not stored per row: rebuild it from the attempts that already
            # consumed it, else a restart hands every restored leg its full budget again
            n = r["leg_number"]
            u = used.setdefault(n, [0, 0])
            if r["attempt"] > 1 and mode.startswith("RE_"):
                if prev_exit.get(n) == "stoploss":
                    u[0] += 1
                elif prev_exit.get(n) == "target":
                    u[1] += 1
            if mode != "LAZY_LEG":
                leg.reentry_sl_left = max(0, leg.reentry_sl_left - u[0])
                leg.reentry_tgt_left = max(0, leg.reentry_tgt_left - u[1])
            prev_exit[n] = r.get("exit_reason")
            # every OVERALL_* attempt opened a new trade: the leg belongs to that trade and the
            # overall re-entry budget was spent once (rebuilt below, not reset to full)
            if mode.startswith("OVERALL_"):
                overall_seen[n] = overall_seen.get(n, 0) + 1
            leg.trade_id = 1 + overall_seen.get(n, 0)
            self._trade_id = max(self._trade_id, leg.trade_id)
            leg.live_leg_id = r["live_leg_id"]
            leg.option_type = r.get("option_type") or leg.option_type
            leg.contract = self.master.by_id.get(int(r["instrument_id"])) if r.get("instrument_id") else None
            leg.key = (SEG_BSEFO, int(r["instrument_id"])) if r.get("instrument_id") else None
            leg.qty, leg.lots = int(r["quantity"]), int(r["lots"])
            leg.status = r["status"]
            leg.entry_order_id, leg.exit_order_id = r.get("entry_order_id"), r.get("exit_order_id")
            leg.entry_price = float(r["entry_price"]) if r.get("entry_price") is not None else None
            leg.spot_at_entry = float(r["underlying_at_entry"]) if r.get("underlying_at_entry") is not None else None
            leg.sl = leg.base_sl = float(r["stoploss_price"]) if r.get("stoploss_price") is not None else None
            leg.tgt = float(r["target_price"]) if r.get("target_price") is not None else None
            leg.exit_price = float(r["exit_price"]) if r.get("exit_price") is not None else None
            leg.pnl = float(r.get("pnl") or 0)
            leg.exit_reason = r.get("exit_reason")
            leg.ref_price = float(r["ref_price"]) if r.get("ref_price") is not None else None
            leg.sl_order_id = r.get("sl_order_id")
            leg.entry_ts = r["entry_time"].replace(tzinfo=IST) if r.get("entry_time") else None
            leg.exit_ts = r["exit_time"].replace(tzinfo=IST) if r.get("exit_time") else None
            self.legs.append(leg)
            if leg.status in ("entering", "exiting"):
                oid = leg.entry_order_id if leg.status == "entering" else leg.exit_order_id
                row = book.get(str(oid)) if oid else None
                if row is None and leg.status == "entering" and not oid:
                    # the worker stopped before the order id was saved: find the order by its tag
                    tag = f"D{self.id}{leg.tag('E')}"[:20]
                    row = next((b for b in book.values() if str(b.get("OrderUniqueIdentifier") or "") == tag), None)
                    if row:
                        oid = leg.entry_order_id = str(row.get("AppOrderID"))
                upd = OrderUpdate.from_xts(row) if row else None
                if leg.status == "entering":
                    if upd and upd.status == "Filled" and leg.contract:
                        leg.qty = upd.filled_qty or leg.qty
                        await self.feed.subscribe([leg.key]); self._subscribed.add(leg.key)
                        self._on_entry_filled(leg, upd.avg_price)
                    else:
                        if upd and not upd.terminal:
                            try:
                                await self.broker.cancel(oid, "")
                            except XTSError:
                                pass
                        leg.status, leg.error = "error", ENTRY_UNRESOLVED_ERROR
                        self._persist_leg(leg)
                else:
                    if upd and upd.status == "Filled":
                        leg.exit_price = upd.avg_price
                        leg.pnl = round((leg.exit_price - leg.entry_price) * leg.direction * leg.qty, 2)
                        leg.status, leg.exit_reason = "closed", "restored"
                        self.realised += leg.pnl
                        self._persist_leg(leg)
                    else:
                        leg.status = "open"
                        self._event(f"Leg {leg.leg_number}: exit unresolved across restart -- treating as open", "warn")
            if leg.status == "open" and leg.key and leg.contract:
                await self.feed.subscribe([leg.key]); self._subscribed.add(leg.key)
                self._by_key.setdefault(leg.key, []).append(leg)
                self._init_trailing(leg)
                if leg.sl_order_id:                  # the stop was resting at the broker when the worker stopped
                    sl_row = book.get(str(leg.sl_order_id))
                    sl_upd = OrderUpdate.from_xts(sl_row) if sl_row else None
                    if sl_upd and sl_upd.status == "Filled":
                        self._event(f"Leg {leg.leg_number}: stop-loss order filled at the {self.venue} while the worker was down")
                        self._close_leg(leg, sl_upd.avg_price or leg.sl, "stoploss")
                        continue
                    if sl_upd and not sl_upd.terminal:
                        trigger, limit = self._sl_prices(leg)
                        leg.sl_payload = self.broker.build_order(
                            segment="BSEFO", instrument_id=leg.contract.instrument_id, side=_flip(leg.side),
                            quantity=leg.qty, order_type="STOPLIMIT", product=self._ls(leg.leg_number).product,
                            limit_price=float(sl_row.get("OrderPrice") or limit),
                            stop_price=float(sl_row.get("OrderStopPrice") or trigger),
                            tag=str(sl_row.get("OrderUniqueIdentifier") or ""))
                        self.broker.tracker.handle(sl_upd)
                        self._spawn(self._watch_sl_order(leg, leg.sl_order_id))
                        self._event(f"Leg {leg.leg_number}: SL-L order {leg.sl_order_id} is still resting at the {self.venue} -- watching it")
                    else:
                        leg.sl_order_id = None       # gone (cancelled / not in today's book)
                if not self.paused and secs_now() >= MARKET_OPEN_SECS and self._broker_sl_ok(leg):
                    self._spawn(self._place_sl_order(leg))   # no resting stop: put one back
        if self.engine.index_key:
            await self._spot()
        await self._reconcile_with_broker("restore")   # the broker's book is the truth after a restart
        await self._restore_waits()
        latest = {l.leg_number: l for l in self.legs if l.kind == "trade"}
        # an entry cut off by the restart never leaves a 'running' strategy with a missing leg: Error + Resume
        unresolved = [l for l in latest.values() if l.status == "error" and l.error == ENTRY_UNRESOLVED_ERROR]
        if unresolved and not self.halted:
            self._halt(unresolved)
        elif self.halted:                                 # legs awaiting Resume survive a worker restart
            self.failed_legs = [l for l in latest.values() if l.status == "error"]
            self._event(f"Restored with leg(s) {self._failed_nums()} never entered -- they await Resume; "
                        f"the open legs are monitored", "warn")
        if self.status == "paused":
            self.paused = True
        elif self.status == "scheduled" and self.overnight_paused:      # a restart scheduled before the worker died
            stamp = self.status_reason[len(RESTART_REASON):len(RESTART_REASON) + 19]
            when = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S").replace(tzinfo=IST)
            self._spawn(self._scheduled_restart(when))
        elif self.is_multiday and secs_now() < MARKET_OPEN_SECS:
            self.paused = self.overnight_paused = True
            self._spawn(self._scheduled_restart(at(today_ist(), RESTART_EARLIEST_SECS)))
        elif not self.halted:
            self._set_status("running", "restored after restart")
        self._arm()
        for key in list(self._by_key):
            self._listen(key)
        self._recompute_overall()
        if self._trade_id > 1 and self._overall_reentry_left == 0:
            s = self.strategy                             # budget as configured, minus the re-entries already made
            if s.get("is_overall_reentry_sl") and s.get("overall_reentry_sl_value"):
                self._overall_reentry_left = int(s["overall_reentry_sl_value"])
                self._overall_mode = str(s.get("overall_reentry_sl_type") or "RE_ASAP").upper()
            elif s.get("is_overall_reentry_target") and s.get("overall_reentry_target_value"):
                self._overall_reentry_left = int(s["overall_reentry_target_value"])
                self._overall_mode = str(s.get("overall_reentry_target_type") or "RE_ASAP").upper()
            self._overall_reverse = self._overall_mode.endswith("REVERSE")
            self._overall_reentry_left = max(0, self._overall_reentry_left - (self._trade_id - 1))

    async def _restore_waits(self):
        """Re-arm every pending conditional entry exactly as it was persisted:
        same contract, same trigger / range so far, same deadline."""
        rows = await asyncio.to_thread(store.list_waits, self.id)
        for r in rows:
            meta = (r.get("meta") or {}).get("leg") or {}
            if not meta:
                continue
            leg = LegState(r["leg_number"], meta, r["attempt"], r.get("side") or "OBS",
                           entry_mode=r.get("entry_mode") or "ENTRY", kind=r.get("leg_kind") or "trade")
            leg.seq_meta = (r.get("meta") or {}).get("seq_meta")
            leg.trade_id = int(r.get("trade_id") or 1)
            leg.reentry_sl_left, leg.reentry_tgt_left = int(r.get("reentry_sl_left") or 0), int(r.get("reentry_tgt_left") or 0)
            leg.option_type = meta.get("_option_type") or leg.option_type
            contract = self.master.by_id.get(int(r["instrument_id"])) if r.get("instrument_id") else None
            if contract is None:
                self._event(f"Leg {leg.leg_number}: pending {r['kind']} entry NOT restored -- contract "
                            f"{r.get('instrument_id')} is not in today's master", "warn")
                self.db.submit(store.update_wait, self.id, r["leg_number"], r["attempt"], status="skipped")
                continue
            leg.contract, leg.key = contract, (contract.segment, contract.instrument_id)
            leg.qty, leg.lots = int(r.get("quantity") or 0), int(r.get("lots") or leg.lots)
            await self.feed.subscribe([leg.key]); self._subscribed.add(leg.key)
            leg.wait = r["kind"]
            leg.watch_key = ((int(r["watch_segment"]), int(r["watch_instrument_id"]))
                             if r.get("watch_instrument_id") else leg.key)
            if leg.watch_key not in (leg.key, self.engine.index_key):
                await self.feed.subscribe([leg.watch_key]); self._subscribed.add(leg.watch_key)
            leg.trigger = float(r["trigger_price"]) if r.get("trigger_price") is not None else None
            leg.trigger_up = bool(r["trigger_up"]) if r.get("trigger_up") is not None else True
            leg.range_hi = float(r["range_hi"]) if r.get("range_hi") is not None else None
            leg.range_lo = float(r["range_lo"]) if r.get("range_lo") is not None else None
            leg.range_high_side = bool(r["range_high_side"]) if r.get("range_high_side") is not None else True
            leg.range_end_dt = r["range_end_at"].replace(tzinfo=IST) if r.get("range_end_at") else None
            leg.wait_deadline = r["deadline"].replace(tzinfo=IST) if r.get("deadline") else None
            self.legs.append(leg)
            if leg.wait_deadline and now_ist() >= leg.wait_deadline:
                leg.status, leg.error = "skipped", "deadline passed while the worker was down"
                self._event(f"Leg {leg.leg_number}: pending {leg.wait} entry expired while the worker was down -- skipped", "warn")
                self._persist_wait(leg, "skipped")
                continue
            leg.status = "waiting"
            self._waiting.append(leg)
            self._listen(leg.watch_key)
            detail = (f"trigger {leg.trigger}" if leg.wait in ("momentum", "cost")
                      else f"range {leg.range_lo}..{leg.range_hi}, window until {leg.range_end_dt:%Y-%m-%d %H:%M}")
            self._event(f"Leg {leg.leg_number}: restored pending {leg.wait} entry on {contract.symbol} ({detail})")

    async def _reconcile_with_broker(self, where: str):
        """The broker's position book is the truth. For every leg we believe
        is open, check the broker still holds a position in that contract on
        our side (same product). None -> the leg was closed elsewhere (dealer
        terminal, broker RMS, expiry): mark it closed at the current LTP and
        say so loudly; smaller -> warn. Paper mode has no broker book."""
        if self.mode != "live":
            return
        open_legs = [l for l in self.legs if l.status == "open" and l.key and l.contract]
        if not open_legs:
            return
        try:
            positions = await self.broker.positions()
        except Exception as e:
            self._event(f"Broker position check ({where}) failed: {e}", "warn")
            return
        products = {self._ls(l.leg_number).product for l in open_legs}     # legs may override the product
        net, raw_rows, rows_total, other_products, unparseable = _position_book_net(positions, products)
        now = now_ist()
        acct = self.dep.get("broker_account_id")
        absent_warned = getattr(self, "_absent_warned", None)
        if absent_warned is None:
            absent_warned = self._absent_warned = {}       # instrument -> last absence reason reported
        warned_now: set[int] = set()
        for leg in open_legs:
            # a fill needs a moment to reach the position book: never judge a fresh leg
            if leg.entry_ts and (now - leg.entry_ts).total_seconds() < self.RECONCILE_GRACE_SECS:
                continue
            if leg.status != "open" or leg.exit_at_close or leg.exit_fails:
                continue
            iid = leg.contract.instrument_id
            if iid not in net:
                # ABSENCE IS NOT PROOF: never close on it. But say WHY the book has no usable row,
                # once per contract per check and only when the reason changes, not every minute.
                if iid in warned_now:
                    continue
                warned_now.add(iid)
                book_id = getattr(self.broker, "book_client_id", None)
                if rows_total == 0:
                    why = (f"the broker returned an EMPTY position book for clientID {book_id!r} -- a dealer/Pro "
                           f"login must query with one of the client codes it maps (see clientCodes at login)")
                elif iid in other_products:
                    why = (f"the book lists this contract only under product {sorted(other_products[iid])}, "
                           f"the leg expects {self._ls(leg.leg_number).product}")
                else:
                    why = (f"the book has {rows_total} row(s), none for this contract"
                           f"{f' ({unparseable} without a readable instrument id)' if unparseable else ''}")
                legs_here = sorted(l.leg_number for l in open_legs if l.contract and l.contract.instrument_id == iid)
                msg = (f"Leg(s) {', '.join(map(str, legs_here))}: {leg.contract.symbol} is not listed in the broker's "
                       f"position book ({where}): {why}; leg(s) left open, check the broker terminal")
                if absent_warned.get(iid) != why:
                    absent_warned[iid] = why
                    self._event(msg, "warn")
                else:
                    logger.debug(f"[RUN {self.id}] {msg} (unchanged)")
                continue
            absent_warned.pop(iid, None)                    # listed again: a later absence is reported afresh
            have = net[iid]
            # the broker nets the whole ACCOUNT: add what every other deployment on this account
            # holds in the same contract, else their offsetting legs read as "ours was closed"
            product = self._ls(leg.leg_number).product
            others = 0.0
            for r in getattr(self.engine, "runners", {}).values():
                if r is self or not r.active or r.dep.get("broker_account_id") != acct or r.mode != "live":
                    continue
                others += sum(l.direction * l.qty for l in r.legs
                              if l.status == "open" and l.contract and l.contract.instrument_id == iid
                              and r._ls(l.leg_number).product == product)
            expect = others + sum(l.direction * l.qty for l in open_legs
                                  if l.contract.instrument_id == iid and self._ls(l.leg_number).product == product)
            if expect == 0 or (have * expect > 0 and abs(have) >= abs(expect)):
                if leg.reconcile_miss:                      # the book caught up: clear the alarm
                    leg.reconcile_miss, leg.error = 0, None
                    self._event(f"Leg {leg.leg_number}: broker now confirms the {leg.side} position in {leg.contract.symbol}")
                    self._persist_leg(leg)
                continue                                    # broker agrees with the account-wide picture
            if have * expect > 0:
                leg.reconcile_miss = 0
                self._event(f"Leg {leg.leg_number}: broker holds {abs(have):.0f} of the {abs(expect):.0f} units we expect in "
                            f"{leg.contract.symbol} ({where}) -- partial position, check the broker terminal", "warn")
                continue
            leg.reconcile_miss += 1
            if others or leg.reconcile_miss < 2:
                # one reading can be the book lagging a fill; and when another deployment holds the
                # same contract we cannot tell whose position is gone -- never close on that
                leg.error = (f"broker shows NO {leg.side} position in {leg.contract.symbol} ({where}, check {leg.reconcile_miss}; "
                             f"broker row: {raw_rows.get(iid)}; we expect {expect:+.0f}) -- "
                             f"{'shared with another deployment, ' if others else ''}leg left open, check the broker terminal")
                self._event(f"Leg {leg.leg_number}: {leg.error}", "error")
                self._persist_leg(leg)
                continue
            # the book LISTS the contract flat/opposite on two consecutive checks: it really was closed
            # elsewhere -- the closing trade is in the broker's order book with its REAL price
            trade = await self._closing_trade(leg)
            if trade is not None:
                leg.exit_price, leg.exit_ts = trade[0], trade[1]
                how = f"closed at the broker @ {leg.exit_price} (order {trade[2]})"
            else:
                leg.exit_price, leg.exit_ts = round(self.store.ltp(leg.key) or leg.entry_price, 2), now_ist()
                how = f"exit price not found in the order book -- LTP {leg.exit_price} used"
            leg.exit_reason, leg.error = "closed_at_broker", None
            leg.pnl = round((leg.exit_price - leg.entry_price) * leg.direction * leg.qty, 2)
            leg.status = "closed"
            self.realised += leg.pnl
            if leg.key in self._by_key and leg in self._by_key[leg.key]:
                self._by_key[leg.key].remove(leg)
            self._event(f"Leg {leg.leg_number}: broker shows NO {leg.side} position in {leg.contract.symbol} ({where}) -- "
                        f"{how}, PnL {leg.pnl:+.2f}; monitoring of this leg stopped, verify in the broker terminal", "error")
            self._persist_leg(leg)
            self.db.submit(store.set_realised_pnl, self.id, self.realised)

    async def _closing_trade(self, leg: LegState) -> tuple[float, datetime, str] | None:
        """The trade that closed `leg` outside the worker: the latest FILLED order in the
        same contract on the opposite side, after our entry, not tagged by this worker.
        -> (average price, fill time, order id) or None."""
        try:
            rows = await self.broker.order_book()
        except Exception as e:
            self._event(f"Leg {leg.leg_number}: order book unavailable to find the closing trade ({e})", "warn")
            return None
        want_side, iid, best = _flip(leg.side), leg.contract.instrument_id, None
        for r in rows or []:
            try:
                if int(r.get("ExchangeInstrumentID") or r.get("ExchangeInstrumentId")) != iid:
                    continue
            except (TypeError, ValueError):
                continue
            if str(r.get("OrderSide") or "").upper() != want_side or str(r.get("OrderStatus") or "") != "Filled":
                continue
            if str(r.get("OrderUniqueIdentifier") or "").startswith("D"):
                continue                                     # one of ours: already booked by its own leg
            ts = _xts_time(r.get("LastUpdateDateTime") or r.get("OrderGeneratedDateTime"))
            if leg.entry_ts and ts and ts < leg.entry_ts:
                continue
            price = _num(r.get("OrderAverageTradedPrice"))
            if price > 0 and (best is None or (ts or now_ist()) >= best[1]):
                best = (round(price, 2), ts or now_ist(), str(r.get("AppOrderID")))
        return best

    def _exit_problem(self, leg: LegState, message: str, level: str = "error", reason: str | None = None):
        """The first failure of an exit (or a failure with a NEW reason) is an event the
        user sees; identical repeats while retrying go to the log file only."""
        reason = reason if reason is not None else str(leg.error or "")
        if leg.exit_fails == 0 or reason != leg.last_exit_error:
            self._event(message, level)
        else:
            logger.warning(f"[RUN {self.id}] {message} (attempt {leg.exit_fails + 1}, same reason)")
        leg.last_exit_error = reason

    def _exit_failed(self, leg: LegState):
        """A rejected / unfilled exit leaves the leg open with its stop still
        breached, so the very next tick would send another order. Back off
        5 s, 10 s, 20 s ... capped at 60 s between automatic retries -- except
        for a broker connectivity fault ("exchange adapter is not connected"),
        which is retried every few seconds so the exit goes out the moment
        the link is back; a manual square-off is never blocked by this."""
        leg.exit_fails += 1
        transient = any(m in str(leg.error or "").lower() for m in TRANSIENT_BROKER_MARKERS)
        delay = EXIT_RETRY_TRANSIENT_SECS if transient \
            else min(EXIT_RETRY_BASE_SECS * 2 ** (leg.exit_fails - 1), EXIT_RETRY_MAX_SECS)
        leg.next_exit_try = time.time() + delay
        msg = f"Leg {leg.leg_number}: exit attempt {leg.exit_fails} failed -- next automatic retry in {delay}s"
        if leg.exit_fails == 1:
            self._event(msg, "warn")
        else:
            logger.warning(f"[RUN {self.id}] {msg}")

    def _warn_if_stale(self, leg: LegState, where: str):
        """Warn when the leg's LTP has not updated for STALE_LTP_SECS. One
        warning per leg per STALE_WARN_EVERY_SECS, so a dead feed does not
        flood the log. The index age is printed too: a quiet option with a
        ticking index is just an illiquid strike, both quiet = feed problem."""
        if leg.key is None or not is_trading_day(today_ist()) or not (MARKET_OPEN_SECS <= secs_now() <= MARKET_CLOSE_SECS):
            return
        age = self.store.age(leg.key)
        if age <= self.STALE_LTP_SECS:
            return
        warned = self.__dict__.setdefault("_stale_warned", {})
        now = time.time()
        if now - warned.get(leg.key, 0) < self.STALE_WARN_EVERY_SECS:
            return
        warned[leg.key] = now
        index_age = self.store.age(self.engine.index_key) if self.engine.index_key else float("inf")
        symbol = getattr(leg.contract, "symbol", leg.key)
        # log only -- never an event for the frontend (a quiet strike is normal; the index age tells a dead feed apart)
        logger.warning(f"[RUN {self.id}] Leg {leg.leg_number}: LTP {self.store.ltp(leg.key)} of {symbol} is {age:.0f}s old "
                       f"and not updated ({where}); SENSEX tick is {index_age:.0f}s old")
        if where == "monitoring" and index_age <= self.STALE_LTP_SECS and secs_now() >= MARKET_OPEN_SECS + self.STALE_LTP_SECS:
            self._check_broker_quote(leg, where, every=self.QUOTE_CHECK_EVERY_SECS)

    QUOTE_CHECK_GAP_SECS = constant.QUOTE_CHECK_GAP_SECS
    QUOTE_CHECK_EVERY_SECS = constant.QUOTE_CHECK_EVERY_SECS
    _quote_checks: set = set()                # detached log-only tasks: they must outlive a runner that finishes
    _quote_check_turn = asyncio.Lock()
    _quote_checked: dict = {}                 # contract -> time of its last monitoring check, shared by every runner

    def _check_broker_quote(self, leg: LegState, where: str, every: float = 0):
        """Log only -- no event, no effect on any price or order: the quote we hold next to the
        broker's REST quote of the same contract, to tell a strike nobody traded (both old) from
        ticks that never reached us (the broker's quote is newer)."""
        if leg.key is None or not hasattr(self.feed, "peek"):
            return
        if every:
            if time.time() - DeploymentRunner._quote_checked.get(leg.key, 0) < every:
                return
            DeploymentRunner._quote_checked[leg.key] = time.time()
        ltp, bid, ask = self.store.quote(leg.key)
        head = (f"[RUN {self.id}] Leg {leg.leg_number}: quote check ({where}) {getattr(leg.contract, 'symbol', leg.key)} "
                f"-- stored LTP {ltp} bid {bid} ask {ask}, {self.store.age(leg.key):.0f}s old")
        asked = time.time()

        async def fetch():
            async with DeploymentRunner._quote_check_turn:
                try:
                    q = await asyncio.wait_for(self.feed.peek(leg.key), 10)
                    logger.warning(f"{head}; broker quote {time.time() - asked:.1f}s later: {q}")
                except Exception as e:
                    logger.warning(f"{head}; broker quote failed: {e.__class__.__name__}: {e}")
                await asyncio.sleep(self.QUOTE_CHECK_GAP_SECS)

        t = asyncio.get_running_loop().create_task(fetch())
        self._quote_checks.add(t)
        t.add_done_callback(self._quote_checks.discard)

    def _spawn(self, coro):
        t = asyncio.get_running_loop().create_task(coro)
        self._pending_tasks.add(t)
        t.add_done_callback(self._spawn_done)
        return t

    def _spawn_done(self, t: asyncio.Task):
        self._pending_tasks.discard(t)
        if not t.cancelled() and t.exception() is not None:      # a background task must never fail silently
            logger.error(f"[RUN {self.id}] background task failed: {t.exception()!r}", exc_info=t.exception())

    def _set_status(self, status: str, reason: str | None):
        self.status, self.status_reason = status, reason
        self.updated = time.time()
        self.db.submit(store.update_deployment_status, self.id, status, reason)
        self.engine.notify(self)

    def _finish(self, status: str, reason: str | None):
        # a square-off that left a position at the broker is not "squared off"
        stuck = [l.leg_number for l in self.legs if l.status in ("open", "exiting")]
        if status == "squared_off" and stuck:
            status, reason = "error", f"{reason}: leg(s) {', '.join(map(str, stuck))} still open at the {self.venue}"
        self.halted = False
        self._disarm()
        self._set_status(status, reason)
        self.db.submit(store.set_realised_pnl, self.id, self.realised)
        if today_ist() < self.exit_date:                 # finished early: the exit date is the day it ended
            self.exit_date = today_ist()
            self.db.submit(store.update_deployment_dates, self.id, self.trade_date, self.exit_date)
        self._event(f"Deployment {status} ({reason}); realised PnL {self.realised:+.2f}")

    def _event(self, message: str, level: str = "info"):
        log = {"info": logger.info, "warn": logger.warning, "error": logger.error}.get(level, logger.info)
        log(f"[RUN {self.id}] {message}")
        if level == "error":
            self.last_error = message
        self.updated = time.time()
        self.db.submit(store.log_event, self.id, message, level)
        self.engine.notify(self)

    def _leg_row(self, leg: LegState) -> dict:
        c = leg.contract
        return {
            "deployment_id": self.id, "leg_number": leg.leg_number, "attempt": leg.attempt,
            "exchange_segment": "BSEFO", "instrument_id": getattr(c, "instrument_id", None),
            "symbol": getattr(c, "symbol", None), "expiry": getattr(c, "expiry", None),
            "strike": getattr(c, "strike", None), "option_type": leg.option_type, "side": leg.side,
            "quantity": leg.qty, "lots": leg.lots, "status": leg.status, "entry_mode": leg.entry_mode,
        }

    def _persist_leg(self, leg: LegState):
        if leg.live_leg_id is None:
            self.db.submit(_insert_leg_and_ignore, self._leg_row(leg))
            return
        self.db.submit(store.update_leg, leg.live_leg_id, status=leg.status, entry_order_id=leg.entry_order_id,
                       entry_price=leg.entry_price, entry_time=to_naive_ist(leg.entry_ts),
                       underlying_at_entry=leg.spot_at_entry, stoploss_price=leg.sl, target_price=leg.tgt,
                       exit_order_id=leg.exit_order_id, exit_price=leg.exit_price, exit_time=to_naive_ist(leg.exit_ts),
                       exit_reason=leg.exit_reason, pnl=leg.pnl if leg.status in ("closed", "manual") else None,
                       error=leg.error, quantity=leg.qty, sl_order_id=leg.sl_order_id, ref_price=leg.ref_price)

    async def _release_subscriptions(self):
        keys = [k for k in self._subscribed if k != self.engine.index_key]
        if keys:
            try:
                await self.feed.unsubscribe(keys)
            except Exception:
                pass
        self._subscribed.clear()


def _insert_leg_and_ignore(row: dict):
    store.insert_leg(row)


def _num(v) -> float:
    try:
        return float(str(v).replace(",", "")) if v not in (None, "", "NaN") else 0.0
    except (TypeError, ValueError):
        return 0.0


def _position_book_net(positions, products: set[str]):
    """Net units per instrument from the broker's position book, for the legs'
    products. -> (net, raw_rows, rows_total, other_products, unparseable).
    A dealer/Pro book carries a ParentLevel row whose quantities can be zero
    while the real numbers sit in its childPositions: the parent's own
    OpenBuy/OpenSell/Quantity are used when any is non-zero, else the children
    are summed (never both, so nothing is counted twice). Rows the legs cannot
    match are remembered by reason so an absence can name its cause."""
    net: dict[int, float] = {}
    raw_rows: dict[int, str] = {}
    other_products: dict[int, set[str]] = {}
    rows_total = unparseable = 0

    def units(p: dict) -> float:
        buy, sell = _num(p.get("OpenBuyQuantity")), _num(p.get("OpenSellQuantity"))
        return (buy - sell) if (buy or sell) else _num(p.get("Quantity"))

    for p in positions or []:
        rows_total += 1
        try:
            # Symphony's reference spells it ExchangeInstrumentId; the V2 sockets ExchangeInstrumentID
            iid = int(p.get("ExchangeInstrumentID") or p.get("ExchangeInstrumentId"))
        except (TypeError, ValueError):
            unparseable += 1
            continue
        product = str(p.get("ProductType") or "").upper()
        if product not in products:
            other_products.setdefault(iid, set()).add(product or "?")
            continue
        qty = units(p)
        children = p.get("childPositions") or []
        if not qty and children:
            qty = sum(units(c) for c in children if isinstance(c, dict))
        net[iid] = net.get(iid, 0.0) + qty
        raw_rows[iid] = (f"OpenBuy {p.get('OpenBuyQuantity')} OpenSell {p.get('OpenSellQuantity')} "
                         f"Quantity {p.get('Quantity')} {p.get('ProductType')}"
                         f"{f' children {len(children)}' if children else ''} updated {p.get('LastUpdateDateTime') or '?'}")
    return net, raw_rows, rows_total, other_products, unparseable


def _xts_time(raw) -> datetime | None:
    """XTS order rows carry IST wall-clock strings in a few layouts. V2 (change
    log 1.160-1.162) is "%d-%m-%Y %H:%M:%S.%f" on every REST book and socket
    event, tried first; the older layouts stay for rows written before it."""
    if not raw:
        return None
    s = str(raw).strip()
    for fmt in ("%d-%m-%Y %H:%M:%S.%f", "%d-%m-%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f",
                "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(s[:26], fmt).replace(tzinfo=IST)
        except ValueError:
            continue
    return None


def _flip(side: str) -> str:
    return "SELL" if side == "BUY" else "BUY"


def _order_failure(what: str, e: XTSError) -> str:
    """Wording that tells a broker REJECTION from a request that never reached it."""
    if isinstance(e, XTSTransportError):
        if e.kind == "SessionLost":
            return f"{what} order not sent -- {SESSION_LOST_ERROR}"
        if e.phase == "connect":
            return f"{what} order not sent -- could not reach the broker ({e.kind})"
        return f"{what} order status unknown -- no reply from the broker ({e.kind}) and not in the order book"
    return f"{what} order rejected by broker -- {e}"


def _order_outcome(upd) -> str:
    """'not filled' for a timeout, else the broker's terminal status and its reason."""
    if upd is None or upd.status == "Filled":
        return "not filled"
    return f"{upd.status.lower()} by broker -- {upd.reason or 'no reason given'}"


def positional_cycle(master, strategy: dict, exit_secs: int, entry_date: date | None = None,
                     exit_date: date | None = None) -> tuple[date, date, date] | None:
    """(expiry, entry_date, exit_date) of the first expiry cycle still ahead:
    entry/exit = `positional_entry_day` / `positional_exit_day` calendar weekdays
    before expiry (holidays held through), or the dates chosen at activation
    (exit capped at that expiry). An entry day already past means enter today."""
    expire_on = str(strategy.get("positional_expire_on") or "weekly").lower()
    entry_day = int(strategy.get("positional_entry_day") or 0)
    exit_day = int(strategy.get("positional_exit_day") or 0)
    if expire_on == "monthly":
        monthly = {}
        for e in master.expiries:
            monthly[(e.year, e.month)] = e
        candidates = [e for _, e in sorted(monthly.items())]
    else:
        candidates = list(master.expiries)
    today = today_ist()
    for expiry in candidates:
        xd = exit_date or weekdays_before_expiry(expiry, exit_day)
        if xd > expiry:
            continue
        ed = entry_date or max(weekdays_before_expiry(expiry, entry_day), today)
        if xd < today or ed > xd:
            continue
        if xd == today and secs_now() >= exit_secs:
            continue
        return expiry, ed, xd
    return None


def _day(ts: datetime | None) -> str | None:
    return ts.strftime("%Y-%m-%d") if ts else None


def _clock(ts: datetime | None) -> str | None:
    return ts.strftime("%H:%M:%S") if ts else None


def _as_date(v) -> date:
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    return date.fromisoformat(str(v)[:10])
