from src.core.modules import pd, np, datetime, date, timedelta
from src.core import constant
from src.core.constant import REENTRY_MODES, OVERALL_REENTRY_MODES, QUANTITY, COST_BUFFER_PCT
from src.core.logger import get_logger, OncePerRunFilter
from src.services.backtesting.report_builder import BacktestReportBuilder
from enum import Enum

logger = get_logger(__name__)
_once_per_run = OncePerRunFilter()
logger.addFilter(_once_per_run)

def _sanitize(obj):
    """Recursively replaces NaN/NaT/np.nan floats with None and formats
    every datetime as a plain string so the result is always
    JSON-serializable, with no ISO 'T' or timezone suffix in the response:
      datetimes  -> 'YYYY-MM-DD HH:MM:SS'  (IST wall-clock)
      dates and midnight-only datetimes (expiration_date) -> 'YYYY-MM-DD'
    """
    if isinstance(obj, dict):
        return {k: _sanitize(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_sanitize(v) for v in obj]
    if isinstance(obj, float) and np.isnan(obj):
        return None
    if isinstance(obj, np.floating):
        return None if np.isnan(obj) else float(obj)
    if isinstance(obj, np.integer):
        return int(obj)
    if isinstance(obj, (pd.Timestamp, datetime)):
        if pd.isna(obj):
            return None
        if obj.tzinfo is not None:
            # tz-aware timestamps hold IST wall-clock -- drop the tz, keep the clock
            obj = obj.tz_localize(None) if isinstance(obj, pd.Timestamp) else obj.replace(tzinfo=None)
        if obj.hour == 0 and obj.minute == 0 and obj.second == 0:
            return obj.strftime("%Y-%m-%d")
        return obj.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(obj, date):
        return obj.isoformat()
    return obj
    

def _secs(t) -> int:
    return t.hour * 3600 + t.minute * 60 + t.second


_EXTENDED_FROM = np.datetime64(constant.MARKET_CLOSE_EXTENDED_FROM)


def _session_close(day) -> int:
    """Close of ONE trading day in seconds since midnight: 15:30 before
    MARKET_CLOSE_EXTENDED_FROM, 15:40 from that session on."""
    return constant.MARKET_CLOSE_SECS if np.datetime64(day) >= _EXTENDED_FROM else constant.MARKET_CLOSE_SECS_BEFORE


def _session_close_of(dates: np.ndarray) -> np.ndarray:
    """Per-row close for a datetime64 trade_date array (vectorized _session_close)."""
    return np.where(dates >= _EXTENDED_FROM, constant.MARKET_CLOSE_SECS, constant.MARKET_CLOSE_SECS_BEFORE)


def _parse_hms(raw) -> int:
    return _secs(datetime.strptime(str(raw), "%H:%M:%S"))


def _hms(secs) -> str:
    """'HH:MM:SS' for log messages."""
    secs = int(secs)
    return f"{secs // 3600:02d}:{(secs % 3600) // 60:02d}:{secs % 60:02d}"


class BacktestEngine:
    # Sensex session is 09:15-15:30 IST. Bars are labeled by their
    # COMPLETION minute (the 09:15:00-09:15:59 candle is stamped 09:16:00),
    # so labels run 09:16:00-15:30:00. BTST Day-1 monitoring runs until the
    # close; Day-2 carryover handling starts from the SECOND candle of the day
    # (label 09:17 = 09:16:00-09:16:59, AlgoTest's "9:16"): the opening candle's
    # prints are never judged (decided 2026-11-01).
    _DEFAULT_DAY2_MARKET_OPEN = "09:17:00"

    # How old a last traded price may be and still be matched by the
    # premium-based strike criteria. See _recently_priced.
    PREMIUM_MAX_PRICE_AGE_MINUTES = 15

    PREMIUM_MATCH_TOLERANCE = constant.PREMIUM_MATCH_TOLERANCE
    PREMIUM_MATCH_WAIT_MINUTES = 60

    # Sensex options quote in 5-paisa ticks.
    TICK_SIZE = 0.05

    # Strike ladder interval used when the chain is too thin to infer one.
    _FALLBACK_STRIKE_STEP = 100

    def __init__(self, df: pd.DataFrame, request: dict):
        _once_per_run.reset()
        # Shallow: the engine only replaces datetime_utc and appends
        # trade_date / trade_time (see prepare_dataframe), and pandas'
        # copy-on-write gives those writes their own storage without
        # duplicating any column the caller still holds. A deep copy here
        # cost a second full frame per run -- ~4 GB on a 3-year load, paid
        # again in every portfolio worker.
        self.df = df.copy(deep=False)
        self.strategy = request["strategy"]
        self.legs = request["legs"]
        self.trade_results = []

        self.strategy_type = self.strategy.get("strategy_type", "intraday").lower()
        self.is_positional = self.strategy_type == "positional"
        self._is_multiday = self.strategy_type == "btst" or self.is_positional

        if self.strategy_type == "btst":
            self.held_from_previous_day = {}  # Positions held overnight

        self.entry_time = self._parse_entry_time()
        self.exit_time = self._parse_exit_time()

        # BTST/positional exit on a LATER day, so their exit_time may be
        # earlier in the clock than entry_time. For INTRADAY that's a
        # contradiction -- fail loudly instead of silently producing zero
        # trades.
        if not self._is_multiday and self.exit_time <= self.entry_time:
            raise ValueError(
                f"INTRADAY strategy: exit_time ({_hms(self.exit_time)}) must be after "
                f"entry_time ({_hms(self.entry_time)})."
            )

        self.is_delay_restart = bool(self.strategy.get("is_delay_restart"))
        if self._is_multiday:
            # Day-1 close is PER DAY (15:30 before MARKET_CLOSE_EXTENDED_FROM, 15:40 from it):
            # _set_day_close(trade_date) refreshes it before each BTST day / positional cycle.
            # Until then it holds the later close, which also serves as the no-op cutoff for
            # the already session-masked positional monitor frame.
            self.day1_market_close = constant.MARKET_CLOSE_SECS
            self.day2_market_open = self._parse_day2_market_open()
            # Delay-restart: when enabled, carry-day monitoring of overnight
            # positions resumes at delay_restart_time instead of the second
            # candle. Like every other clock time in the engine it is a
            # completion label: 09:16 means the first candle judged is the
            # one completed at 09:16 (09:15:00-09:15:59). AlgoTest reads its
            # "9:16" as the candle STARTING at 09:16, i.e. our 09:17 -- a
            # user reproducing an AlgoTest setting enters one minute later.
            if self.is_delay_restart and self.strategy.get("delay_restart_time"):
                self.day2_market_open = _parse_hms(self.strategy["delay_restart_time"])

        # Entry-day scans (momentum / range-breakout fills, cost re-entries)
        # must run to the Day-1 session close for BTST/positional: there
        # exit_time is a later day's cutoff and can be earlier in the clock
        # than entry_time, which would make a `trade_time <= exit_time` scan
        # permanently empty.
        self.entry_day_cutoff = self.day1_market_close if self._is_multiday else self.exit_time

        # AlgoTest "Stop Monitoring After" (is_stop_monitoring + stop_monitoring_time T)
        self.stop_monitoring_secs = None
        if self.strategy.get("is_stop_monitoring") and self.strategy.get("stop_monitoring_time"):
            self.stop_monitoring_secs = _parse_hms(self.strategy["stop_monitoring_time"])
            if self.stop_monitoring_secs <= self.entry_time:
                raise ValueError(
                    f"stop_monitoring_time ({_hms(self.stop_monitoring_secs)}) must be after "
                    f"entry_time ({_hms(self.entry_time)})."
                )
            if not self._is_multiday and self.stop_monitoring_secs >= self.exit_time:
                logger.warning(
                    f"stop_monitoring_time {_hms(self.stop_monitoring_secs)} is not before exit_time "
                    f"{_hms(self.exit_time)} -- it has no effect on an intraday strategy."
                )

        # Precompute leg metadata
        self.legs_meta = self._prepare_legs_meta()
        self._lot_size_by_leg = {
            leg["leg_number"]: self._effective_leg_meta(leg).get("lot_size", 1) for leg in self.legs_meta
        }

        # Runtime caches
        self._range_cache = {}
        self._ticker_series_cache = {}
        self._underlying_series_cache = None
        self._snapshot_cache = {}  # snapshot minute -> as-of chain, per trading day
        self._trail_skip_warned = set()  # leg numbers already warned about ignored trailing
        self._next_trade_date = {}       # trading date -> the next one
        self._reentry_frame_cache = {}   # date -> day rows + next day up to exit_time
        self._next_day = None            # (date, frame) of the day after the one being processed
        self._day_expiry_map = {}  # expiry_type label -> expiry date, rebuilt per trading day
        self._snapshot_day_df = None     # frame the current chain snapshot was built from
        self._strike_miss_status = "STRIKE_NOT_FOUND"  # why select_strike last returned None
        self._current_cycle = None       # active positional expiry cycle
        self._prev_trade_date = {}       # trading date -> the previous one (premium diff)
        self._premium_diff_cache = {}    # (date, strike, expiry) -> straddle values
        self._day_candle_cache = {}      # trading date -> (Sensex open, Sensex close)


    def _parse_entry_time(self) -> int:
        """Strategy-level entry time + entry_delay, computed once, as
        seconds since midnight. All legs enter simultaneously at this time."""
        entry_dt = datetime.strptime(self.strategy["entry_time"], "%H:%M:%S")
        entry_dt += timedelta(minutes=self.strategy.get("entry_delay", 0) or 0)
        return _secs(entry_dt)


    def _parse_exit_time(self) -> int:
        """Strategy-level squareoff/exit time + exit_delay, computed once,
        as seconds since midnight. For BTST, this is the Day-2 cutoff. For
        INTRADAY, same-day exit cutoff."""
        exit_dt = datetime.strptime(self.strategy["exit_time"], "%H:%M:%S")
        exit_dt += timedelta(minutes=self.strategy.get("exit_delay", 0) or 0)
        return _secs(exit_dt)


    def _set_day_close(self, day) -> None:
        """BTST / positional: point the day-1 close and the entry-day scan
        cutoff at THIS day's session close (15:30 or 15:40, see _session_close)
        so SL/target, momentum, range-breakout and entry scans run to the
        real last candle of the entry day."""
        if self._is_multiday:
            self.day1_market_close = _session_close(day)
            self.entry_day_cutoff = self.day1_market_close


    def _monitor_until(self, cutoff: int) -> int:
        """Last clock second a day's SL/target/entry scan may look at: the
        given cutoff, or stop_monitoring_time when that comes first. On a
        multi-day frame the clock test clips every day at the same time."""
        stop = self.stop_monitoring_secs
        return cutoff if stop is None or stop >= cutoff else stop


    def _monitored(self, series: pd.DataFrame) -> pd.DataFrame:
        """The bars a scan may judge -- a leg's SL/target/trailing, or a
        pending momentum / at-cost / range-breach fill: all of them, or only
        those up to stop_monitoring_time of each day. On a multi-day series
        the clock test drops the tail of every day, so a wait pending at T
        simply resumes on the next day's first monitored bar."""
        if self.stop_monitoring_secs is None or series.empty:
            return series
        return series.loc[series["trade_time"].to_numpy() <= self.stop_monitoring_secs]


    def _parse_day2_market_open(self) -> int:
        return _parse_hms(self._DEFAULT_DAY2_MARKET_OPEN)


    def _prepare_legs_meta(self) -> list[dict]:
        """Attach precomputed, engine-ready fields (mapped option_type,
        normalized expiry_type) to each leg so execute_leg doesn't re-derive
        them every trading day. The expiry_type label is resolved to a
        concrete expiry date per trading day in _build_day_expiry_map."""
        legs_meta = []
        for index, leg in enumerate(self.legs, start=1):
            meta = dict(leg)
            meta["leg_number"] = index
            meta["expiry_type"] = self._normalize_expiry_type(leg)
            meta["option_type"] = self._map_option_type(leg)
            if leg.get("is_range_breakout"):
                meta["_range_end_parsed"] = _parse_hms(leg.get("range_end_time"))
            if leg.get("is_premium_diff"):
                mode = str(leg.get("premium_diff_mode") or "").strip().lower()
                operator = str(leg.get("premium_diff_operator") or "").strip()
                if mode not in ("open", "close") or operator not in (">=", "<="):
                    raise ValueError(
                        f"Leg {index}: premium_diff_mode must be 'open'/'close' and "
                        f"premium_diff_operator '>='/'<=' (got {mode!r}, {operator!r})."
                    )
                meta["premium_diff_mode"] = mode
                meta["premium_diff_operator"] = operator
            if leg.get("is_prev_day_candle"):
                colour = str(leg.get("prev_day_candle") or "").strip().lower()
                if colour not in ("green", "red"):
                    raise ValueError(f"Leg {index}: prev_day_candle must be 'green' or 'red' (got {colour!r}).")
                meta["_prev_day_candle"] = colour

            sequential_leg_config = leg.get("sequential_leg")
            if sequential_leg_config:
                meta["_sequential_leg_meta"] = self._prepare_nested_leg_meta(meta, sequential_leg_config)

            legs_meta.append(meta)
        return legs_meta


    def _prepare_nested_leg_meta(self, parent_leg_meta: dict, leg_config: dict) -> dict:
        meta = dict(leg_config)
        meta["leg_number"] = parent_leg_meta["leg_number"]
        meta["expiry_type"] = self._normalize_expiry_type(leg_config)
        meta["option_type"] = self._map_option_type(leg_config)
        if leg_config.get("is_range_breakout"):
            meta["_range_end_parsed"] = _parse_hms(leg_config.get("range_end_time"))
        return meta


    def _effective_leg_meta(self, leg_meta: dict) -> dict:
        return leg_meta.get("_sequential_leg_meta") or leg_meta


    VALID_EXPIRY_TYPES = ("weekly", "next_weekly", "monthly", "next_monthly")

    @staticmethod
    def _map_option_type(leg: dict) -> str:
        raw = str(leg.get("option_type", "")).strip().lower()
        if raw in ("call", "ce", "c"):
            return "CE"
        if raw in ("put", "pe", "p"):
            return "PE"
        raise ValueError(f"Unknown option_type {leg.get('option_type')!r} (expected call/put).")


    def _normalize_expiry_type(self, leg: dict) -> str:
        """'weekly' / 'next weekly' / 'monthly' / 'next monthly' (case and
        space insensitive) -> canonical label used by _build_day_expiry_map."""
        raw = str(leg.get("expiry_type", "weekly")).strip().lower().replace(" ", "_")
        if raw not in self.VALID_EXPIRY_TYPES:
            raise ValueError(
                f"Unknown expiry_type {leg.get('expiry_type')!r} "
                f"(expected one of: {', '.join(self.VALID_EXPIRY_TYPES)})."
            )
        return raw


    def _build_expiry_calendar(self):
        """Month -> last known expiry of that month, built ONCE from every
        expiry observed across the whole loaded date range."""
        self._monthly_expiry_by_month = {}
        for expiry in sorted(pd.to_datetime(pd.unique(self.df["expiration_date"]))):
            self._monthly_expiry_by_month[(expiry.year, expiry.month)] = expiry


    def _build_day_expiry_map(self, trade_date, day_df: pd.DataFrame) -> dict:
        """Resolves the expiry_type labels to concrete expiry dates for ONE
        trading day:
          weekly       -> nearest expiry in that day's chain (today itself
                          on expiry day)
          next_weekly  -> second-nearest expiry in that day's chain
          monthly      -> last expiry of the current month (rolls to the
                          next month once it has passed), from the
                          range-wide calendar
          next_monthly -> last expiry of the following month
        BTST holds overnight, so same-day expiries are excluded there.
        A label missing from the map -- or a resolved contract not listed in
        that day's chain -- makes the leg report NO_CHAIN_DATA."""
        min_date = pd.Timestamp(trade_date)
        if self.strategy_type == "btst":
            min_date += pd.Timedelta(days=1)

        mapping = {}

        day_expiries = sorted(
            expiry for expiry in pd.to_datetime(pd.unique(day_df["expiration_date"]))
            if expiry >= min_date
        )
        if day_expiries:
            mapping["weekly"] = day_expiries[0]
            if len(day_expiries) > 1:
                mapping["next_weekly"] = day_expiries[1]

        monthlies = [
            last_expiry
            for _, last_expiry in sorted(self._monthly_expiry_by_month.items())
            if last_expiry >= min_date
        ]
        if monthlies:
            mapping["monthly"] = monthlies[0]
            if len(monthlies) > 1:
                mapping["next_monthly"] = monthlies[1]
        return mapping


    def _resolve_leg_expiry(self, leg_meta: dict):
        """The concrete expiry date this leg trades on the current day, or
        None when the label can't be resolved that day (e.g. 'next monthly'
        past the end of the loaded range, or nothing left to trade after
        BTST excludes same-day expiries)."""
        return self._day_expiry_map.get(leg_meta["expiry_type"])


    def _filter_leg_chain(self, chain_snapshot: pd.DataFrame, leg_meta: dict) -> pd.DataFrame:
        """All strikes of the leg's option type on the leg's resolved expiry
        for the current day. Empty result -> caller treats it as no chain
        (either the expiry label didn't resolve, or nothing on that expiry
        has traded at all yet today -- the snapshot carries every contract's
        last trade forward, so a merely quiet contract is still present)."""
        expiry = self._resolve_leg_expiry(leg_meta)
        if expiry is None:
            return chain_snapshot.iloc[0:0]
        if isinstance(expiry, tuple):
            # positional cycle: the real expiry plus stale labels a
            # rescheduled series traded under earlier in its life
            expiry_match = chain_snapshot["expiration_date"].isin(expiry)
        else:
            expiry_match = chain_snapshot["expiration_date"] == expiry
        return chain_snapshot[
            (chain_snapshot["option_type"] == leg_meta["option_type"]) & expiry_match
        ]


    def _get_leg_meta_by_number(self, leg_number: int) -> dict:
        """BTST helper: retrieve leg metadata by leg_number."""
        for meta in self.legs_meta:
            if meta["leg_number"] == leg_number:
                return self._effective_leg_meta(meta)
        return None 


    def run(self):
        self.prepare_dataframe()
        self._build_expiry_calendar()
        if self.is_positional:
            self.process_positional()
        else:
            self.process_days()
        self._dedupe_carryover_legs()
        if self.strategy_type == "btst":
            self._flush_unclosed_final_holds()
            self._regroup_btst_by_entry_date()
        repeats = _once_per_run.repeats()
        logger.info("Backtest Completed." + (f" {repeats} repeated message(s) not printed." if repeats else ""))
        return _sanitize({
            "trade_results": self.trade_results,
            **BacktestReportBuilder(
                self.trade_results,
                period=(self.strategy.get("start_date"), self.strategy.get("end_date")),
            ).build(),
        })
 

    @staticmethod
    def derive_day_columns(df: pd.DataFrame) -> pd.DataFrame:
        if "trade_date" not in df.columns or "trade_time" not in df.columns:
            stamps = pd.to_datetime(df["datetime_utc"], utc=True)
            df["datetime_utc"] = stamps
            wall = stamps.dt.tz_localize(None)
            df["trade_date"] = wall.dt.normalize()
            df["trade_time"] = (wall.dt.hour * 3600 + wall.dt.minute * 60 + wall.dt.second).astype("int32")
        for col in ("ticker", "option_type", "moneyness", "underlying"):
            if col in df.columns and df[col].dtype == object:
                df[col] = df[col].astype("category")
        return df


    def prepare_dataframe(self):
        self.derive_day_columns(self.df)


    def _trading_dates(self) -> list:
        """Sorted python dates of every trading day in the frame."""
        return sorted(pd.DatetimeIndex(self.df["trade_date"].unique()).date)


    @staticmethod
    def _as_day(group):
        """groupby('trade_date') hands out (Timestamp, frame); the engine
        keys its days, results and lookups by python date."""
        return None if group is None else (group[0].date(), group[1])


    def process_days(self):
        grouped = self.df.groupby("trade_date", sort=False)
        self._last_trade_date = self.df["trade_date"].max().date()
        # date -> the trading day after it, so a pending BTST re-entry can be
        # searched into the next session (see _reentry_search_frame).
        ordered_dates = self._trading_dates()
        self._next_trade_date = dict(zip(ordered_dates, ordered_dates[1:]))
        total_days = len(grouped)
        logger.info(f"Total Trading Days: {total_days}")
        # Iterate one day AHEAD: the frame the groupby hands out for day N+1
        # is parked in _next_day so a BTST re-entry pending at the close of
        # day N can search into it (see _reentry_search_frame) without
        # touching self.df again. Costs one extra day-sized frame, ~1 ms per
        # day, and nothing that grows with the years loaded.
        days = iter(grouped)
        current = self._as_day(next(days, None))
        try:
            while current is not None:
                upcoming = self._as_day(next(days, None))
                self._next_day = upcoming
                trade_date, day_df = current
                self._day_expiry_map = self._build_day_expiry_map(trade_date, day_df)
                self._snapshot_cache = {}
                self._reentry_frame_cache = {}
                self._set_day_close(trade_date)
                if self.strategy_type == "btst":
                    self.process_day_btst(trade_date, day_df)
                else:
                    self.process_day_intraday(trade_date, day_df)
                current = upcoming
        finally:
            self._next_day = None


    def _dedupe_carryover_legs(self):
        """A leg held overnight is appended to the block of the day it was
        opened AND to the block of the day it was closed (the same dict).
        Keep only the later appearance -- the one recorded where it actually
        closed. Walking the blocks newest-first and remembering object ids
        catches every such duplicate, including a re-entry that filled and
        exited on Day 2 (its Day-1 appearance passes the same-day exemption
        below, which exists for tomorrow-range fills that are recorded ONLY
        in the Day-1 block)."""
        if self.strategy_type != "btst":
            return

        seen = set()
        for day_block in reversed(self.trade_results):
            block_date = day_block["trade_date"]
            kept_legs = []
            for leg in day_block["legs"]:
                if id(leg) in seen:
                    continue
                seen.add(id(leg))
                exit_dt = leg.get("exit_datetime")
                if exit_dt is not None:
                    exit_date = exit_dt.date() if hasattr(exit_dt, "date") else exit_dt
                    if exit_date != block_date:
                        entry_dt = leg.get("entry_datetime")
                        same_day_trade = (
                            entry_dt is not None and hasattr(entry_dt, "date")
                            and entry_dt.date() == exit_date
                        )
                        if not same_day_trade:
                            # This leg's true close is recorded in a LATER
                            # block -- drop this earlier, now-stale appearance.
                            # (A same-day Day-2 trade -- tomorrow-range entry --
                            # is recorded ONLY here, so it must be kept.)
                            continue
                kept_legs.append(leg)
            day_block["legs"] = kept_legs


    def _regroup_btst_by_entry_date(self):
        """BTST day blocks come out of the day loop keyed by the day a
        position CLOSES (Day 2). The API/report convention is the opposite:
        a trade belongs to the day it was ENTERED. Re-bucket every leg by
        its entry date; overall_exits stay on the day they actually fired.
        Also strips the internal _trade_date bookkeeping key."""
        legs_by_date = {}
        exits_by_date = {}
        for day_block in self.trade_results:
            for leg in day_block["legs"]:
                leg.pop("_trade_date", None)
                for key in ("_trade_key", "_trade_closed_pnl", "_trade_closed_entry_value"):
                    leg.pop(key, None)
                # A re-entry that filled on Day 2 carries the date of the trade
                # it continues; everything else is bucketed by its own entry.
                chain_date = leg.pop("_chain_date", None)
                entry_dt = leg.get("entry_datetime")
                bucket = chain_date or (
                    entry_dt.date() if entry_dt is not None else day_block["trade_date"]
                )
                legs_by_date.setdefault(bucket, []).append(leg)
            for overall_exit in day_block.get("overall_exits", []):
                exit_dt = overall_exit.get("exit_datetime")
                bucket = exit_dt.date() if exit_dt is not None else day_block["trade_date"]
                exits_by_date.setdefault(bucket, []).append(overall_exit)

        rebuilt = []
        for trade_date in sorted(set(legs_by_date) | set(exits_by_date)):
            legs = legs_by_date.get(trade_date, [])
            block = {
                "trade_date": trade_date,
                "legs": legs
            }
            if trade_date in exits_by_date:
                block["overall_exits"] = exits_by_date[trade_date]
            rebuilt.append(block)
        self.trade_results = rebuilt


    # POSITIONAL: one position per expiry cycle, entered N trading days
    # before the expiry and exited M trading days before it (0 = expiry day).
    def process_positional(self):
        expire_on = str(self.strategy.get("positional_expire_on") or "weekly").strip().lower()
        if expire_on not in ("weekly", "monthly"):
            raise ValueError(f"positional_expire_on must be 'weekly' or 'monthly', got {expire_on!r}.")
        entry_day = int(self.strategy.get("positional_entry_day", 0) or 0)
        exit_day = int(self.strategy.get("positional_exit_day", 0) or 0)
        if entry_day < exit_day:
            raise ValueError(
                f"positional_entry_day ({entry_day}) must be >= positional_exit_day "
                f"({exit_day}) -- both count trading days BEFORE expiry (0 = expiry day)."
            )
        if entry_day == exit_day and self.exit_time <= self.entry_time:
            raise ValueError(
                "positional entry and exit fall on the same day: exit_time must be after entry_time."
            )

        ordered_dates = self._trading_dates()
        date_pos = {d: i for i, d in enumerate(ordered_dates)}

        # An exchange reschedule relabels a series mid-life (Jan 2026: the
        # 15JAN contracts traded until Jan 12, then became 14JAN for a
        # holiday). The abandoned label is STALE: it must not form a cycle of
        # its own, and the real expiry's cycle must accept it as an alias --
        # both when picking the entry chain (still under the old label on
        # early days) and when following the position across the rename.
        presence = self.df.groupby("expiration_date")["trade_date"].agg(["min", "max"])
        first_seen = {pd.Timestamp(k): v.date() for k, v in presence["min"].items()}
        last_seen = {pd.Timestamp(k): v.date() for k, v in presence["max"].items()}
        all_labels = sorted(first_seen)
        last_loaded = ordered_dates[-1]
        aliases = {}   # real expiry label -> tuple of labels (real first)
        stale = set()
        for lbl in all_labels:
            if lbl.date() > last_loaded or last_seen[lbl] >= lbl.date():
                continue  # still alive at its own date, or beyond the range
            for other in all_labels:
                if other is lbl or other in stale:
                    continue
                if (abs((other - lbl).days) <= 7
                        and first_seen[other] > last_seen[lbl]):
                    stale.add(lbl)
                    aliases.setdefault(other, []).append(lbl)
                    logger.info(
                        f"POSITIONAL: expiry label {lbl.date()} was relabeled to "
                        f"{other.date()} mid-life (rescheduled expiry) -- treating as one series."
                    )
                    break

        if expire_on == "monthly":
            candidates = sorted(self._monthly_expiry_by_month.values())
        else:
            candidates = sorted(pd.to_datetime(pd.unique(self.df["expiration_date"])))
        cycles = []
        for expiry in candidates:
            if expiry in stale:
                continue
            pos = date_pos.get(expiry.date())
            if pos is None:          # expiry beyond the loaded range
                continue
            entry_date = self._weekdays_before_expiry(expiry.date(), entry_day, date_pos, ordered_dates)
            exit_date = self._weekdays_before_expiry(expiry.date(), exit_day, date_pos, ordered_dates)
            if entry_date is None or exit_date is None:
                continue             # not enough history before this expiry
            if entry_date > exit_date:
                logger.warning(
                    f"POSITIONAL: skipping {expiry.date()} cycle -- entry day "
                    f"({entry_date}) resolved after the exit day ({exit_date})."
                )
                continue
            labels = (expiry, *aliases.get(expiry, ()))
            cycles.append((labels, entry_date, exit_date, pos))

        logger.info(
            f"POSITIONAL ({expire_on}): {len(cycles)} expiry cycle(s), "
            f"entry T-{entry_day}, exit T-{exit_day}"
        )
        for labels, entry_date, exit_date, expiry_pos in cycles:
            self._process_positional_cycle(labels, entry_date, exit_date, ordered_dates, expiry_pos)


    @staticmethod
    def _weekdays_before_expiry(expiry_date, k, date_pos, ordered_dates):
        """The trading day 'k days before expiry', counted in CALENDAR
        weekdays (Mon-Fri). A holiday inside the window is sat through, not
        counted around: expiry Thu the 17th with k=4 enters the previous
        Friday even when Monday the 14th is closed -- the position simply
        holds across the holiday. A holiday needs no calendar source: it is
        a weekday with NO data (one parquet file exists per trading day),
        so 'not in date_pos' identifies it. Special weekend sessions never
        shift the count (Sat/Sun are skipped in the countdown). If the
        computed day itself is a holiday, the first trading day AFTER it is
        used. Returns None when the day falls before the loaded range."""
        d = expiry_date
        steps = k
        while steps > 0:
            d -= timedelta(days=1)
            if d.weekday() < 5:
                steps -= 1
        if d < ordered_dates[0]:
            return None
        while d <= expiry_date:
            if d in date_pos:
                return d
            d += timedelta(days=1)
        return None


    def _cycle_frame(self, start_date, end_date) -> pd.DataFrame:
        lo = self.df["datetime_utc"].searchsorted(pd.Timestamp(start_date, tz="UTC"), side="left")
        hi = self.df["datetime_utc"].searchsorted(
            pd.Timestamp(end_date, tz="UTC") + pd.Timedelta(days=1), side="left"
        )
        return self.df.iloc[lo:hi]


    def _cycle_contract_frame(self, option_type, strike, cycle) -> pd.DataFrame:
        """One CONTRACT's bars across the whole cycle, matched by strike +
        option type + the cycle's expiry labels rather than by ticker: a
        rescheduled series trades under a NEW ticker after the relabel
        (15JAN26 -> 14JAN26), and the position must follow it across the
        rename. Session-bounded (drops stray post-15:30 prints) and cached
        per cycle. option_type=None gives the per-minute underlying series
        (strike is ignored -- one spot series serves the whole cycle)."""
        key = (None, None) if option_type is None else (option_type, strike)
        cached = self._cycle_ticker_cache.get(key)
        if cached is not None:
            return cached
        frame = self._cycle_frame(cycle["entry_date"], cycle["exit_date"])
        if option_type is None:
            rows = frame.drop_duplicates(subset="datetime_utc", keep="first")
        else:
            rows = frame.loc[
                (frame["option_type"] == option_type)
                & (frame["strike"] == strike)
                & frame["expiration_date"].isin(cycle["expiry_labels"])
            ]
        # each cycle day ends at ITS OWN close (15:30 / 15:40)
        rows = rows.loc[rows["trade_time"].to_numpy() <= _session_close_of(rows["trade_date"].to_numpy())]
        rows = rows.sort_values("datetime_utc")
        self._cycle_ticker_cache[key] = rows
        return rows


    def _process_positional_cycle(self, expiry_labels, entry_date, exit_date, ordered_dates, expiry_pos):
        expiry = expiry_labels[0]  # the real settlement; the rest are stale aliases
        self._range_cache = {}
        self._ticker_series_cache = {}
        self._underlying_series_cache = None
        self._snapshot_cache = {}
        self._cycle_ticker_cache = {}
        self._set_day_close(entry_date)

        entry_frame = self._cycle_frame(entry_date, entry_date)
        if entry_frame.empty:
            return

        # Every leg trades THIS cycle's contract regardless of its own
        # expiry_type label -- positional_expire_on picked the series.
        self._day_expiry_map = {label: expiry_labels for label in self.VALID_EXPIRY_TYPES}
        entry_snapshot = self.find_entry_snapshot(entry_frame)
        if entry_snapshot is None or entry_snapshot.empty:
            logger.warning(f"[positional {expiry.date()}] no entry snapshot on {entry_date}")
            return

        cycle = {
            "expiry": expiry,
            "expiry_labels": expiry_labels,
            "entry_date": entry_date,
            "exit_date": exit_date,
            "ordered_dates": ordered_dates,
            "expiry_pos": expiry_pos,
        }
        self._current_cycle = cycle
        # The session-masked monitoring frame: handing THIS to the shared
        # intraday machinery (re-entries, momentum scans, chain snapshots,
        # overall SL/target) makes their datetime-based logic work across
        # the whole holding period unchanged.
        monitor_frame = self._positional_monitor_frame(cycle)
        cycle["monitor_frame"] = monitor_frame

        result = {"trade_date": entry_date, "legs": []}
        for leg_meta in self.legs_meta:
            leg_result = self.execute_leg(leg_meta, entry_snapshot, monitor_frame)
            if leg_result.get("status") == "ENTRY_DONE":
                effective_leg_meta = leg_result.pop("_effective_leg_meta", None) or leg_meta
                lot_size = effective_leg_meta.get("lot_size", 1)
                leg_result = self._evaluate_leg_exit_positional(effective_leg_meta, leg_result)
                leg_result["quantity_multiplier"] = QUANTITY * lot_size
                if leg_result.get("status") == "EXIT_DONE":
                    direction = 1 if effective_leg_meta["position_type"] == "BUY" else -1
                    leg_result["pnl"] = round(
                        (leg_result["exit_price"] - leg_result["entry_price"]) * QUANTITY * lot_size * direction, 2
                    )
                else:
                    leg_result["pnl"] = None
                leg_result["is_reentry"] = False
                leg_result["reentry_mode"] = None
                result["legs"].append(leg_result)

                # Per-leg re-entries after SL/target, exactly as intraday --
                # the masked frame lets fills land on any later cycle day.
                result["legs"].extend(
                    self._run_reentry_loop(effective_leg_meta, leg_result, monitor_frame, self.evaluate_leg_exit)
                )
            else:
                result["legs"].append(leg_result)

        # Overall SL/Target/Re-entry across all legs, as in intraday.
        result = self._apply_overall_risk_management(monitor_frame, result)

        self._current_cycle = None
        if result["legs"]:
            self.trade_results.append(result)


    def _positional_monitor_frame(self, cycle) -> pd.DataFrame:
        """Every bar of the cycle that falls inside the strategy's live
        window: entry day from entry_time to the close, carry days from the
        (delay-restart aware) monitor start to the close, the exit day from
        the monitor start to exit_time. One boolean pass per cycle."""
        frame = self._cycle_frame(cycle["entry_date"], cycle["exit_date"])
        dates = frame["trade_date"].to_numpy()
        times = frame["trade_time"].to_numpy()
        entry_date, exit_date = np.datetime64(cycle["entry_date"]), np.datetime64(cycle["exit_date"])
        in_session = times <= _session_close_of(dates)     # per-day close (15:30 / 15:40)
        if cycle["entry_date"] == cycle["exit_date"]:
            mask = (dates == entry_date) & (times >= self.entry_time) & (times <= self.exit_time)
        else:
            on_entry = (dates == entry_date) & (times >= self.entry_time) & in_session
            carry = (dates > entry_date) & (dates < exit_date) & (times >= self.day2_market_open) & in_session
            on_exit = (dates == exit_date) & (times >= self.day2_market_open) & (times <= self.exit_time)
            mask = on_entry | carry | on_exit
        return frame.loc[mask]


    def _resolve_range_breakout_fill_positional(self, leg_meta, strike_row, cycle, range_end_t):
        """Range window: entry snapshot minute -> range_end_day (trading days
        before expiry, 0 = expiry day) at range_end_time. Breach scan: after
        the window, until the cycle's exit-day cutoff. Prices follow the
        single-day implementation: per-minute closes of the instrument, or
        the spot for range_breakout_type='underlying' (fills are always
        option bars)."""
        raw_end_day = leg_meta.get("range_end_day")
        try:
            end_dte = int(raw_end_day)
        except (TypeError, ValueError):
            logger.warning(
                f"Leg {leg_meta['leg_number']}: positional range_end_day must be a number of "
                f"trading days before expiry (got {raw_end_day!r}) -- skipping leg"
            )
            return None

        end_idx = cycle["expiry_pos"] - end_dte
        if end_idx < 0 or end_idx >= len(cycle["ordered_dates"]):
            logger.warning(f"Leg {leg_meta['leg_number']}: range_end_day {end_dte} outside loaded range -- skipping leg")
            return None
        end_date = cycle["ordered_dates"][end_idx]
        if not (cycle["entry_date"] <= end_date <= cycle["exit_date"]):
            logger.warning(
                f"Leg {leg_meta['leg_number']}: range end {end_date} not within the cycle "
                f"[{cycle['entry_date']} .. {cycle['exit_date']}] -- skipping leg"
            )
            return None

        range_on = str(leg_meta.get("range_on")).strip().lower()
        if range_on not in ("high", "low"):
            logger.warning(f"Leg {leg_meta['leg_number']}: invalid range_on {leg_meta.get('range_on')!r} -- skipping leg")
            return None
        watch_high = range_on == "high"
        is_underlying = str(leg_meta.get("range_breakout_type")).strip().lower() == "underlying"

        range_start_dt = strike_row["datetime_utc"]
        range_end_dt = pd.Timestamp(end_date, tz="UTC") + pd.Timedelta(seconds=range_end_t)
        exit_cutoff_dt = pd.Timestamp(cycle["exit_date"], tz="UTC") + pd.Timedelta(seconds=self.exit_time)
        if range_end_dt <= range_start_dt:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: range end {range_end_dt} is not after the "
                f"entry snapshot {range_start_dt} -- skipping leg"
            )
            return None

        # The fill must be an option bar, so the contract's own series
        # drives the breach scan; the window reference is that same series
        # for 'instrument', or the cycle's per-minute spot for 'underlying'.
        # Both frames are time-sorted and cycle-cached, so the window and
        # the scan are plain searchsorted slices -- no boolean masks.
        rows = self._cycle_contract_frame(leg_meta["option_type"], strike_row["strike"], cycle)
        if rows.empty:
            return None
        win = self._cycle_contract_frame(None, None, cycle) if is_underlying else rows

        win_dts = win["datetime_utc"]
        w0 = win_dts.searchsorted(range_start_dt, side="left")
        w1 = win_dts.searchsorted(range_end_dt, side="right")
        if w0 >= w1:
            logger.warning(f"Leg {leg_meta['leg_number']}: no candles in the positional range window -- skipping leg")
            return None
        window_ref = (win["underlying_price"] if is_underlying else win["close"]).to_numpy()[w0:w1]
        trigger_price = float(window_ref.max() if watch_high else window_ref.min())

        scan_dts = rows["datetime_utc"]
        lo = scan_dts.searchsorted(range_end_dt, side="right")
        hi = scan_dts.searchsorted(exit_cutoff_dt, side="right")
        if lo >= hi:
            return None
        scan = self._monitored(rows.iloc[int(lo):int(hi)])
        if scan.empty:
            return None
        scan_ref = (scan["underlying_price"] if is_underlying else scan["close"]).to_numpy()
        hit = scan_ref >= trigger_price if watch_high else scan_ref <= trigger_price
        if not hit.any():
            return None
        return scan.iloc[int(hit.argmax())]


    def _evaluate_leg_exit_positional(self, leg_meta, leg_result, day_df=None):
        """Multi-day monitoring: entry day from the entry bar, every carry
        day from the (delay-restart aware) monitor start to the close, the
        exit day up to exit_time. One vectorized SL/target pass over the
        whole holding period; if nothing hits, square off on the exit day.
        (day_df is ignored -- the active cycle provides the window; the
        parameter keeps the shared evaluator interface for re-entry loops.)"""
        cycle = self._current_cycle
        rows = self._cycle_contract_frame(leg_result["option"], leg_result["strike"], cycle)
        entry_dt = leg_result["entry_datetime"]
        exit_date = cycle["exit_date"]
        entry_d64, exit_d64 = np.datetime64(entry_dt.date()), np.datetime64(exit_date)
        monitor_start = self.day2_market_open

        dates = rows["trade_date"].to_numpy()
        times = rows["trade_time"].to_numpy()
        dts = rows["datetime_utc"].to_numpy()

        on_entry_day = (dates == entry_d64) & (dts > entry_dt)
        carry = (dates > entry_d64) & (dates < exit_d64) & (times >= monitor_start)
        if exit_d64 == entry_d64:
            on_exit_day = on_entry_day & (times <= self.exit_time)
            mask = on_exit_day
        else:
            on_exit_day = (dates == exit_d64) & (times >= monitor_start) & (times <= self.exit_time)
            mask = on_entry_day | carry | on_exit_day

        series = rows.loc[mask]
        if series.empty:
            leg_result.update({
                "exit_datetime": None, "exit_price": None, "underlying_exit_price": None,
                "exit_reason": "NO_MONITORING_DATA", "status": "OPEN_NO_EXIT_SIGNAL",
            })
            return leg_result

        # SL/target/trailing judge only the monitored bars (stop monitoring
        # clips each day); the exit-time square-off below reads the full series.
        watched = self._monitored(series)

        # first monitored bar of every LATER day: the overnight gap candle.
        series_dates = watched["trade_date"].to_numpy()
        day_first = np.empty(len(watched), dtype=bool)
        if len(watched):
            day_first[0] = series_dates[0] != entry_d64
            day_first[1:] = series_dates[1:] != series_dates[:-1]

        hit = self._check_sl_target_hit(leg_meta, leg_result, watched, day_first_mask=day_first)
        if hit is not None:
            exit_row, exit_reason, exit_fill_price = hit
            leg_result["exit_datetime"] = exit_row["datetime_utc"]
            leg_result["exit_price"] = exit_fill_price
            leg_result["underlying_exit_price"] = self._underlying_at(exit_row)
            leg_result["exit_reason"] = exit_reason
            leg_result["status"] = "EXIT_DONE"
            return leg_result

        # time exit on the cycle's exit day
        exit_day_series = series.loc[series["trade_date"].to_numpy() == exit_d64]
        if not exit_day_series.empty:
            exit_row = exit_day_series.iloc[-1]
            exit_datetime = pd.Timestamp(exit_date, tz="UTC") + pd.Timedelta(seconds=self.exit_time)
        else:
            exit_row = series.iloc[-1]
            exit_datetime = exit_row["datetime_utc"]

        leg_result["exit_datetime"] = exit_datetime
        leg_result["exit_price"] = round(float(exit_row["close"]), 2)
        leg_result["underlying_exit_price"] = self._underlying_at(exit_row)
        leg_result["exit_reason"] = "POSITIONAL_EXIT"
        leg_result["status"] = "EXIT_DONE"
        return leg_result


    def process_day_intraday(self, trade_date, day_df):
        entry_snapshot = self.find_entry_snapshot(day_df)
        if entry_snapshot is None or entry_snapshot.empty:
            logger.warning(f"No Entry Snapshot Found: {trade_date}")
            return
        self.execute_strategy(trade_date, day_df, entry_snapshot)


    def process_day_btst(self, trade_date, day_df):
        closed_today = []
        tickers_held_today = set()

        # ========== PHASE 1: Close any positions held overnight from yesterday ==========
        if self.held_from_previous_day:
            for leg_key, leg_result in list(self.held_from_previous_day.items()):
                leg_meta = self._get_leg_meta_by_number(leg_result["leg"])
                if leg_meta:
                    # Use Phase-2 logic to close: Day-2 entry_time through exit_time
                    closed_leg = self._close_held_overnight_leg(leg_result, leg_meta, day_df)
                    
                    if closed_leg.get("status") == "EXIT_DONE":
                        lot_size = leg_meta.get("lot_size", 1)
                        direction = 1 if closed_leg["position"] == "BUY" else -1
                        closed_leg["quantity_multiplier"] = QUANTITY * lot_size
                        closed_leg["pnl"] = round(
                            (closed_leg["exit_price"] - closed_leg["entry_price"]) * QUANTITY * lot_size * direction, 2
                        )
                        # A re-entry leg that was held overnight keeps its
                        # re-entry identity in the report.
                        closed_leg["is_reentry"] = bool(closed_leg.get("is_reentry"))
                        closed_leg["reentry_mode"] = closed_leg.get("reentry_mode") if closed_leg["is_reentry"] else None
                        closed_leg["is_held_overnight"] = True
                        
                        del self.held_from_previous_day[leg_key]

                        # Closing the carryover ENDS that trade -- no leg-level
                        # re-entry chain follows it. The Day-2 close is the
                        # strategy's own square-off, and Phase 2 opens a fresh
                        # position minutes later; re-entering in between would
                        # re-open the very position just squared off and then
                        # double up on it. AlgoTest reports only the carryover
                        # and then the day's new entry.
                        closed_today.append(closed_leg)
                    else:
                        del self.held_from_previous_day[leg_key]

        # BTST needs a Day 2 to close on: no fresh position is opened on the
        # LAST day of the backtest window (AlgoTest convention) -- today only
        # closes carryovers.
        if trade_date == self._last_trade_date:
            if closed_today:
                self.trade_results.append({
                    "trade_date": trade_date,
                    "legs": closed_today
                })
            return

        # ========== PHASE 2: Find today's entry snapshot and enter new positions ==========
        entry_snapshot = self.find_entry_snapshot(day_df)
        if entry_snapshot is None or entry_snapshot.empty:
            logger.warning(f"[{trade_date}] No entry snapshot at/after entry_time")
            if closed_today:
                self.trade_results.append({
                    "trade_date": trade_date,
                    "legs": closed_today
                })
            return

        self.execute_strategy_btst(
            trade_date, day_df, entry_snapshot,
            skip_tickers=tickers_held_today,
            prior_legs=closed_today,
        )


    def find_entry_snapshot(self, day_df: pd.DataFrame):
        """Returns every option-chain row (all strikes/types) at the first
        trade_time >= entry_time. This is the full chain snapshot every
        leg picks its strike from, so all legs enter at the same instant.

        The upper bound keeps entries out of special sessions beyond the
        strategy's window (e.g. the evening Muhurat session on 2024-11-01,
        bars 18:01-19:00): INTRADAY entries must leave room to exit the
        same day (<= exit_time); BTST exits on Day 2, so its exit_time can
        be earlier in the clock than entry_time -- Day-1 entries are
        bounded by the session close instead."""
        upper_bound = self.day1_market_close if self._is_multiday else self.exit_time
        candidates = day_df.loc[
            (day_df["trade_time"] >= self.entry_time) & (day_df["trade_time"] <= upper_bound),
            "datetime_utc",
        ]
        if candidates.empty:
            return None
        return self._asof_chain_snapshot(day_df, candidates.min())


    def execute_strategy(self, trade_date, day_df: pd.DataFrame, entry_snapshot: pd.DataFrame):
        """INTRADAY: Standard entry and exit logic."""
        self._range_cache = {}
        self._ticker_series_cache = {}
        self._underlying_series_cache = None

        result = {
            "trade_date": trade_date,
            "legs": []
        }

        for leg_meta in self.legs_meta:
            leg_result = self.execute_leg(leg_meta, entry_snapshot, day_df)
            if leg_result.get("status") == "ENTRY_DONE":
                effective_leg_meta = leg_result.pop("_effective_leg_meta", None) or leg_meta
                lot_size = effective_leg_meta.get("lot_size", 1)

                leg_result = self.evaluate_leg_exit(effective_leg_meta, leg_result, day_df)
                leg_result["quantity_multiplier"] = QUANTITY * lot_size
                if leg_result.get("status") == "EXIT_DONE":
                    leg_result["pnl"] = round((leg_result["exit_price"] - leg_result["entry_price"]) * QUANTITY * lot_size * (1 if effective_leg_meta["position_type"] == "BUY" else -1), 2)
                else:
                    # e.g. OPEN_NO_EXIT_SIGNAL -- no exit bar exists, so no pnl
                    leg_result["pnl"] = None
                leg_result["is_reentry"] = False
                leg_result["reentry_mode"] = None
                result["legs"].append(leg_result)

                # ---- Re-entry: after the FIRST entry/exit (untouched)
                result["legs"].extend(
                    self._run_reentry_loop(effective_leg_meta, leg_result, day_df, self.evaluate_leg_exit)
                )
            else:
                result["legs"].append(leg_result)

        # ---- Overall SL/Target/Re-entry: cycles across all legs after all
        result = self._apply_overall_risk_management(day_df, result)

        self.trade_results.append(result)


    def execute_strategy_btst(self, trade_date, day_df: pd.DataFrame, entry_snapshot: pd.DataFrame,
                               skip_tickers=None, prior_legs=None):
        self._range_cache = {}
        self._ticker_series_cache = {}
        self._underlying_series_cache = None
        
        skip_tickers = skip_tickers or set()
        prior_legs = prior_legs or []

        result = {
            "trade_date": trade_date,
            "legs": list(prior_legs)
        }

        for leg_meta in self.legs_meta:
            leg_result = self.execute_leg(leg_meta, entry_snapshot, day_df)
            if leg_result.get("status") == "ENTRY_DONE" and leg_result.get("ticker") in skip_tickers:
                logger.debug(
                    f"Leg {leg_meta['leg_number']} ({leg_result['ticker']}): skipping duplicate "
                    f"entry, already held/reopened today"
                )
                continue

            if leg_result.get("status") == "ENTRY_DONE":
                effective_leg_meta = leg_result.pop("_effective_leg_meta", None) or leg_meta
                lot_size = effective_leg_meta.get("lot_size", 1)

                if leg_result["entry_datetime"].date() > trade_date:
                    # Range window ended TOMORROW: the breach entry happens on
                    # Day 2, and BTST has no Day 3 -- the position enters AND
                    # exits on Day 2 (SL/TGT until exit_time, else squared off
                    # there). No re-entry chain follows that square-off.
                    next_day_frame = self._next_day_frame(trade_date)
                    if next_day_frame is not None:
                        leg_result = self._evaluate_leg_exit_btst_phase2(
                            effective_leg_meta, leg_result, next_day_frame
                        )
                    leg_result["quantity_multiplier"] = QUANTITY * lot_size
                    if leg_result.get("status") == "EXIT_DONE":
                        direction = 1 if effective_leg_meta["position_type"] == "BUY" else -1
                        leg_result["pnl"] = round(
                            (leg_result["exit_price"] - leg_result["entry_price"]) * QUANTITY * lot_size * direction, 2
                        )
                    else:
                        leg_result["pnl"] = None
                    leg_result["is_reentry"] = False
                    leg_result["reentry_mode"] = None
                    leg_result["is_held_overnight"] = False
                    result["legs"].append(leg_result)
                    continue

                # Day-1 monitoring (entry-day SL/TGT, or held overnight)
                leg_result = self._evaluate_leg_exit_btst_phase1(effective_leg_meta, leg_result, day_df)

                if leg_result.get("status") == "EXIT_DONE":
                    leg_result["quantity_multiplier"] = QUANTITY * lot_size
                    direction = 1 if effective_leg_meta["position_type"] == "BUY" else -1
                    leg_result["pnl"] = round((leg_result["exit_price"] - leg_result["entry_price"]) * QUANTITY * lot_size * direction, 2)
                    leg_result["is_reentry"] = False
                    leg_result["reentry_mode"] = None
                    leg_result["is_held_overnight"] = False
                    result["legs"].append(leg_result)

                    # Per-leg re-entry for Day-1 exits (SL/TGT only)
                    reentry_legs = self._run_reentry_loop(
                        effective_leg_meta, leg_result, day_df, self._evaluate_leg_exit_btst_phase1
                    )

                    for rl in reentry_legs:
                        rl["is_held_overnight"] = (rl.get("status") == "HELD_OVERNIGHT")
                        if rl.get("status") == "HELD_OVERNIGHT":
                            rl["_trade_date"] = rl["entry_datetime"].date()
                            rl_key = f"leg_{rl['leg']}_{rl['entry_datetime'].isoformat()}"
                            self.held_from_previous_day[rl_key] = rl
                        result["legs"].append(rl)

                elif leg_result.get("status") == "HELD_OVERNIGHT":
                    leg_result["is_reentry"] = False
                    leg_result["reentry_mode"] = None
                    leg_result["is_held_overnight"] = True
                    key = f"leg_{leg_result['leg']}_{leg_result['entry_datetime'].isoformat()}"
                    self.held_from_previous_day[key] = leg_result
                    result["legs"].append(leg_result)

            else:
                leg_result["is_reentry"] = False
                leg_result["reentry_mode"] = None
                result["legs"].append(leg_result)

        result = self._apply_overall_risk_management(day_df, result)
        self._tag_overnight_legs_with_trade_totals(trade_date, result, prior_legs)

        if result["legs"]:
            self.trade_results.append(result)


    @staticmethod
    def _tag_overnight_legs_with_trade_totals(trade_date, result: dict, prior_legs: list) -> None:
        """The overall SL/target is a property of the whole trade, not of the
        legs that happen to still be open. When Day 2 judges a carried-over
        leg it must add what its Day-1 siblings already realised, against a
        PERCENT base of the trade's TOTAL entry premium (AlgoTest: a straddle
        whose CE lost 6,101 on Day 1 is not 'at target' because the PE alone
        shows +1,658 next morning). Those Day-1 numbers are stashed on every
        held leg here, keyed by the trade date so `_find_overall_breach`
        adds them once per trade."""
        prior_ids = {id(leg) for leg in prior_legs}
        closed_pnl = 0.0
        closed_entry_value = 0.0
        held = []
        for leg in result["legs"]:
            if id(leg) in prior_ids:
                continue
            entry_dt = leg.get("entry_datetime")
            if entry_dt is None or entry_dt.date() != trade_date:
                continue
            status = leg.get("status")
            if status == "HELD_OVERNIGHT":
                held.append(leg)
            elif status == "EXIT_DONE" and leg.get("pnl") is not None:
                closed_pnl += leg["pnl"]
                closed_entry_value += leg["entry_price"] * (leg.get("quantity_multiplier") or QUANTITY)
        for leg in held:
            leg["_trade_key"] = trade_date
            leg["_trade_closed_pnl"] = closed_pnl
            leg["_trade_closed_entry_value"] = closed_entry_value


    def execute_leg(self, leg_meta, entry_snapshot: pd.DataFrame, day_df: pd.DataFrame):
        """Execute entry logic for a single leg. Shared by INTRADAY and BTST."""

        sequential_leg_meta = leg_meta.get("_sequential_leg_meta")
        if sequential_leg_meta is not None:
            return self._execute_observation_leg(leg_meta, sequential_leg_meta, entry_snapshot, day_df)

        if leg_meta.get("_prev_day_candle") and not self._prev_day_candle_matches(leg_meta, day_df):
            return {
                "leg": leg_meta["leg_number"],
                "position": leg_meta["position_type"],
                "option": leg_meta["option_type"],
                "status": "PREV_DAY_CANDLE_SKIPPED",
            }

        expiry = self._resolve_leg_expiry(leg_meta)
        if expiry is None:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: no '{leg_meta['expiry_type']}' expiry "
                f"available this trading day (resolvable: {list(self._day_expiry_map) or 'none'})"
            )
            return {
                "leg": leg_meta["leg_number"],
                "position": leg_meta["position_type"],
                "option": leg_meta["option_type"],
                "expiry_type": leg_meta["expiry_type"],
                "status": "NO_EXPIRY_AVAILABLE",
            }

        expiry_primary = expiry[0] if isinstance(expiry, tuple) else expiry
        leg_chain = self._filter_leg_chain(entry_snapshot, leg_meta)
        if leg_chain.empty:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: expiry {expiry_primary.date()} resolved but no chain "
                f"rows at the entry snapshot (option_type={leg_meta['option_type']}, "
                f"expiry_type={leg_meta['expiry_type']})"
            )
            return {
                "leg": leg_meta["leg_number"],
                "position": leg_meta["position_type"],
                "option": leg_meta["option_type"],
                "expiry_type": leg_meta["expiry_type"],
                "expiration_date": expiry_primary,
                "status": "NO_CHAIN_DATA",
            }

        strike_row = self.select_strike(leg_meta, leg_chain)
        if strike_row is None:
            return {
                "leg": leg_meta["leg_number"],
                "position": leg_meta["position_type"],
                "option": leg_meta["option_type"],
                "status": self._strike_miss_status,
            }

        if leg_meta.get("is_premium_diff") and self._premium_diff_blocks(leg_meta, strike_row):
            return {
                "leg": leg_meta["leg_number"],
                "position": leg_meta["position_type"],
                "option": leg_meta["option_type"],
                "ticker": strike_row["ticker"],
                "strike": strike_row["strike"],
                "moneyness": strike_row["moneyness"],
                "status": "PREMIUM_DIFF_SKIPPED",
            }

        if leg_meta.get("is_simple_momentum"):
            fill_row = self._resolve_momentum_fill(leg_meta, day_df, strike_row)
            if fill_row is None:
                return {
                    "leg": leg_meta["leg_number"],
                    "position": leg_meta["position_type"],
                    "option": leg_meta["option_type"],
                    "ticker": strike_row["ticker"],
                    "strike": strike_row["strike"],
                    "moneyness": strike_row["moneyness"],
                    "status": "MOMENTUM_NOT_TRIGGERED",
                }
        elif leg_meta.get("is_range_breakout"):
            fill_row = self._resolve_range_breakout_fill(leg_meta, day_df, strike_row)
            if fill_row is None:
                return {
                    "leg": leg_meta["leg_number"],
                    "position": leg_meta["position_type"],
                    "option": leg_meta["option_type"],
                    "ticker": strike_row["ticker"],
                    "strike": strike_row["strike"],
                    "moneyness": strike_row["moneyness"],
                    "status": "RANGE_BREAKOUT_NOT_TRIGGERED",
                }
        else:
            fill_row = strike_row

        entry_result = self._build_entry_result(
            leg_meta, leg_meta["position_type"], strike_row, fill_row, is_reentry=False
        )
        entry_result["status"] = "ENTRY_DONE"
        return entry_result


    def _premium_diff_blocks(self, leg_meta, strike_row) -> bool:
        """Premium-diff filter: the selected strike's straddle (CE + PE) on
        today's FIRST candle (open or close) compared with its value at
        yesterday's LAST candle close. The leg is skipped when
        `today <op> yesterday` holds. No data on either day -> enter."""
        today = pd.Timestamp(strike_row["datetime_utc"]).date()
        if not self._prev_trade_date:
            dates = self._trading_dates()
            self._prev_trade_date = dict(zip(dates[1:], dates))
        yesterday = self._prev_trade_date.get(today)
        if yesterday is None:
            return False
        strike, expiry = strike_row["strike"], strike_row["expiration_date"]
        key = (today, strike, expiry)
        values = self._premium_diff_cache.get(key)
        if values is None:
            values = self._premium_diff_values(yesterday, today, strike, expiry)
            self._premium_diff_cache[key] = values
        prev_close, first_open, first_close = values
        if prev_close is None:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: premium diff -- no CE+PE bars for strike {strike} "
                f"on {yesterday}/{today}, entering normally"
            )
            return False
        mode = str(leg_meta.get("premium_diff_mode") or "close").strip().lower()
        current = first_open if mode == "open" else first_close
        operator = str(leg_meta.get("premium_diff_operator") or ">=").strip()
        return current >= prev_close if operator == ">=" else current <= prev_close


    def _prev_day_candle_matches(self, leg_meta, day_df) -> bool:
        """Previous trading day's Sensex candle: green when close >= open, red
        when close <= open. No previous day in the loaded range -> enter."""
        today = pd.Timestamp(day_df["datetime_utc"].iloc[0]).date()
        if not self._prev_trade_date:
            dates = self._trading_dates()
            self._prev_trade_date = dict(zip(dates[1:], dates))
        yesterday = self._prev_trade_date.get(today)
        if yesterday is None:
            logger.warning(f"Leg {leg_meta['leg_number']}: no trading day before {today} in the loaded range -- entering normally")
            return True
        candle = self._day_candle_cache.get(yesterday)
        if candle is None:
            frame = self._cycle_frame(yesterday, yesterday)
            candle = (float(frame["underlying_open"].iloc[0]), float(frame["underlying_price"].iloc[-1])) if len(frame) else (np.nan, np.nan)
            self._day_candle_cache[yesterday] = candle
        day_open, day_close = candle
        if np.isnan(day_open) or np.isnan(day_close):
            return True
        return day_close >= day_open if leg_meta["_prev_day_candle"] == "green" else day_close <= day_open


    def _premium_diff_values(self, yesterday, today, strike, expiry):
        def straddle(date, pick):
            frame = self._cycle_frame(date, date)
            rows = frame.loc[(frame["strike"] == strike) & (frame["expiration_date"] == expiry)]
            total_open = total_close = 0.0
            for option_type in ("CE", "PE"):
                side = rows.loc[rows["option_type"] == option_type]
                if side.empty:
                    return None
                bar = side.iloc[pick]
                total_open += float(bar["open"])
                total_close += float(bar["close"])
            return total_open, total_close

        prev = straddle(yesterday, -1)
        first = straddle(today, 0)
        if prev is None or first is None:
            return (None, None, None)
        return (prev[1], first[0], first[1])


    @staticmethod
    def _underlying_at(row):
        """Spot price on a bar row, for reporting entry/exit context."""
        value = row.get("underlying_price")
        return round(float(value), 2) if value is not None else None


    def _build_entry_result(self, leg_meta, position_type, strike_row, fill_row, is_reentry=False, reentry_mode=None):
        return {
            "leg": leg_meta["leg_number"],
            "ticker": strike_row["ticker"],
            "position": position_type,
            "option": leg_meta["option_type"],
            "moneyness": strike_row["moneyness"],
            "distance_from_underlying": (
                round(float(strike_row["distance_from_underlying"]), 2)
                if strike_row.get("distance_from_underlying") is not None else None
            ),
            "entry_datetime": fill_row["datetime_utc"],
            "entry_price": round(float(fill_row["close"]), 2),
            "underlying_entry_price": round(float(fill_row["underlying_price"]), 2) if "underlying_price" in fill_row else None,
            "entry_reason": "REENTRY" if is_reentry else "ENTRY",
            "strike": strike_row["strike"],
            "expiry_type": leg_meta["expiry_type"],
            "expiration_date": strike_row.get("expiration_date"),
        }


    # Observation Leg -> Sequential Leg (trigger hand-off)

    def _execute_observation_leg(self, observation_meta, sequential_meta, entry_snapshot: pd.DataFrame, day_df: pd.DataFrame):
        obs_expiry = self._resolve_leg_expiry(observation_meta)
        if obs_expiry is None:
            logger.warning(
                f"Leg {observation_meta['leg_number']}: no '{observation_meta['expiry_type']}' "
                f"expiry available for the observation leg this trading day "
                f"(resolvable: {list(self._day_expiry_map) or 'none'})"
            )
            return {
                "leg": observation_meta["leg_number"],
                "position": observation_meta["position_type"],
                "option": observation_meta["option_type"],
                "expiry_type": observation_meta["expiry_type"],
                "status": "NO_EXPIRY_AVAILABLE",
            }

        obs_chain = self._filter_leg_chain(entry_snapshot, observation_meta)
        if obs_chain.empty:
            logger.warning(
                f"Leg {observation_meta['leg_number']}: no chain rows for observation leg "
                f"(option_type={observation_meta['option_type']}, expiry_type={observation_meta['expiry_type']})"
            )
            return {
                "leg": observation_meta["leg_number"],
                "position": observation_meta["position_type"],
                "option": observation_meta["option_type"],
                "expiry_type": observation_meta["expiry_type"],
                "expiration_date": obs_expiry,
                "status": "NO_CHAIN_DATA",
            }

        obs_strike_row = self.select_strike(observation_meta, obs_chain)
        if obs_strike_row is None:
            return {
                "leg": observation_meta["leg_number"],
                "position": observation_meta["position_type"],
                "option": observation_meta["option_type"],
                "status": self._strike_miss_status,
            }

        trigger_row = self._resolve_observation_trigger(observation_meta, day_df, obs_strike_row)
        if trigger_row is None:
            return {
                "leg": observation_meta["leg_number"],
                "position": observation_meta["position_type"],
                "option": observation_meta["option_type"],
                "ticker": obs_strike_row["ticker"],
                "strike": obs_strike_row["strike"],
                "moneyness": obs_strike_row["moneyness"],
                "status": "OBSERVATION_NOT_TRIGGERED",
            }

        entry_result = self._enter_sequential_leg(sequential_meta, day_df, trigger_row["datetime_utc"])
        if entry_result is None:
            return {
                "leg": sequential_meta["leg_number"],
                "position": sequential_meta["position_type"],
                "option": sequential_meta["option_type"],
                "status": "SEQUENTIAL_STRIKE_NOT_FOUND",
            }

        entry_result["status"] = "ENTRY_DONE"
        entry_result["_effective_leg_meta"] = sequential_meta
        entry_result["observation_ticker"] = obs_strike_row["ticker"]
        entry_result["observation_strike"] = obs_strike_row["strike"]
        entry_result["observation_trigger_datetime"] = trigger_row["datetime_utc"]
        return entry_result


    def _resolve_observation_trigger(self, observation_meta, day_df: pd.DataFrame, obs_strike_row):
        if observation_meta.get("is_simple_momentum"):
            return self._resolve_momentum_fill(observation_meta, day_df, obs_strike_row)
        if observation_meta.get("is_range_breakout"):
            return self._resolve_range_breakout_fill(observation_meta, day_df, obs_strike_row)

        logger.warning(
            f"Leg {observation_meta['leg_number']}: sequential_leg is configured but the "
            f"observation leg has neither is_simple_momentum nor is_range_breakout enabled"
        )
        return None


    def _enter_sequential_leg(self, sequential_meta, day_df: pd.DataFrame, trigger_datetime):
        chain_snapshot = self._get_chain_snapshot_at(day_df, trigger_datetime)
        if chain_snapshot is None:
            return None

        leg_chain = self._filter_leg_chain(chain_snapshot, sequential_meta)
        if leg_chain.empty:
            logger.warning(
                f"Leg {sequential_meta['leg_number']}: no chain rows for sequential_leg "
                f"(option_type={sequential_meta['option_type']}, expiry_type={sequential_meta['expiry_type']})"
            )
            return None

        strike_row = self.select_strike(sequential_meta, leg_chain)
        if strike_row is None:
            return None

        if sequential_meta.get("is_simple_momentum"):
            fill_row = self._resolve_momentum_fill(sequential_meta, day_df, strike_row)
            if fill_row is None:
                return None
        elif sequential_meta.get("is_range_breakout"):
            fill_row = self._resolve_range_breakout_fill(sequential_meta, day_df, strike_row)
            if fill_row is None:
                return None
        else:
            fill_row = strike_row

        return self._build_entry_result(
            sequential_meta, sequential_meta["position_type"], strike_row, fill_row, is_reentry=False
        )


    def evaluate_leg_exit(self, leg_meta, leg_result, day_df):
        """Route to the INTRADAY, BTST phase-1 or POSITIONAL evaluator."""
        if self.strategy_type == "btst":
            return self._evaluate_leg_exit_btst_phase1(leg_meta, leg_result, day_df)
        if self.is_positional:
            return self._evaluate_leg_exit_positional(leg_meta, leg_result)
        return self._evaluate_leg_exit_intraday(leg_meta, leg_result, day_df)


    def _evaluate_leg_exit_intraday(self, leg_meta, leg_result, day_df):
        entry_datetime = leg_result["entry_datetime"]
        exit_cutoff = self.exit_time

        subset = day_df.loc[
            (day_df["ticker"] == leg_result["ticker"])
            & (day_df["datetime_utc"] > entry_datetime)
            & (day_df["trade_time"] <= exit_cutoff)
        ].sort_values("datetime_utc")

        if not subset.empty:
            hit = self._check_sl_target_hit(leg_meta, leg_result, self._monitored(subset))
            if hit is not None:
                exit_row, exit_reason, exit_fill_price = hit
                leg_result["exit_datetime"] = exit_row["datetime_utc"]
                leg_result["exit_price"] = exit_fill_price
                leg_result["underlying_exit_price"] = self._underlying_at(exit_row)
                leg_result["exit_reason"] = exit_reason
                leg_result["status"] = "EXIT_DONE"
                return leg_result

        # Force close at exit_time -- or, if there was no data at all in the
        exit_row = subset.iloc[-1] if not subset.empty else self._find_exit_time_candle(day_df, leg_result["ticker"])
        if exit_row is None:
            leg_result["exit_datetime"] = None
            leg_result["exit_price"] = None
            leg_result["underlying_exit_price"] = None
            leg_result["exit_reason"] = "NO_EXIT_DATA"
            leg_result["status"] = "OPEN_NO_EXIT_SIGNAL"
            return leg_result

        leg_result["exit_datetime"] = exit_row["datetime_utc"]
        leg_result["exit_price"] = exit_row["close"]
        leg_result["underlying_exit_price"] = self._underlying_at(exit_row)
        leg_result["exit_reason"] = "TIME_EXIT"
        leg_result["status"] = "EXIT_DONE"
        return leg_result


    def _find_exit_time_candle(self, day_df: pd.DataFrame, ticker: str):
        candles = day_df.loc[
            (day_df["ticker"] == ticker) & (day_df["trade_time"] <= self.exit_time)
        ].sort_values("datetime_utc")
        return candles.iloc[-1] if not candles.empty else None


    def _evaluate_leg_exit_btst_phase1(self, leg_meta, leg_result, day_df):
        """BTST Phase 1 (Day-1): Monitor SL/TGT until day1_market_close.
        If neither hit, mark as HELD_OVERNIGHT for next day's processing.
        """
        entry_datetime = leg_result["entry_datetime"]

        subset = day_df.loc[
            (day_df["ticker"] == leg_result["ticker"])
            & (day_df["datetime_utc"] > entry_datetime)
            & (day_df["trade_time"] <= self._monitor_until(self.day1_market_close))
        ].sort_values("datetime_utc")

        if subset.empty:
            leg_result["status"] = "HELD_OVERNIGHT"
            leg_result["exit_datetime"] = None
            leg_result["exit_price"] = None
            leg_result["underlying_exit_price"] = None
            leg_result["_trade_date"] = entry_datetime.date()
            return leg_result

        hit = self._check_sl_target_hit(leg_meta, leg_result, subset)
        if hit is not None:
            # Individual leg SL/TGT hit before day1_market_close - exit today
            exit_row, exit_reason, exit_fill_price = hit
            leg_result["exit_datetime"] = exit_row["datetime_utc"]
            leg_result["exit_price"] = exit_fill_price
            leg_result["underlying_exit_price"] = self._underlying_at(exit_row)
            leg_result["exit_reason"] = exit_reason
            leg_result["status"] = "EXIT_DONE"
            return leg_result

        leg_result["status"] = "HELD_OVERNIGHT"
        leg_result["exit_datetime"] = None
        leg_result["exit_price"] = None
        leg_result["underlying_exit_price"] = None
        leg_result["_trade_date"] = entry_datetime.date()
        return leg_result


    def _evaluate_leg_exit_btst_phase2(self, leg_meta, leg_result, day_df):
        ticker = leg_result["ticker"]

        # A true carryover entered YESTERDAY, so it is live from the Day-2
        # open. A leg that RE-ENTERED today is only live from its own entry --
        # scanning it from the Day-2 open let it "exit" on a bar before it
        # existed, producing exit_datetime earlier than entry_datetime.
        start_mask = day_df["trade_time"] >= self.day2_market_open
        entry_dt = leg_result.get("entry_datetime")
        if entry_dt is not None:
            today = day_df["trade_date"].iloc[0].date() if not day_df.empty else None
            if today is not None and entry_dt.date() == today:
                start_mask &= day_df["datetime_utc"] > entry_dt

        full_day_series = day_df.loc[
            (day_df["ticker"] == ticker) & start_mask
        ].sort_values("datetime_utc")

        if full_day_series.empty and leg_result.get("expiration_date") is not None:
            # A rescheduled expiry renames the series overnight (15JAN26 ->
            # 14JAN26) and the old ticker stops printing. If the LABEL itself
            # vanished from today's chain, follow the same contract (strike +
            # option type) under the nearest replacement label. A merely
            # quiet contract keeps its label in the chain and is untouched.
            expiry = pd.Timestamp(leg_result["expiration_date"])
            day_labels = pd.to_datetime(pd.unique(day_df["expiration_date"]))
            if not (day_labels == expiry).any():
                near = [lbl for lbl in day_labels if abs((lbl - expiry).days) <= 7]
                if near:
                    new_label = min(near, key=lambda lbl: abs((lbl - expiry).days))
                    logger.info(
                        f"BTST carryover {ticker}: expiry label {expiry.date()} was "
                        f"relabeled to {new_label.date()} -- following the contract."
                    )
                    full_day_series = day_df.loc[
                        (day_df["option_type"] == leg_result["option"])
                        & (day_df["strike"] == leg_result["strike"])
                        & (day_df["expiration_date"] == new_label)
                        & start_mask
                    ].sort_values("datetime_utc")

        if full_day_series.empty:
            logger.warning(
                f"[DEBUG] No rows at all for ticker={ticker} on this trade_date. "
                f"Sample tickers present today: {day_df['ticker'].unique()[:5]}"
            )

        leg_series = full_day_series.loc[full_day_series["trade_time"] <= self.exit_time]

        used_series = leg_series if not leg_series.empty else full_day_series

        if used_series.empty:
            leg_result["exit_datetime"] = None
            leg_result["exit_price"] = None
            leg_result["underlying_exit_price"] = None
            leg_result["exit_reason"] = "No Day-2 data for this ticker"
            leg_result["status"] = "OPEN_NO_EXIT_SIGNAL"
            return leg_result

        hit = self._check_sl_target_hit(leg_meta, leg_result, self._monitored(used_series))
        if hit is not None:
            exit_row, exit_reason, exit_fill_price = hit
            leg_result["exit_datetime"] = exit_row["datetime_utc"]
            leg_result["exit_price"] = exit_fill_price
            leg_result["underlying_exit_price"] = self._underlying_at(exit_row)
            leg_result["exit_reason"] = exit_reason
            leg_result["status"] = "EXIT_DONE"
            return leg_result

        exit_row = leg_series.iloc[-1] if not leg_series.empty else full_day_series.iloc[0]

        # Use exit_row's price, but timestamp = exactly exit_time
        if not leg_series.empty:
           exit_datetime = exit_row["trade_date"].tz_localize("UTC") + pd.Timedelta(seconds=self.exit_time)
        else:
           exit_datetime = exit_row["datetime_utc"]

        leg_result["exit_datetime"] = exit_datetime
        leg_result["exit_price"] = round(float(exit_row["close"]), 2)
        leg_result["underlying_exit_price"] = self._underlying_at(exit_row)
        leg_result["exit_reason"] = "BTST_EXIT"
        leg_result["status"] = "EXIT_DONE"
        return leg_result


    def _is_day1_market_closed(self, current_time: int) -> bool:
        """Helper: check if current_time (seconds since midnight) is past day1_market_close."""
        return current_time > self.day1_market_close


    def _close_held_overnight_leg(self, leg_result, leg_meta, day_df):
        """BTST helper: close a position held overnight using Phase-2 logic."""
        return self._evaluate_leg_exit_btst_phase2(leg_meta, leg_result, day_df)


    def _flush_unclosed_final_holds(self):
        """BTST-only: legs still HELD_OVERNIGHT with no Day-2 data left to
        close them (i.e. entered on the LAST trade_date in the dataframe,
        with nothing after it to attempt a Phase-2 close against) are
        REMOVED from trade_results entirely, instead of shown as UNCLOSED.
        """
        if not self.held_from_previous_day:
            return

        unresolved_leg_ids = {
            id(leg_result)
            for leg_result in self.held_from_previous_day.values()
            if leg_result.get("status") == "HELD_OVERNIGHT"
        }

        if not unresolved_leg_ids:
            return

        logger.warning(
            f"End of backtest: {len(unresolved_leg_ids)} overnight positions "
            f"had no Day-2 data -- removing them from the response entirely"
        )

        for day_block in self.trade_results:
            day_block["legs"] = [
                leg for leg in day_block["legs"] if id(leg) not in unresolved_leg_ids
            ]

        self.trade_results = [
            day_block for day_block in self.trade_results if day_block["legs"]
        ]
   

    def _reentry_search_frame(self, day_df: pd.DataFrame) -> pd.DataFrame:
        """Entry-day rows plus the NEXT trading day's rows up to the strategy
        exit_time.

        A pending re-entry order (return-to-cost, momentum level) that never
        fills before the close is still live overnight -- AlgoTest fills it
        the next morning. The Day-2 part starts at the same candle Day-2
        monitoring resumes on (day2_market_open: the open, or the
        delay-restart candle), so a delay-restart strategy never fills off
        the skipped opening candle's wild prints, and is bounded by
        exit_time rather than the market close, because a BTST position
        must be square by the Day-2 cutoff.

        INTRADAY is unaffected: there is no Day 2 to spill into."""
        if self.strategy_type != "btst" or day_df.empty:
            return day_df
        today = day_df["trade_date"].iloc[0].date()
        cached = self._reentry_frame_cache.get(today)
        if cached is not None:
            return cached
        next_date = self._next_trade_date.get(today)
        frame = day_df
        if next_date is not None:
            if self._next_day is not None and self._next_day[0] == next_date:
                next_day = self._next_day[1]
            else:                                   # not iterating, or order surprise
                next_day = self.df.loc[self.df["trade_date"] == pd.Timestamp(next_date)]
            tail = next_day.loc[
                (next_day["trade_time"] >= self.day2_market_open)
                & (next_day["trade_time"] <= self.exit_time)
            ]
            if not tail.empty:
                frame = pd.concat([day_df, tail])
        self._reentry_frame_cache[today] = frame
        return frame


    def _run_reentry_loop(self, leg_meta, first_result, day_df, evaluator):
        lot_size = leg_meta.get("lot_size", 1)
        remaining_sl_reentries = int(leg_meta.get("reentry_sl_value")) if leg_meta.get("is_reentry_sl") else 0
        remaining_target_reentries = int(leg_meta.get("reentry_target_value")) if leg_meta.get("is_reentry_target") else 0

        new_legs = []
        prev_result = first_result
        current_leg_meta = leg_meta
        safety_cap = 50  # defensive upper bound
        while safety_cap > 0 and prev_result.get("status") == "EXIT_DONE" and prev_result.get("exit_reason") in ("STOPLOSS_HIT", "TARGET_HIT"):
            safety_cap -= 1

            if prev_result["exit_reason"] == "STOPLOSS_HIT":
                if remaining_sl_reentries <= 0:
                    break
                remaining_sl_reentries -= 1
                mode = current_leg_meta.get("reentry_sl_type", "RE_ASAP")
            else:
                if remaining_target_reentries <= 0:
                    break
                remaining_target_reentries -= 1
                mode = current_leg_meta.get("reentry_target_type", "RE_ASAP")

            if mode not in REENTRY_MODES:
                logger.warning(f"Leg {leg_meta['leg_number']}: unsupported reentry mode '{mode}'")
                break

            reentry_result = self._resolve_reentry(
                current_leg_meta, mode, prev_result, self._reentry_search_frame(day_df)
            )
            if reentry_result is None:
                break

            lazy_leg_meta = reentry_result.pop("_lazy_leg_meta", None)
            if lazy_leg_meta is not None:
                effective_leg_meta = lazy_leg_meta
            elif mode.endswith("_REVERSE"):
                effective_leg_meta = dict(current_leg_meta)
                effective_leg_meta["position_type"] = reentry_result["position"]
            else:
                effective_leg_meta = current_leg_meta

            # A re-entry that only filled on Day 2 belongs to Day 2: the
            # evaluator here holds Day-1 data and knows nothing about it. Hand
            # it to the carryover machinery, which closes it at the Day-2
            # exit_time, and end the chain -- there is no room for another
            # re-entry before the square-off.
            if (self.strategy_type == "btst"
                    and reentry_result["entry_datetime"].date() > day_df["trade_date"].iloc[0].date()):
                reentry_result.update({
                    "status": "HELD_OVERNIGHT",
                    "exit_datetime": None, "exit_price": None,
                    "underlying_exit_price": None, "exit_reason": None, "pnl": None,
                    "quantity_multiplier": QUANTITY * lot_size,
                    "_trade_date": reentry_result["entry_datetime"].date(),
                    # It fills on Day 2 but belongs to the trade that opened on
                    # Day 1 -- report it under that day, as AlgoTest does.
                    "_chain_date": day_df["trade_date"].iloc[0].date(),
                    "is_reentry": True, "reentry_mode": mode,
                })
                new_legs.append(reentry_result)
                break

            reentry_result = evaluator(effective_leg_meta, reentry_result, day_df)
            if reentry_result.get("status") == "EXIT_DONE":
                direction = 1 if reentry_result["position"] == "BUY" else -1
                reentry_result["quantity_multiplier"] = QUANTITY * lot_size
                reentry_result["pnl"] = round(
                    (reentry_result["exit_price"] - reentry_result["entry_price"]) * QUANTITY * lot_size * direction, 2
                )
            elif reentry_result.get("status") == "HELD_OVERNIGHT":
                # FIX: mark trade_date so process_day_btst Phase-1 can find/close
                # this leg the next day, same as a normal HELD_OVERNIGHT leg.
                reentry_result["_trade_date"] = reentry_result["entry_datetime"].date()

            reentry_result["is_reentry"] = True
            reentry_result["reentry_mode"] = mode
            new_legs.append(reentry_result)
            prev_result = reentry_result

            if lazy_leg_meta is not None:
                current_leg_meta = lazy_leg_meta
                remaining_sl_reentries = int(current_leg_meta.get("reentry_sl_value")) if current_leg_meta.get("is_reentry_sl") else 0
                remaining_target_reentries = int(current_leg_meta.get("reentry_target_value")) if current_leg_meta.get("is_reentry_target") else 0

        return new_legs


    @staticmethod
    def _is_spot_bullish(leg_meta: dict, position_type: str) -> bool:
        """True when the leg gains as the UNDERLYING rises: long calls and
        short puts. UNDERLYING_* SL/target levels must sit on the losing/
        winning side of this spot exposure -- which depends on option type
        AND position, not position alone (a SELL PE loses when spot FALLS,
        so its underlying stoploss is BELOW entry spot)."""
        return (leg_meta.get("option_type") == "CE") == (position_type == "BUY")


    def _calc_target_price(self, leg_meta: dict, entry_price: float, underlying_entry_price: float, position_type: str):
        if not leg_meta.get("is_target"):
            return None
        target_type = leg_meta.get("target_type")
        target_value = leg_meta.get("target_value")
        # Premium: BUY profits as premium rises, SELL as it falls.
        direction = 1 if position_type == "BUY" else -1
        # Spot: favorable direction follows the leg's spot exposure.
        spot_direction = 1 if self._is_spot_bullish(leg_meta, position_type) else -1

        if target_type == "POINTS":
            return self._round_to_tick(entry_price + direction * target_value)
        elif target_type == "PERCENT":
            return self._round_to_tick(entry_price * (1 + direction * target_value / 100))
        elif target_type == "MTM":
            return self._round_to_tick(target_value / (QUANTITY * leg_meta.get("lot_size", 1)))
        elif target_type == "UNDERLYING_POINTS":
            return round(underlying_entry_price + spot_direction * target_value, 2)
        elif target_type == "UNDERLYING_PERCENT":
            return round(underlying_entry_price * (1 + spot_direction * target_value / 100), 2)

        logger.warning(f"Leg {leg_meta['leg_number']}: unsupported target_type '{target_type}'")
        return None


    def _round_to_tick(self, price: float) -> float:
        """Snap a PREMIUM level to a tradeable tick. A PERCENT target of
        482.30 x 1.95 = 940.485 is not a price anyone can be filled at;
        AlgoTest uses 940.50. Only premium levels get this -- UNDERLYING_*
        levels are index values and are left alone."""
        return round(round(price / self.TICK_SIZE) * self.TICK_SIZE, 2)


    def _calc_stoploss_price(self, leg_meta: dict, entry_price: float, underlying_entry_price: float, position_type: str):
        if not leg_meta.get("is_stoploss"):
            return None
        stoploss_type = leg_meta.get("stoploss_type")
        stoploss_value = leg_meta.get("stoploss_value")
        # Stoploss direction is the mirror image of target direction.
        direction = -1 if position_type == "BUY" else 1
        spot_direction = -1 if self._is_spot_bullish(leg_meta, position_type) else 1

        if stoploss_type == "POINTS":
            return self._round_to_tick(entry_price + direction * stoploss_value)
        elif stoploss_type == "PERCENT":
            return self._round_to_tick(entry_price * (1 + direction * stoploss_value / 100))
        elif stoploss_type == "MTM":
            return self._round_to_tick(stoploss_value / (QUANTITY * leg_meta.get("lot_size", 1)))
        elif stoploss_type == "UNDERLYING_POINTS":
            return round(underlying_entry_price + spot_direction * stoploss_value, 2)
        elif stoploss_type == "UNDERLYING_PERCENT":
            return round(underlying_entry_price * (1 + spot_direction * stoploss_value / 100), 2)

        logger.warning(f"Leg {leg_meta['leg_number']}: unsupported stoploss_type '{stoploss_type}'")
        return None


    def _calc_trailing_stoploss_series(self, leg_meta: dict, entry_price: float, stoploss_price, position_type: str, close: np.ndarray):
        if not leg_meta.get("is_trail_sl") or stoploss_price is None:
            return stoploss_price

        stoploss_type = leg_meta.get("stoploss_type")
        if stoploss_type in ("UNDERLYING_POINTS", "UNDERLYING_PERCENT"):
            leg_number = leg_meta["leg_number"]
            if leg_number not in self._trail_skip_warned:
                self._trail_skip_warned.add(leg_number)
                logger.warning(
                    f"Leg {leg_number}: is_trail_sl=True is ignored because "
                    f"stoploss_type={stoploss_type} -- trailing steps are defined "
                    f"on the instrument premium, not on the underlying."
                )
            return stoploss_price

        trail_sl_type = leg_meta.get("trail_sl_type")
        instrument_moves = leg_meta.get("instrument_moves")
        stoploss_moves = leg_meta.get("stoploss_moves")

        if trail_sl_type is None or not instrument_moves or stoploss_moves is None:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: is_trail_sl=True but trail_sl_type/"
                f"instrument_moves/stoploss_moves missing -- skipping trailing"
            )
            return stoploss_price

        if trail_sl_type == "POINTS":
            step_move = instrument_moves
            step_gain = stoploss_moves
        elif trail_sl_type == "PERCENT":
            step_move = round(entry_price * instrument_moves / 100, 2)
            step_gain = round(stoploss_price * stoploss_moves / 100, 2)
        else:
            logger.warning(f"Leg {leg_meta['leg_number']}: unsupported trail_sl_type '{trail_sl_type}'")
            return stoploss_price

        if not step_move or step_move <= 0:
            return stoploss_price

        if position_type == "BUY":
            best_so_far = np.maximum.accumulate(close)
            favorable_move = best_so_far - entry_price
            direction = 1
        else:
            best_so_far = np.minimum.accumulate(close)
            favorable_move = entry_price - best_so_far
            direction = -1

        favorable_move = np.clip(favorable_move, a_min=0, a_max=None)
        steps = np.floor(favorable_move / step_move)

        return stoploss_price + direction * steps * step_gain


    @staticmethod
    def _target_hit_mask(high: np.ndarray, low: np.ndarray, underlying_high: np.ndarray, underlying_low: np.ndarray, target_price: float, target_type: str, position_type: str, spot_bullish: bool) -> np.ndarray:
        if target_type in ("POINTS", "PERCENT", "MTM"):
            return high >= target_price if position_type == "BUY" else low <= target_price
        elif target_type in ("UNDERLYING_POINTS", "UNDERLYING_PERCENT"):
            return underlying_high >= target_price if spot_bullish else underlying_low <= target_price


    @staticmethod
    def _stoploss_hit_mask(high: np.ndarray, low: np.ndarray, underlying_high: np.ndarray, underlying_low: np.ndarray, stoploss_price: float, stoploss_type: str, position_type: str, spot_bullish: bool) -> np.ndarray:
        if stoploss_type in ("POINTS", "PERCENT", "MTM"):
            return low <= stoploss_price if position_type == "BUY" else high >= stoploss_price
        elif stoploss_type in ("UNDERLYING_POINTS", "UNDERLYING_PERCENT"):
            return underlying_low <= stoploss_price if spot_bullish else underlying_high >= stoploss_price


    @staticmethod
    def _underlying_exit_fill(level, underlying_open, underlying_high, underlying_low,
                              exit_idx, gap_fill, close_fill, breach_above):
        """Fill price for an exit triggered by the UNDERLYING (the
        UNDERLYING_POINTS / UNDERLYING_PERCENT stop and target types).

        Two cases, and they fill at different prices:

          * the spot crossed the level DURING the bar. The option price at the
            crossing instant is unknowable inside a 1-minute bar, so use the
            bar close.
          * the spot had ALREADY passed the level when the bar opened. Nothing
            could have filled at the level, so the exit takes `gap_fill`,
            which the caller sets to the bar's open, or to its adverse
            extreme for a held-overnight BTST leg on the Day-2 first candle
            (see _check_sl_target_hit).

        Which case applies is decided by the spot's OPEN, not by whether the
        whole bar sits beyond the level. The whole-bar test is only an
        approximation of this and a single tick defeats it: on 2026-01-27 the
        spot opened at 81,252.20, already past an 81,248.59 target, then
        wicked to 81,248.51 -- 0.08 below -- so the bar was no longer wholly
        beyond and the exit mis-filled at the close.

        Measured against AlgoTest over 2024-2026: of the underlying stops the
        whole-bar test still got wrong, 36 of 39 are fixed by reading the
        open, and the underlying_open fallback below keeps the old behaviour
        on data built before that column existed.
        """
        if underlying_open is None:
            gapped = (underlying_low[exit_idx] >= level if breach_above
                      else underlying_high[exit_idx] <= level)
        else:
            gapped = (underlying_open[exit_idx] >= level if breach_above
                      else underlying_open[exit_idx] <= level)
        return gap_fill if gapped else close_fill


    def _check_sl_target_hit(self, leg_meta, leg_result, leg_series, start_idx=0, day_first_mask=None):
        entry_price = leg_result["entry_price"]
        underlying_entry_price = leg_result.get("underlying_entry_price")
        position_type = leg_result.get("position") or leg_meta["position_type"]

        target_price = self._calc_target_price(leg_meta, entry_price, underlying_entry_price, position_type)
        stoploss_price = self._calc_stoploss_price(leg_meta, entry_price, underlying_entry_price, position_type)
        leg_result["target_price"] = target_price
        leg_result["stoploss_price"] = stoploss_price

        series = leg_series.iloc[start_idx:]
        if series.empty:
            return None

        close = series["close"].to_numpy()
        high = series["high"].to_numpy()
        low = series["low"].to_numpy()
        bar_open = series["open"].to_numpy()

        if "underlying_high" in series.columns:
            underlying_high = series["underlying_high"].to_numpy()
            underlying_low = series["underlying_low"].to_numpy()
        else:
            underlying_high = underlying_low = series["underlying_price"].to_numpy()

        # Present only on data built with the spot's open (see
        # _underlying_exit_fill); None falls back to the whole-bar test.
        underlying_open = (
            series["underlying_open"].to_numpy()
            if "underlying_open" in series.columns else None
        )

        trailing_stoploss_price = self._calc_trailing_stoploss_series(
            leg_meta, entry_price, stoploss_price, position_type, close
        )

        spot_bullish = self._is_spot_bullish(leg_meta, position_type)
        target_hit_mask = (
            self._target_hit_mask(high, low, underlying_high, underlying_low, target_price, leg_meta.get("target_type"), position_type, spot_bullish)
            if target_price is not None
            else np.zeros(len(close), dtype=bool)
        )
        stoploss_hit_mask = (
            self._stoploss_hit_mask(high, low, underlying_high, underlying_low, trailing_stoploss_price, leg_meta.get("stoploss_type"), position_type, spot_bullish)
            if stoploss_price is not None
            else np.zeros(len(close), dtype=bool)
        )
        hit_mask = target_hit_mask | stoploss_hit_mask

        if not hit_mask.any():
            return None

        exit_idx = int(hit_mask.argmax())
        exit_row = series.iloc[exit_idx]

        candle_open = float(bar_open[exit_idx])
        target_gapped_open = (
            target_hit_mask[exit_idx]
            and leg_meta.get("target_type") in ("POINTS", "PERCENT", "MTM")
            and (candle_open >= target_price if position_type == "BUY" else candle_open <= target_price)
        )
        underlying_fill = float(close[exit_idx])
        # Gap-through fill: the bar OPENED already past the level, so the level
        # itself was never available. Regimes:
        #   * an intraday gap bar fills at the bar's open, the first print --
        #     matches AlgoTest (verified 47/47 on 2026 underlying stops).
        #   * a BTST position held overnight whose FIRST monitored Day-2
        #     candle (the second candle of the day, label 09:17, or
        #     delay_restart_time when is_delay_restart is on) opens through
        #     its stop or target:
        #       - delay-restart ON : fill at that candle's adverse extreme --
        #         a BUY sells at the low, a SELL buys back at the high.
        #       - delay-restart OFF: fill at that candle's OPEN, its first
        #         print (the 09:16 opening candle is never judged).
        gap_fill = candle_open
        # A carry-day's FIRST monitored candle: BTST identifies it as the
        # first bar of its single Day-2 series; positional monitors many days
        # in one series, so the caller marks every later-day first bar via
        # day_first_mask (aligned to leg_series before start_idx slicing).
        if day_first_mask is not None:
            overnight_gap_candle = bool(day_first_mask[start_idx + exit_idx])
        else:
            overnight_gap_candle = (
                self.strategy_type == "btst"
                and exit_idx == 0
                and pd.Timestamp(leg_result["entry_datetime"]).date() < exit_row["datetime_utc"].date()
            )
        if overnight_gap_candle and self.is_delay_restart:
            gap_fill = float(low[exit_idx]) if position_type == "BUY" else float(high[exit_idx])

        if target_hit_mask[exit_idx] and (target_gapped_open or not stoploss_hit_mask[exit_idx]):
            exit_reason = "TARGET_HIT"
            if leg_meta.get("target_type") in ("POINTS", "PERCENT", "MTM"):
                exit_fill_price = gap_fill if target_gapped_open else float(target_price)
            else:
                exit_fill_price = self._underlying_exit_fill(
                    target_price, underlying_open, underlying_high, underlying_low,
                    exit_idx, gap_fill, underlying_fill, breach_above=spot_bullish
                )
        else:
            exit_reason = "STOPLOSS_HIT"
            level = float(
                trailing_stoploss_price[exit_idx]
                if isinstance(trailing_stoploss_price, np.ndarray)
                else trailing_stoploss_price
            )
            if leg_meta.get("stoploss_type") in ("POINTS", "PERCENT", "MTM"):
                gapped = candle_open <= level if position_type == "BUY" else candle_open >= level
                exit_fill_price = gap_fill if gapped else level
            else:
                exit_fill_price = self._underlying_exit_fill(
                    level, underlying_open, underlying_high, underlying_low,
                    exit_idx, gap_fill, underlying_fill, breach_above=not spot_bullish
                )

        return exit_row, exit_reason, round(exit_fill_price, 2)

   
    def select_strike(self, leg_meta: dict, leg_chain: pd.DataFrame):
        """Dispatches to the strike-selection function matching
        strike_criteria. A None result means no contract; the reason is left
        in _strike_miss_status for the caller's status field."""
        self._strike_miss_status = "STRIKE_NOT_FOUND"
        strike_criteria = leg_meta.get("strike_criteria")

        if strike_criteria == "based on points":
            return self._select_strike_based_on_points(leg_meta, leg_chain)
        elif strike_criteria == "closest premium":
            return self._select_strike_closest_premium(leg_meta, leg_chain)
        elif strike_criteria == "premium range":
            return self._select_strike_premium_range(leg_meta, leg_chain)
        elif strike_criteria == "atm percentage":
            return self._select_strike_percentage_of_atm(leg_meta, leg_chain)

        logger.warning(f"Unsupported strike_criteria: {strike_criteria}")
        return None


    @staticmethod
    def _strike_ladder_step(strikes: np.ndarray) -> int:
        """The listed strike interval implied by `strikes`: the GCD of the
        gaps between them.

        GCD rather than the smallest or the most common gap, because strikes
        that have not traded leave holes in the observed ladder -- a run of
        gaps like 100/200/500 still implies a 100-point ladder. Measured
        across the whole data tree this returns 100 for the near expiries and
        500 for the far-dated ones (which genuinely list only 500s), and
        never a spurious sub-100 value.
        """
        if strikes.size < 2:
            return BacktestEngine._FALLBACK_STRIKE_STEP
        gaps = np.diff(strikes)
        gaps = gaps[gaps > 0]
        if gaps.size == 0:
            return BacktestEngine._FALLBACK_STRIKE_STEP
        return int(np.gcd.reduce(gaps)) or BacktestEngine._FALLBACK_STRIKE_STEP


    def _select_strike_based_on_points(self, leg_meta: dict, leg_chain: pd.DataFrame):
        atm_strike = leg_meta.get("atm_strike", 0)

        if leg_chain.empty:
            logger.warning(f"Leg {leg_meta['leg_number']}: empty chain snapshot")
            return None

        strikes = np.unique(leg_chain["strike"].to_numpy().astype(np.int64))
        step = self._strike_ladder_step(strikes)
        spot = float(leg_chain["underlying_price"].iloc[0])
        atm = int(round(spot / step) * step)

        if atm_strike in (0, "0", "ATM"):
            target_strike, moneyness_type = atm, "ATM"
        else:
            moneyness_type, _, offset_str = str(atm_strike).partition("-")
            moneyness_type = moneyness_type.strip().upper()
            offset = int(offset_str) if offset_str.strip().isdigit() else 1

            if moneyness_type not in ("ITM", "OTM"):
                logger.warning(f"Leg {leg_meta['leg_number']}: unrecognized atm_strike '{atm_strike}'")
                return None

            inward = -1 if leg_meta["option_type"] == "CE" else 1
            direction = inward if moneyness_type == "ITM" else -inward
            target_strike = atm + direction * offset * step

        row = leg_chain.loc[leg_chain["strike"] == target_strike]
        if not row.empty:
            selected = row.iloc[0].copy()
        else:
            selected = self._first_print_row(leg_chain, target_strike)
            if selected is None:
                logger.warning(
                    f"Leg {leg_meta['leg_number']}: {atm_strike} resolves to strike "
                    f"{target_strike} (ATM {atm}, ladder step {step}) which never "
                    f"trades today -- no bar to enter on"
                )
                return None

        # The snapshot labels moneyness by strike-vs-spot, so the ladder ATM
        # reads as ITM/OTM whenever spot sits off the strike. Report what was
        # asked for instead, and leave the row's own price/distance columns
        # untouched.
        selected["moneyness"] = moneyness_type
        return selected


    def _first_print_row(self, leg_chain: pd.DataFrame, target_strike: int):
        """A chain row for a ladder strike that is listed but has not printed
        yet at the entry minute.

        The as-of snapshot can only carry a contract forward once it has
        traded, so a strike that is silent at the entry minute has no row at
        all, and the leg used to be dropped as STRIKE_NOT_FOUND. AlgoTest,
        working from a quote feed, still enters it -- and on 41 of the 52 such
        cases in 2024 its entry price is exactly this contract's FIRST print
        of the day. So fall back to that first bar, filled at its OPEN (the
        first traded price) and stamped at the entry minute.

        This reads a price from later in the session: it stands in for the
        quote a live feed would have shown at the entry minute. Only the
        ATM/ITM/OTM ladder uses it. The premium-based criteria must not --
        they match ON the price, so a not-yet-happened number would let them
        pick the strike itself with hindsight.
        """
        day_df = self._snapshot_day_df
        if day_df is None or leg_chain.empty:
            return None

        reference = leg_chain.iloc[0]
        snapshot_time = reference["datetime_utc"]
        bars = day_df.loc[
            (day_df["strike"] == target_strike)
            & (day_df["option_type"] == reference["option_type"])
            & (day_df["expiration_date"] == reference["expiration_date"])
            & (day_df["datetime_utc"] > snapshot_time)
        ]
        if bars.empty:
            return None

        spot = float(reference["underlying_price"])
        row = bars.loc[bars["datetime_utc"].idxmin()].copy()
        row["close"] = float(row["open"])
        row["datetime_utc"] = snapshot_time
        row["trade_time"] = reference["trade_time"]
        row["underlying_price"] = spot
        row["distance_from_underlying"] = abs(float(target_strike) - spot)
        return row


    def _recently_priced(self, leg_chain: pd.DataFrame, leg_meta: dict) -> pd.DataFrame:
        """Narrows a chain to contracts that printed recently.

        Only for the premium-based criteria. ATM/ITM/OTM selection keys off
        the strike ladder, so it just needs a contract to exist; matching on
        `close` instead means an option that last traded hours ago can win
        on a premium nobody could have got. Falls back to the full chain
        when nothing is recent -- a stale match still beats dropping the leg,
        and the warning says which happened.
        """
        if "price_age_minutes" not in leg_chain.columns or leg_chain.empty:
            return leg_chain
        fresh = leg_chain.loc[leg_chain["price_age_minutes"] <= self.PREMIUM_MAX_PRICE_AGE_MINUTES]
        if fresh.empty:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: no contract on this expiry traded within "
                f"{self.PREMIUM_MAX_PRICE_AGE_MINUTES}min of the entry -- matching premium "
                f"against last traded prices up to "
                f"{leg_chain['price_age_minutes'].min():.0f}min old"
            )
            return leg_chain
        return fresh


    def _select_strike_closest_premium(self, leg_meta: dict, leg_chain: pd.DataFrame):
        premium_value = leg_meta.get("premium_value")

        if premium_value is None:
            logger.warning(f"Leg {leg_meta['leg_number']}: strike_criteria='Closest Premium' requires premium_value")
            return None

        if leg_chain.empty:
            return None

        premium_value = float(premium_value)
        tolerance = premium_value * self.PREMIUM_MATCH_TOLERANCE

        leg_chain = self._recently_priced(leg_chain, leg_meta)
        premium_distance = (leg_chain["close"] - premium_value).abs()
        closest_index = premium_distance.idxmin()
        if premium_distance.loc[closest_index] <= tolerance:
            return leg_chain.loc[closest_index]

        # Nothing priced near the request has printed yet. This is the thin
        # morning chain: on an expiry day BTST trades NEXT week's series, and
        # at 09:20 that series may have one or two deep-ITM prints -- on
        # 2024-05-31 "closest to 40" among {865} bought the 865 contract.
        # Rather than take whatever exists, wait for a contract within
        # tolerance to print and enter at that minute (no look-ahead: the
        # entry is stamped when the price became available).
        return self._wait_for_premium_match(leg_meta, leg_chain, premium_value, tolerance)


    def _wait_for_premium_match(self, leg_meta: dict, leg_chain: pd.DataFrame,
                                premium_value: float, tolerance: float):
        """First bar, within PREMIUM_MATCH_WAIT_MINUTES of the entry minute and
        before the entry-day cutoff, on which a contract of the leg's expiry
        and type printed within `tolerance` of `premium_value`. Returns that
        bar as the strike row (its datetime is the entry time), or None with
        _strike_miss_status = NO_PREMIUM_MATCH.

        One vectorised pass over the day frame, and only on the rare miss
        path -- the common case returns from the snapshot above untouched.
        """
        day_df = self._snapshot_day_df
        reference = leg_chain.iloc[0]
        snapshot_time = reference["datetime_utc"]
        if day_df is None:
            self._strike_miss_status = "NO_PREMIUM_MATCH"
            return None

        window_end = snapshot_time + pd.Timedelta(minutes=self.PREMIUM_MATCH_WAIT_MINUTES)
        candidates = day_df.loc[
            (day_df["option_type"] == reference["option_type"])
            & (day_df["expiration_date"] == reference["expiration_date"])
            & (day_df["datetime_utc"] > snapshot_time)
            & (day_df["datetime_utc"] <= window_end)
            & (day_df["trade_time"] <= self._monitor_until(self.entry_day_cutoff))
            & ((day_df["close"] - premium_value).abs() <= tolerance)
        ]
        if candidates.empty:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: no {reference['option_type']} on "
                f"{pd.Timestamp(reference['expiration_date']).date()} printed within "
                f"{self.PREMIUM_MATCH_TOLERANCE:.0%} of premium {premium_value:g} in the "
                f"{self.PREMIUM_MATCH_WAIT_MINUTES} min after {_hms(_secs(snapshot_time))} "
                f"-- NO_PREMIUM_MATCH"
            )
            self._strike_miss_status = "NO_PREMIUM_MATCH"
            return None

        # Earliest qualifying minute; if several contracts qualify on that
        # minute, the one nearest the request.
        first_time = candidates["datetime_utc"].min()
        at_first = candidates.loc[candidates["datetime_utc"] == first_time]
        row = at_first.loc[(at_first["close"] - premium_value).abs().idxmin()].copy()
        logger.info(
            f"Leg {leg_meta['leg_number']}: premium {premium_value:g} not available at "
            f"{_hms(_secs(snapshot_time))} (nearest {float(leg_chain['close'].loc[(leg_chain['close'] - premium_value).abs().idxmin()]):.2f}); "
            f"entered {row['ticker']} @ {float(row['close']):.2f} at {_hms(_secs(first_time))}"
        )
        return row


    def _select_strike_premium_range(self, leg_meta: dict, leg_chain: pd.DataFrame):
        """Selects a strike whose premium (close price) falls within
        [lower_range, upper_range]."""

        lower = leg_meta.get("lower_range")
        upper = leg_meta.get("upper_range")

        if lower is None or upper is None:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: strike_criteria='Premium Range' "
                f"requires lower_range and upper_range"
            )
            return None

        if lower > upper:
            lower, upper = upper, lower

        if leg_chain.empty:
            return None

        leg_chain = self._recently_priced(leg_chain, leg_meta)
        in_range = leg_chain.loc[(leg_chain["close"] >= lower) & (leg_chain["close"] <= upper)]

        if in_range.empty:
            # No strike's premium falls inside the range -- fall back to
            # whichever strike's premium is nearest to the range bounds,
            # rather than dropping the leg's entry entirely.
            clipped = leg_chain["close"].clip(lower, upper)
            distance = (leg_chain["close"] - clipped).abs()
            closest_index = distance.idxmin()
            logger.warning(
                f"Leg {leg_meta['leg_number']}: no strike premium within range "
                f"[{lower}, {upper}] -- falling back to nearest available premium"
            )
            return leg_chain.loc[closest_index]

        if len(in_range) == 1:
            return in_range.iloc[0]

        if leg_meta["position_type"] == "SELL":
            best_index = in_range["close"].idxmax()
        else:
            best_index = in_range["close"].idxmin()

        return in_range.loc[best_index]


    def _select_strike_percentage_of_atm(self, leg_meta: dict, leg_chain: pd.DataFrame):
        """Calculation: Selected Strike = ATM Strike +/- (percentage% of ATM Strike)
        If exact strike not found in chain, selects closest available strike."""

        operator = leg_meta.get("strike_sign")
        percentage_value = leg_meta.get("multiplier_percentage")

        if operator is None or percentage_value is None:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: strike_criteria='ATM Percentage' "
                f"requires strike_sign (+/-) and multiplier_percentage"
            )
            return None

        if operator not in ("+", "-"):
            logger.warning(
                f"Leg {leg_meta['leg_number']}: invalid strike_sign '{operator}' "
                f"(valid: '+' or '-')"
            )
            return None

        percentage_value = float(percentage_value)

        atm_rows = leg_chain.loc[leg_chain["moneyness"] == "ATM"]
        if atm_rows.empty:
            logger.warning(f"Leg {leg_meta['leg_number']}: no ATM strike found in chain snapshot")
            return None

        atm_strike = float(atm_rows.iloc[0]["strike"])
        percentage_offset = atm_strike * percentage_value / 100.0
        direction = 1 if operator == "+" else -1
        target_strike = round(atm_strike + direction * percentage_offset, 2)

        strikes = leg_chain["strike"] if leg_chain["strike"].dtype == float else leg_chain["strike"].astype(float)
        strike_distance = (strikes - target_strike).abs()
        closest_index = strike_distance.idxmin()

        return leg_chain.loc[closest_index]


    def _resolve_momentum_fill(self, leg_meta, day_df, strike_row):
        """Strike is already fixed (strike_row, picked at entry_time). Scans
        that SAME ticker's candles forward from entry_time, looking for the
        first candle where the reference price crosses the momentum trigger
        level. Returns that candle as the actual fill, or None if the
        trigger is never reached before exit_time."""
        momentum_type = leg_meta.get("momentum_type")
        momentum_value = leg_meta.get("momentum_value")

        if momentum_type is None or momentum_value is None:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: is_simple_momentum=True but "
                f"momentum_type/momentum_value missing"
            )
            return None

        is_underlying = str(momentum_type).startswith("UNDERLYING")
        # strike_row comes from _asof_chain_snapshot, so its `close` is the
        # contract's last traded price (the only price knowable at this
        # minute) while its datetime_utc is the snapshot minute itself. The
        # scan below relies on that stamping to never look at a bar from
        # before the strike was selected -- see _asof_chain_snapshot.
        base_price = strike_row["underlying_price"] if is_underlying else strike_row["close"]
        trigger_price = self._calc_momentum_trigger(leg_meta, momentum_type, momentum_value, base_price)
        if trigger_price is None:
            return strike_row  # unsupported momentum_type -- fall back to immediate entry

        ticker = strike_row["ticker"]
        # Strictly AFTER the base bar: base_price IS that bar's close, and the
        # intrabar test below would otherwise fire on the very bar the level
        # was measured from.
        series = day_df.loc[
            (day_df["ticker"] == ticker)
            & (day_df["datetime_utc"] > strike_row["datetime_utc"])
            & (day_df["trade_time"] <= self.entry_day_cutoff)
        ].sort_values("datetime_utc")
        series = self._monitored(series)

        if series.empty:
            return None

        # Momentum fires the moment price TOUCHES the level, so test the bar's
        # extreme in the direction being watched -- not its close, which only
        # sees the level minutes later (or never, on a bar that spikes and
        # retraces). Verified against AlgoTest on Jan 2026: the high/low test
        # reproduces its entry minute 11/11, the close test only 5/11.
        up = str(momentum_type).endswith("_UP")
        if is_underlying:
            extreme_col = "underlying_high" if up else "underlying_low"
            if extreme_col not in series.columns:      # pre-OHLC merged files
                extreme_col = "underlying_price"
        else:
            extreme_col = "high" if up else "low"
        reference = series[extreme_col].to_numpy()

        hit_mask = reference >= trigger_price if up else reference <= trigger_price
        if not hit_mask.any():
            return None

        idx = int(hit_mask.argmax())
        fill_row = series.iloc[idx]

        if is_underlying:
            # The level lives on the index, not on this option, so it says
            # nothing about the premium payable -- fill at the bar's close,
            # as underlying-triggered exits do.
            return fill_row

        # Instrument momentum: the level IS a premium, so that is the fill.
        # A bar that OPENED beyond it gapped through, and the touch happened
        # at the open -- the same rule the premium target/SL exits apply.
        bar_open = float(fill_row["open"])
        gapped = bar_open >= trigger_price if up else bar_open <= trigger_price
        fill_row = fill_row.copy()
        fill_row["close"] = round(bar_open if gapped else float(trigger_price), 2)
        return fill_row


    def _calc_momentum_trigger(self, leg_meta, momentum_type: str, momentum_value: float, base_price: float):
        direction = 1 if str(momentum_type).endswith("_UP") else -1 if str(momentum_type).endswith("_DOWN") else None
        if direction is None:
            logger.warning(f"Leg {leg_meta['leg_number']}: unsupported momentum_type '{momentum_type}'")
            return None

        if momentum_type in ("POINTS_UP", "POINTS_DOWN", "UNDERLYING_POINTS_UP", "UNDERLYING_POINTS_DOWN"):
            return round(base_price + direction * momentum_value, 2)
        if momentum_type in ("PERCENT_UP", "PERCENT_DOWN", "UNDERLYING_PERCENT_UP", "UNDERLYING_PERCENT_DOWN"):
            return round(base_price * (1 + direction * momentum_value / 100), 2)

        logger.warning(f"Leg {leg_meta['leg_number']}: unsupported momentum_type '{momentum_type}'")
        return None


    def _get_range_high_low(self, day_df: pd.DataFrame, range_end, ticker):
        cache_key = (range_end, ticker)
        cached = self._range_cache.get(cache_key)
        if cached is not None:
            return cached

        if ticker is not None:
            series = self._get_ticker_series(day_df, ticker)
            price = series["close"]
        else:
            series = self._get_underlying_series(day_df)
            price = series["underlying_price"]
        trade_time = series["trade_time"]

        lo = np.searchsorted(trade_time, self.entry_time, side="left")
        hi = np.searchsorted(trade_time, range_end, side="right")

        result = (None, None) if lo >= hi else (float(np.max(price[lo:hi])), float(np.min(price[lo:hi])))
        self._range_cache[cache_key] = result
        return result


    def _resolve_range_breakout_fill(self, leg_meta, day_df, strike_row):
        range_end = leg_meta.get("_range_end_parsed")
        if range_end is None:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: range_end_time missing or could not "
                f"be parsed (raw value: '{leg_meta.get('range_end_time')}') -- skipping leg"
            )
            return None
        # POSITIONAL range windows are measured in trading days before
        # expiry and can span several days -- resolved against the active
        # expiry cycle instead of day_df.
        if self.is_positional:
            return self._resolve_range_breakout_fill_positional(leg_meta, strike_row, self._current_cycle, range_end)
        # BTST range window may extend into the NEXT session
        # (range_end_day: "tomorrow"); "today"/absent keeps the same-day window.
        if (self.strategy_type == "btst"
                and str(leg_meta.get("range_end_day", "today")).strip().lower() == "tomorrow"):
            return self._resolve_range_breakout_fill_btst_tomorrow(leg_meta, day_df, strike_row, range_end)
        if range_end <= self.entry_time:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: range_end_time ({leg_meta.get('range_end_time')}) "
                f"is not after entry_time ({_hms(self.entry_time)}) -- skipping leg"
            )
            return None

        raw_range_on = leg_meta.get("range_on")
        range_on = str(raw_range_on).strip().lower()
        if range_on not in ("high", "low"):
            logger.warning(
                f"Leg {leg_meta['leg_number']}: range_on has an invalid value "
                f"'{raw_range_on}' -- must be exactly 'High' or 'Low'. Skipping leg."
            )
            return None

        watch_high = range_on == "high"

        range_breakout_type = str(leg_meta.get("range_breakout_type")).strip().lower()
        if range_breakout_type not in ("underlying", "instrument"):
            logger.warning(
                f"Leg {leg_meta['leg_number']}: unrecognized range_breakout_type "
                f"'{range_breakout_type}' -- defaulting to 'instrument'"
            )
            range_breakout_type = "instrument"
        is_underlying = range_breakout_type == "underlying"
        range_ticker = None if is_underlying else strike_row["ticker"]

        range_high, range_low = self._get_range_high_low(day_df, range_end, range_ticker)
        if range_high is None:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: no candles found in range window "
                f"[{_hms(self.entry_time)} - {leg_meta.get('range_end_time')}] -- skipping leg"
            )
            return None

        trigger_price = range_high if watch_high else range_low

        ticker_series = self._get_ticker_series(day_df, strike_row["ticker"])
        trade_time = ticker_series["trade_time"]

        lo = np.searchsorted(trade_time, range_end, side="right")
        hi = np.searchsorted(trade_time, self._monitor_until(self.entry_day_cutoff), side="right")
        if lo >= hi:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: no candles available between "
                f"range_end_time and the monitoring cutoff for ticker {strike_row['ticker']} -- skipping leg"
            )
            return None

        reference = (ticker_series["underlying_price"] if is_underlying else ticker_series["close"])[lo:hi]
        hit_mask = reference >= trigger_price if watch_high else reference <= trigger_price

        if not hit_mask.any():
            return None

        rel_idx = int(hit_mask.argmax())
        return ticker_series["frame"].iloc[lo + rel_idx]


    def _next_day_frame(self, today):
        """The next trading day's full frame -- from the one-day-ahead
        iterator when aligned, else sliced from the master frame."""
        next_date = self._next_trade_date.get(today)
        if next_date is None:
            return None
        if self._next_day is not None and self._next_day[0] == next_date:
            return self._next_day[1]
        return self.df.loc[self.df["trade_date"] == pd.Timestamp(next_date)]


    def _resolve_range_breakout_fill_btst_tomorrow(self, leg_meta, day_df, strike_row, range_end):
        """BTST range window ending TOMORROW: Day-1 bars from entry_time to
        the close plus Day-2 bars up to range_end_time form the range; the
        breach is scanned on Day 2 between range_end_time and exit_time.
        BTST has no Day 3 -- a Day-2 fill enters AND exits on Day 2 (see
        execute_strategy_btst)."""
        range_on = str(leg_meta.get("range_on")).strip().lower()
        if range_on not in ("high", "low"):
            logger.warning(f"Leg {leg_meta['leg_number']}: invalid range_on {leg_meta.get('range_on')!r} -- skipping leg")
            return None
        if range_end >= self.exit_time:
            logger.warning(
                f"Leg {leg_meta['leg_number']}: range_end_day='tomorrow' needs range_end_time "
                f"({_hms(range_end)}) before exit_time ({_hms(self.exit_time)}) -- no room to enter and exit. Skipping leg."
            )
            return None
        watch_high = range_on == "high"
        is_underlying = str(leg_meta.get("range_breakout_type")).strip().lower() == "underlying"
        ticker = strike_row["ticker"]

        today = day_df["trade_date"].iloc[0].date()
        next_day_df = self._next_day_frame(today)
        if next_day_df is None:
            logger.warning(f"Leg {leg_meta['leg_number']}: range ends tomorrow but no next trading day loaded -- skipping leg")
            return None

        col = "underlying_price" if is_underlying else "close"
        if is_underlying:
            ref1 = day_df.drop_duplicates(subset="datetime_utc", keep="first")
            ref2 = next_day_df.drop_duplicates(subset="datetime_utc", keep="first")
        else:
            ref1 = day_df.loc[day_df["ticker"] == ticker]
            ref2 = next_day_df.loc[next_day_df["ticker"] == ticker]

        window_values = np.concatenate([
            ref1.loc[
                (ref1["trade_time"] >= self.entry_time)
                & (ref1["trade_time"] <= self.day1_market_close), col
            ].to_numpy(),
            ref2.loc[ref2["trade_time"] <= range_end, col].to_numpy(),
        ])
        if len(window_values) == 0:
            logger.warning(f"Leg {leg_meta['leg_number']}: no candles in the two-day range window -- skipping leg")
            return None
        trigger_price = float(np.max(window_values)) if watch_high else float(np.min(window_values))

        scan = next_day_df.loc[
            (next_day_df["ticker"] == ticker)
            & (next_day_df["trade_time"] > range_end)
            & (next_day_df["trade_time"] <= self._monitor_until(self.exit_time))
        ].sort_values("datetime_utc")
        if scan.empty:
            return None
        reference = (scan["underlying_price"] if is_underlying else scan["close"]).to_numpy()
        hit_mask = reference >= trigger_price if watch_high else reference <= trigger_price
        if not hit_mask.any():
            return None
        return scan.iloc[int(hit_mask.argmax())]


    def _resolve_reentry(self, leg_meta: dict, mode: str, prev_result: dict, day_df: pd.DataFrame):
        """Resolve re-entry after SL/TGT hit for RE_ASAP / RE_ASAP_REVERSE /
        RE_COST / RE_COST_REVERSE / RE_MOMENTUM / RE_MOMENTUM_REVERSE /
        LAZY_LEG.

        LAZY_LEG is handled separately, before the generic reverse/
        position_type logic below -- a lazy leg specifies its OWN
        position_type (it's a full leg definition, see the "Create New
        Lazy Leg" modal), so there's no parent position to flip."""
        if mode == "LAZY_LEG":
            return self._reentry_lazy_leg(leg_meta, prev_result, day_df)

        reverse = mode.endswith("_REVERSE")
        position_type = self._flip_position(leg_meta["position_type"]) if reverse else leg_meta["position_type"]

        if mode in ("RE_ASAP", "RE_ASAP_REVERSE"):
            return self._reentry_asap(leg_meta, position_type, prev_result, day_df, mode)
        if mode in ("RE_COST", "RE_COST_REVERSE"):
            return self._reentry_at_cost(leg_meta, position_type, prev_result, day_df, mode)
        if mode in ("RE_MOMENTUM", "RE_MOMENTUM_REVERSE"):
            return self._reentry_momentum(leg_meta, position_type, prev_result, day_df, mode)

        logger.warning(f"Leg {leg_meta['leg_number']}: unsupported reentry mode '{mode}'")
        return None


    def _reentry_asap(self, leg_meta: dict, position_type: str, prev_result: dict, day_df: pd.DataFrame, mode: str):
        """RE ASAP / RE ASAP (Reverse): re-enter immediately in the NEW ATM
        strike at market price, at (or right after) the previous exit."""
        chain_snapshot = self._get_chain_snapshot_at(day_df, prev_result["exit_datetime"])
        if chain_snapshot is None:
            return None

        leg_chain = self._filter_leg_chain(chain_snapshot, leg_meta)
        if leg_chain.empty:
            return None

        strike_row = self.select_strike(leg_meta, leg_chain)
        if strike_row is None:
            return None

        return self._build_entry_result(leg_meta, position_type, strike_row, strike_row, is_reentry=True, reentry_mode=mode)


    def _reentry_at_cost(self, leg_meta: dict, position_type: str, prev_result: dict, day_df: pd.DataFrame, mode: str):
        """RE COST / RE COST (Reverse): SAME option (ticker unchanged), wait
        for its price to come back to the entry price of the attempt that
        just exited, then re-enter there."""
        ticker = prev_result["ticker"]
        return_price = float(prev_result["entry_price"])

        series = day_df.loc[
            (day_df["ticker"] == ticker)
            & (day_df["datetime_utc"] > prev_result["exit_datetime"])
            & (day_df["trade_time"] <= self.entry_day_cutoff)
        ].sort_values("datetime_utc")
        series = self._monitored(series)

        if series.empty:
            return None

        # The price has "come back to cost" the moment a bar TOUCHES it, so
        # test the bar's range rather than its close, and fill AT the cost --
        # that is the whole point of the mode, and it is what AlgoTest books
        # (its RE_COST entry equals the original entry price to the paisa).
        # Testing the close inside a tolerance band instead filled wherever
        # the bar happened to settle, several points away from the cost.
        low = series["low"].to_numpy()
        high = series["high"].to_numpy()
        bar_open = series["open"].to_numpy()
        close = series["close"].to_numpy()
        touched = (low <= return_price) & (high >= return_price)

        # ...or it GAPPED over the level: on one side at the previous close,
        # the other at this open, never trading it. A resting order fills at
        # the first available price, the open -- the same gap-through rule the
        # premium SL/target exits use. Overnight gaps make this the norm for
        # BTST: on 2026-01-29 the cost sat at 112.60, Day 1 closed above it
        # and Day 2 opened at 95.05, which is where AlgoTest fills.
        prev_close = np.concatenate(([float(prev_result["exit_price"])], close[:-1]))
        gapped = (prev_close - return_price) * (bar_open - return_price) < 0

        hit_mask = touched | gapped
        if not hit_mask.any():
            return None

        idx = int(hit_mask.argmax())
        fill_row = series.iloc[idx].copy()
        fill_row["close"] = round(
            return_price if touched[idx] else float(bar_open[idx]), 2
        )
        return self._build_entry_result(leg_meta, position_type, prev_result, fill_row, is_reentry=True, reentry_mode=mode)


    def _reentry_momentum(self, leg_meta: dict, position_type: str, prev_result: dict, day_df: pd.DataFrame, mode: str):
        """RE MOMENTUM / RE MOMENTUM (Reverse): new ATM strike, then apply
        the leg's OWN Simple Momentum settings (reusing _resolve_momentum_fill
        unchanged) before entering. If the leg doesn't have Simple Momentum
        enabled, this behaves exactly like RE ASAP / RE ASAP Reverse, per spec."""
        chain_snapshot = self._get_chain_snapshot_at(day_df, prev_result["exit_datetime"])
        if chain_snapshot is None:
            return None

        leg_chain = self._filter_leg_chain(chain_snapshot, leg_meta)
        if leg_chain.empty:
            return None

        strike_row = self.select_strike(leg_meta, leg_chain)
        if strike_row is None:
            return None

        if leg_meta.get("is_simple_momentum"):
            fill_row = self._resolve_momentum_fill(leg_meta, day_df, strike_row)
            if fill_row is None:
                return None
        else:
            fill_row = strike_row

        return self._build_entry_result(leg_meta, position_type, strike_row, fill_row, is_reentry=True, reentry_mode=mode)


    def _reentry_lazy_leg(self, leg_meta: dict, prev_result: dict, day_df: pd.DataFrame):
        lazy_leg_config = leg_meta.get("lazy_leg")
        if not lazy_leg_config:
            logger.warning(f"Leg {leg_meta['leg_number']}: LAZY_LEG re-entry configured but no lazy_leg definition present")
            return None

        lazy_leg_meta = self._prepare_lazy_leg_meta(leg_meta, lazy_leg_config)

        chain_snapshot = self._get_chain_snapshot_at(day_df, prev_result["exit_datetime"])
        if chain_snapshot is None:
            return None

        leg_chain = self._filter_leg_chain(chain_snapshot, lazy_leg_meta)
        if leg_chain.empty:
            return None

        strike_row = self.select_strike(lazy_leg_meta, leg_chain)
        if strike_row is None:
            return None

        if lazy_leg_meta.get("is_simple_momentum"):
            fill_row = self._resolve_momentum_fill(lazy_leg_meta, day_df, strike_row)
            if fill_row is None:
                return None
        else:
            fill_row = strike_row

        entry_result = self._build_entry_result(
            lazy_leg_meta, lazy_leg_meta["position_type"], strike_row, fill_row, is_reentry=True, reentry_mode="LAZY_LEG",
        )
        entry_result["_lazy_leg_meta"] = lazy_leg_meta
        return entry_result


    def _prepare_lazy_leg_meta(self, parent_leg_meta: dict, lazy_leg_config: dict) -> dict:
        return self._prepare_nested_leg_meta(parent_leg_meta, lazy_leg_config)


    def _get_chain_snapshot_at(self, day_df: pd.DataFrame, reference_datetime):
        """Get option chain snapshot at or after reference_datetime."""
        candidates = day_df.loc[day_df["datetime_utc"] >= reference_datetime, "datetime_utc"]
        if candidates.empty:
            return None
        return self._asof_chain_snapshot(day_df, candidates.min())


    def _asof_chain_snapshot(self, day_df: pd.DataFrame, snapshot_time) -> pd.DataFrame:
        """The tradeable chain as of `snapshot_time`.

        Bars exist only for minutes a contract actually printed, so an
        exact-minute slice of day_df is NOT the chain -- it is only the
        contracts that happened to trade in that one minute. Taken
        literally it corrupts strike selection two ways: a contract that
        was quiet that minute vanishes (the leg dies as NO_CHAIN_DATA),
        and the `moneyness` column -- precomputed per minute over whatever
        rows exist -- can crown a strike hundreds of points away as ATM
        purely because it was the only one to print. Both were real: on
        2024-01-19 the 71800 PE was quiet at 09:30 and the 72000 PE, 155
        points from spot, was labeled ATM and traded.

        So carry each contract's last trade forward: one row per ticker at
        its most recent bar, restamped to `snapshot_time` and re-measured
        against the spot at `snapshot_time`. Prices stay real -- only
        their timestamp moves -- which is how an LTP-driven chain behaves.
        Exits are unaffected: they scan this contract's actual bars, so a
        stop/target still only fires on a price that genuinely printed.

        Limits, all inherent to trade-only data. Only today's bars are
        carried, so an entry in the first minutes of the session has little
        history to draw on and degrades toward the old exact-minute
        behaviour. A strike that has not traded at all today cannot be
        conjured, so ATM falls back to the nearest strike that HAS traded.
        And premium-based strike_criteria match on a last traded price that
        may be old -- unlike ATM selection, which only needs the strike to
        exist, they are sensitive to how stale that price is.
        """
        snapshot_time = pd.Timestamp(snapshot_time)
        # Kept so the ladder selector can reach a listed strike that has not
        # printed yet -- see _first_print_row.
        self._snapshot_day_df = day_df
        cached = self._snapshot_cache.get(snapshot_time)
        if cached is not None:
            return cached

        rows = day_df.loc[day_df["datetime_utc"] <= snapshot_time]
        if rows.empty:
            return day_df.iloc[0:0]

        snapshot = (
            rows.sort_values("datetime_utc", kind="stable")
                .drop_duplicates("ticker", keep="last")
                .copy()
        )
        spot_rows = day_df.loc[day_df["datetime_utc"] == snapshot_time, "underlying_price"]
        spot = float(spot_rows.iloc[0]) if not spot_rows.empty else float(
            rows["underlying_price"].iloc[-1]
        )

        snapshot["price_age_minutes"] = (
            (snapshot_time - snapshot["datetime_utc"]).dt.total_seconds() / 60.0
        )

        snapshot["datetime_utc"] = snapshot_time
        snapshot["trade_time"] = _secs(snapshot_time)
        snapshot["underlying_price"] = spot
        snapshot["distance_from_underlying"] = (snapshot["strike"] - spot).abs()

        is_itm = np.where(
            snapshot["option_type"] == "CE",
            snapshot["strike"] < spot,
            snapshot["strike"] > spot,
        )
        snapshot["moneyness"] = np.where(is_itm, "ITM", "OTM")
        # observed=True: option_type is categorical, and the default would
        # emit a row for every unobserved category combination.
        atm_idx = snapshot.groupby(
            ["expiration_date", "option_type"], sort=False, observed=True
        )["distance_from_underlying"].idxmin()
        snapshot.loc[atm_idx, "moneyness"] = "ATM"

        self._snapshot_cache[snapshot_time] = snapshot
        return snapshot
       

    def _get_ticker_series(self, day_df: pd.DataFrame, ticker: str):
        """Sorted numpy arrays for one ticker on the current day, cached
        so repeated legs/re-entries scanning the same contract don't
        re-filter day_df from scratch."""
        cached = self._ticker_series_cache.get(ticker)
        if cached is not None:
            return cached

        rows = day_df.loc[day_df["ticker"] == ticker]
        result = {
            "trade_time": rows["trade_time"].to_numpy(),
            "close": rows["close"].to_numpy(),
            "underlying_price": rows["underlying_price"].to_numpy(),
            "frame": rows,
        }
        self._ticker_series_cache[ticker] = result
        return result


    def _get_underlying_series(self, day_df: pd.DataFrame):
        if self._underlying_series_cache is not None:
            return self._underlying_series_cache

        dedup = day_df.drop_duplicates(subset="datetime_utc", keep="first")
        result = {
            "trade_time": dedup["trade_time"].to_numpy(),
            "underlying_price": dedup["underlying_price"].to_numpy(),
        }
        self._underlying_series_cache = result
        return result


    def _apply_overall_risk_management(self, day_df: pd.DataFrame, result: dict) -> dict:
        has_sl = bool(self.strategy.get("is_strategy_sl"))
        has_target = bool(self.strategy.get("is_strategy_target"))

        if not has_sl and not has_target:
            return result

        active_legs = [
            leg for leg in result["legs"]
            if leg.get("status") in ("ENTRY_DONE", "EXIT_DONE", "HELD_OVERNIGHT")
        ]
        if not active_legs:
            return result

        if self.strategy_type != "btst":
            # Positional hands in an already session-masked multi-day frame
            # (entry day from entry_time, carry days from the delay-restart
            # start, exit day up to exit_time), so its time cutoff must be a
            # no-op -- the frame IS the window (the later close bounds every
            # session). Intraday keeps exit_time.
            cutoff = constant.MARKET_CLOSE_SECS if self.is_positional else self.exit_time
            return self._run_overall_risk_cycles(
                day_df, result, active_legs, has_sl, has_target, cutoff=cutoff
            )
            
        today_date = day_df["trade_date"].iloc[0].date() if not day_df.empty else None

        carryover_legs = [
            leg for leg in active_legs
            if today_date is not None and leg["entry_datetime"].date() < today_date
        ]
        carryover_ids = {id(leg) for leg in carryover_legs}
        fresh_legs = [leg for leg in active_legs if id(leg) not in carryover_ids]

        if carryover_legs:
            # The carryover is yesterday's trade; today's fresh legs enter
            # AFTER it is squared off and are a separate trade, so its breach
            # must not cancel them (cancel_later_entries=False).
            result = self._run_overall_risk_cycles(
                day_df, result, carryover_legs, has_sl, has_target, cutoff=self.exit_time,
                cancel_later_entries=False,
            )

        if fresh_legs:
            result = self._run_overall_risk_cycles(
                day_df, result, fresh_legs, has_sl, has_target, cutoff=self.day1_market_close
            )
        return result


    def _run_overall_risk_cycles(self, day_df: pd.DataFrame, result: dict, active_legs: list,
                                  has_sl: bool, has_target: bool, cutoff,
                                  cancel_later_entries: bool = True) -> dict:
        remaining_sl_reentries = (
            int(self.strategy.get("overall_reentry_sl_value"))
            if self.strategy.get("is_overall_reentry_sl") else 0
        )
        remaining_target_reentries = (
            int(self.strategy.get("overall_reentry_target_value"))
            if self.strategy.get("is_overall_reentry_target") else 0
        )

        cycle = 0
        while True:
            cycle += 1

            breach = self._find_overall_breach(day_df, active_legs, has_sl, has_target, cutoff)

            if breach is None:
                break  # combined MTM never breached this cycle

            breach_datetime, breach_reason, breach_mtm = breach

            self._truncate_legs_at_overall_breach(
                result, active_legs, day_df, breach_datetime, breach_reason, cancel_later_entries
            )

            if self.strategy_type == "btst":
                for leg_result in active_legs:
                    if leg_result.get("status") == "EXIT_DONE":
                        for held_key, held_leg in list(self.held_from_previous_day.items()):
                            if held_leg is leg_result:
                                del self.held_from_previous_day[held_key]

            combined_pnl = round(sum(
                leg.get("pnl") or 0.0
                for leg in active_legs
                if leg.get("status") == "EXIT_DONE"
                and leg.get("exit_datetime") == breach_datetime
            ), 2)

            result.setdefault("overall_exits", []).append({
                "cycle": cycle,
                "exit_datetime": breach_datetime,
                "exit_reason": breach_reason,
                "combined_pnl": combined_pnl,
            })

            if breach_reason == "OVERALL_STOPLOSS":
                if remaining_sl_reentries <= 0:
                    break
                remaining_sl_reentries -= 1
                mode = self.strategy.get("overall_reentry_sl_type", "RE_ASAP")
            else:
                if remaining_target_reentries <= 0:
                    break
                remaining_target_reentries -= 1
                mode = self.strategy.get("overall_reentry_target_type", "RE_ASAP")

            if mode not in OVERALL_REENTRY_MODES:
                logger.warning(f"Unsupported overall reentry mode '{mode}'")
                break

            # active_legs are the positions just closed by this breach -- a
            # *_REVERSE mode re-enters on the opposite side of those.
            new_legs = self._reenter_all_legs(mode, breach_datetime, day_df, active_legs)
            if not new_legs:
                break

            if self.strategy_type == "btst":
                for rl in new_legs:
                    rl["is_held_overnight"] = (rl.get("status") == "HELD_OVERNIGHT")
                    if rl.get("status") == "HELD_OVERNIGHT":
                        rl["_trade_date"] = rl["entry_datetime"].date()
                        rl_key = f"leg_{rl['leg']}_{rl['entry_datetime'].isoformat()}"
                        self.held_from_previous_day[rl_key] = rl

            result["legs"].extend(new_legs)
            active_legs = new_legs

        return result
    
    
    def _overall_threshold_series(self, entry_value: np.ndarray, has_sl: bool, has_target: bool):
        """(sl_threshold, target_threshold) as per-bar arrays.

        POINTS/MTM are absolute, so they come out constant. PERCENT is a share
        of the capital currently in the position, which is why it has to track
        `entry_value` bar by bar rather than being fixed up front: Simple
        Momentum staggers leg entries, so the position -- and therefore the
        threshold -- grows as legs join. Fixing it from the full leg set let a
        leg that had not entered yet raise the bar it was not part of, pushing
        the exit later (AlgoTest closes on the legs open at that instant).

        The value is money, matching combined_mtm (priced x QUANTITY x
        lot_size); summing raw premium points made it ~20x too small.
        """
        def build(threshold_type, value):
            if not has_sl and not has_target:
                return None
            if threshold_type in ("PERCENT", "TOTAL_PREMIUM_PERCENT") and value is not None:
                return np.abs(entry_value) * abs(value) / 100.0
            scalar = self._calc_overall_threshold(threshold_type, value, 0.0)
            return None if scalar is None else np.full(len(entry_value), scalar, dtype=float)

        sl_threshold = build(
            self.strategy.get("strategy_sl_type"), self.strategy.get("strategy_sl_value")
        ) if has_sl else None
        target_threshold = build(
            self.strategy.get("strategy_target_type"), self.strategy.get("strategy_target_value")
        ) if has_target else None
        return sl_threshold, target_threshold


    def _calc_overall_threshold(self, threshold_type, value, total_entry_value: float):
        """'POINTS'/'MTM'   -> absolute combined threshold, taken as given.
        'PERCENT'/'TOTAL_PREMIUM_PERCENT' -> % of the combined ENTRY VALUE of
        all legs (premium x QUANTITY x lot_size), so the result is money and
        comparable with combined_mtm."""
        if threshold_type is None or value is None:
            return None
        if threshold_type in ("POINTS", "MTM"):
            return abs(value)
        elif threshold_type in ("PERCENT", "TOTAL_PREMIUM_PERCENT"):
            return round(abs(total_entry_value) * value / 100, 2)

        logger.warning(f"Unsupported overall SL/target type '{threshold_type}'")
        return None


    def _calc_overall_trailing_sl_series(self, combined_mtm: np.ndarray, sl_threshold):
        if not self.strategy.get("is_overall_trail_sl") or sl_threshold is None:
            return sl_threshold

        trail_sl_type = self.strategy.get("overall_trail_sl_type")
        instrument_moves = self.strategy.get("overall_instrument_move")
        stoploss_moves = self.strategy.get("overall_stoploss_move")

        if trail_sl_type is None or not instrument_moves or stoploss_moves is None:
            logger.warning(
                "is_overall_trail_sl=True but overall_trail_sl_type/"
                "overall_instrument_move/overall_stoploss_move missing -- "
                "skipping overall trailing"
            )
            return sl_threshold

        # MTM behaves like POINTS here: both give the step and the lock as
        # absolute amounts ("every 1000 of profit, tighten the stop by 200"),
        # and combined_mtm is already money. Without MTM in this branch the
        # entire overall-trailing block was skipped as unsupported.
        if trail_sl_type in ("POINTS", "MTM"):
            step_move = instrument_moves
            step_gain = stoploss_moves
        elif trail_sl_type == "PERCENT":
            step_move = np.round(sl_threshold * instrument_moves / 100, 2)
            step_gain = np.round(sl_threshold * stoploss_moves / 100, 2)
        else:
            logger.warning(f"Unsupported overall_trail_sl_type '{trail_sl_type}'")
            return sl_threshold

        step_move = np.asarray(step_move, dtype=float)
        if not (step_move > 0).any():
            return sl_threshold

        best_so_far = np.maximum.accumulate(combined_mtm)
        favorable_move = np.clip(best_so_far, a_min=0, a_max=None)
        steps = np.floor(np.divide(favorable_move, step_move, out=np.zeros(len(favorable_move)), where=step_move > 0))

        return np.clip(sl_threshold - steps * step_gain, a_min=0, a_max=None)


    def _find_overall_breach(self, day_df: pd.DataFrame, active_legs: list, has_sl: bool, has_target: bool, cutoff):
        if not active_legs:
            return None

        start_dt = min(leg["entry_datetime"] for leg in active_legs)
        tickers = {leg["ticker"] for leg in active_legs}

        subset = day_df.loc[
            (day_df["ticker"].isin(tickers))
            & (day_df["datetime_utc"] >= start_dt)
            & (day_df["trade_time"] <= self._monitor_until(cutoff))
        ]
        if subset.empty:
            return None

        # observed=True: ticker is categorical -- without it the pivot would
        # grow a column for EVERY ticker in the whole loaded range.
        pivot = subset.pivot_table(index="datetime_utc", columns="ticker", values="close",
                                   aggfunc="last", observed=True)
        pivot = pivot.sort_index().ffill()

        combined_mtm = pd.Series(0.0, index=pivot.index)
        # Capital in the position bar by bar -- a leg only counts once it has
        # entered, so a PERCENT threshold grows as staggered legs join.
        entry_value = pd.Series(0.0, index=pivot.index)
        today_date = day_df["trade_date"].iloc[0].date() if not day_df.empty else None

        for leg in active_legs:
            if leg["ticker"] not in pivot.columns:
                continue

            direction = 1 if leg["position"] == "BUY" else -1
            lot_size = self._lot_size_by_leg.get(leg["leg"], 1)
            price_series = pivot[leg["ticker"]]
            
            if leg.get("status") == "EXIT_DONE" and leg.get("exit_datetime") is not None:
                # Leg already exited - freeze P&L at exit price
                price_series = price_series.where(price_series.index <= leg["exit_datetime"], leg["exit_price"])
            elif leg.get("status") == "HELD_OVERNIGHT":
                # Leg is held overnight - continues to contribute live prices (Day-2)
                pass

            leg_contribution = (direction * (price_series - leg["entry_price"]) * QUANTITY * lot_size)
            leg_contribution = leg_contribution.where(pivot.index > leg["entry_datetime"], 0.0)
            combined_mtm = combined_mtm + leg_contribution
            entry_value = entry_value + pd.Series(
                leg["entry_price"] * QUANTITY * lot_size, index=pivot.index
            ).where(pivot.index >= leg["entry_datetime"], 0.0)

        # BTST Day 2: the carried leg is judged as part of its whole trade --
        # add the Day-1 siblings' realised P&L and their premium (once per
        # trade; see _tag_overnight_legs_with_trade_totals).
        seen_trades = set()
        for leg in active_legs:
            trade_key = leg.get("_trade_key")
            if trade_key is None or trade_key in seen_trades:
                continue
            seen_trades.add(trade_key)
            combined_mtm = combined_mtm + leg.get("_trade_closed_pnl", 0.0)
            entry_value = entry_value + leg.get("_trade_closed_entry_value", 0.0)

        live = combined_mtm.notna()
        combined_mtm = combined_mtm[live]
        entry_value = entry_value[live]
        if combined_mtm.empty:
            return None

        values = combined_mtm.to_numpy()
        timestamps = combined_mtm.index.to_numpy()

        sl_threshold, target_threshold = self._overall_threshold_series(
            entry_value.to_numpy(), has_sl, has_target
        )

        trailing_sl_threshold = (
            self._calc_overall_trailing_sl_series(values, sl_threshold)
            if sl_threshold is not None else None
        )

        sl_hit_mask = values <= -trailing_sl_threshold if trailing_sl_threshold is not None else np.zeros(len(values), dtype=bool)
        target_hit_mask = values >= target_threshold if target_threshold is not None else np.zeros(len(values), dtype=bool)
        # Nothing can breach while the position is empty -- before the first
        # leg opens both the MTM and a PERCENT threshold are 0, and 0 >= 0
        # would read as an instant target hit.
        has_position = entry_value.to_numpy() > 0
        hit_mask = (sl_hit_mask | target_hit_mask) & has_position

        if not hit_mask.any():
            return None

        idx = int(hit_mask.argmax())
        reason = "OVERALL_STOPLOSS" if sl_hit_mask[idx] else "OVERALL_TARGET"
        return pd.Timestamp(timestamps[idx]), reason, round(float(values[idx]), 2)


    def _truncate_legs_at_overall_breach(self, result: dict, active_legs: list, day_df: pd.DataFrame,
                                         breach_datetime, breach_reason: str,
                                         cancel_later_entries: bool = True) -> None:
        """Once the overall SL/target fires, the strategy is flat as of the
        breach candle: every leg still open is force-closed there, and any
        entry that would only have happened AFTER the breach (delayed
        momentum / range-breakout fills, per-leg re-entries) is CANCELLED
        outright -- no fresh leg may enter once the overall exit has
        triggered. Only legs spawned by an OVERALL re-entry cycle trade on
        after this instant (they arrive as the next cycle's active_legs and
        are judged against that cycle's own breach).

        cancel_later_entries=False limits the cancellation to the legs of
        this cycle: a BTST carryover closing on Day 2 must leave that day's
        fresh position (a different trade, entered after the square-off)
        untouched."""
        active_ids = {id(leg) for leg in active_legs}

        cancelled_ids = set()
        for leg_result in active_legs:
            entry_dt = leg_result.get("entry_datetime")
            if entry_dt is not None and entry_dt > breach_datetime:
                cancelled_ids.add(id(leg_result))

        kept_legs = []
        for leg_result in result["legs"]:
            if id(leg_result) in cancelled_ids:
                continue
            entry_dt = leg_result.get("entry_datetime")
            if (cancel_later_entries and entry_dt is not None and entry_dt > breach_datetime
                    and id(leg_result) not in active_ids):
                continue
            kept_legs.append(leg_result)
        result["legs"] = kept_legs

        # A cancelled BTST leg may already be registered for overnight
        # carryover -- drop it there too, it never entered.
        if cancelled_ids and self.strategy_type == "btst":
            for held_key, held_leg in list(self.held_from_previous_day.items()):
                if id(held_leg) in cancelled_ids:
                    del self.held_from_previous_day[held_key]

        exit_row_cache = {}
        for leg_result in active_legs:
            if id(leg_result) in cancelled_ids:
                continue

            if leg_result.get("exit_datetime") is not None:
                if leg_result["exit_datetime"] <= breach_datetime:
                    continue

            ticker = leg_result["ticker"]
            if ticker not in exit_row_cache:
                candles = day_df.loc[
                    (day_df["ticker"] == ticker) & (day_df["datetime_utc"] <= breach_datetime)
                ].sort_values("datetime_utc")
                exit_row_cache[ticker] = candles.iloc[-1] if not candles.empty else None

            exit_row = exit_row_cache[ticker]
            if exit_row is None:
                continue

            direction = 1 if leg_result["position"] == "BUY" else -1
            lot_size = self._lot_size_by_leg.get(leg_result["leg"], 1)
            leg_result["exit_datetime"] = exit_row["datetime_utc"]
            leg_result["exit_price"] = round(float(exit_row["close"]), 2)
            leg_result["underlying_exit_price"] = self._underlying_at(exit_row)
            leg_result["exit_reason"] = breach_reason
            leg_result["status"] = "EXIT_DONE"
            leg_result["is_held_overnight"] = False  
            leg_result["quantity_multiplier"] = QUANTITY * lot_size
            leg_result["pnl"] = round((leg_result["exit_price"] - leg_result["entry_price"]) * QUANTITY * lot_size * direction, 2)


    def _reenter_all_legs(self, mode: str, breach_datetime, day_df: pd.DataFrame,
                          exited_legs: list | None = None) -> list:
        chain_snapshot = self._get_chain_snapshot_at(day_df, breach_datetime)
        if chain_snapshot is None:
            return []

        reverse = mode.endswith("_REVERSE")
        held_position = {
            leg["leg"]: leg["position"]
            for leg in (exited_legs or [])
            if leg.get("leg") is not None and leg.get("position") is not None
        }
        new_legs = []

        for leg_meta in self.legs_meta:
            base_leg_meta = self._effective_leg_meta(leg_meta)
            lot_size = base_leg_meta.get("lot_size", 1)
            leg_chain = self._filter_leg_chain(chain_snapshot, base_leg_meta)
            if leg_chain.empty:
                continue

            strike_row = self.select_strike(base_leg_meta, leg_chain)
            if strike_row is None:
                continue

            previous = held_position.get(base_leg_meta["leg_number"], base_leg_meta["position_type"])
            position_type = self._flip_position(previous) if reverse else previous

            if mode.startswith("RE_MOMENTUM") and base_leg_meta.get("is_simple_momentum"):
                fill_row = self._resolve_momentum_fill(base_leg_meta, day_df, strike_row)
                if fill_row is None:
                    continue
            else:
                fill_row = strike_row

            entry_result = self._build_entry_result(
                base_leg_meta, position_type, strike_row, fill_row, is_reentry=True, reentry_mode=f"OVERALL_{mode}",
            )

            if self.strategy_type == "btst":
                entry_result["status"] = "HELD_OVERNIGHT"
                entry_result["exit_datetime"] = None
                entry_result["exit_price"] = None
                entry_result["underlying_exit_price"] = None
                entry_result["exit_reason"] = None
                entry_result["quantity_multiplier"] = QUANTITY * lot_size
                entry_result["pnl"] = None
                entry_result["is_held_overnight"] = True
                entry_result["_trade_date"] = entry_result["entry_datetime"].date()
            else:
                exit_eval_meta = base_leg_meta
                if reverse:
                    exit_eval_meta = dict(base_leg_meta)
                    exit_eval_meta["position_type"] = position_type

                entry_result = self.evaluate_leg_exit(exit_eval_meta, entry_result, day_df)

                if entry_result.get("status") == "EXIT_DONE":
                    direction = 1 if entry_result["position"] == "BUY" else -1
                    entry_result["quantity_multiplier"] = QUANTITY * lot_size
                    entry_result["pnl"] = round(
                        (entry_result["exit_price"] - entry_result["entry_price"]) * QUANTITY * lot_size * direction, 2
                    )
                else:
                    entry_result["pnl"] = None
                entry_result["is_held_overnight"] = False

            entry_result["is_reentry"] = True
            entry_result["reentry_mode"] = f"OVERALL_{mode}"
            new_legs.append(entry_result)

        return new_legs


    def _flip_position(self, position_type: str) -> str:
        return "SELL" if position_type == "BUY" else "BUY"