"""Live alert-only orchestration. One worker owns the market feed and serial signal pipeline."""
import asyncio, logging
from datetime import datetime,timezone
import pandas as pd
from sqlalchemy.orm import sessionmaker
from .market_data.upstox_client import UpstoxClient
from .market_data.websocket_manager import WebsocketManager
from .market_data.protobuf_decoder import decode_market_data_packet
from .market_data.candle_builder import CandleBuilder
from .market_data.models import Candle
from .market_data.gap_repair import merge_candle_history, parse_upstox_candles
from .market_data.universe import Universe
from .strategies.orb_gap import ORBGapStrategy
from .strategies.indicators import relative_volume, session_vwap
from .strategies.momentum_explosion import MomentumExplosionStrategy
from .engines import EngineManager, MomentumExplosionEngine, HybridCallPutEngine
from .strategies.signal_suite import SignalSuite
from .strategies.hybrid_call_put import HybridCallPutStrategy, HybridConfig
from .signals.coordinator import SignalCoordinator
from .signals.arbiter import SignalArbiter
from .actors.shadow_runtime import ShadowActorRegistry
from .risk.stop_loss import structural_stop
from .risk.targets import calculate_levels
from .alerts.formatter import format_signal, format_hybrid_signal
from .database.repositories import SignalRepository
from .database.models import TradeRow,SignalRow,SignalEventRow,OutboxRow,ModuleStateRow,RiskLevelRow
from sqlalchemy import update
from .signals.models import Signal

from .alerts.delivery_worker import DeliveryWorker
log=logging.getLogger(__name__)

def _build_momentum_strategy(settings):
    """Build the live momentum strategy from the active application settings.

    Keep runtime configuration and the strategy's standalone defaults aligned:
    otherwise values such as MOMENTUM_ADX_MIN and the entry cutoff silently
    diverge between deployment configuration and live evaluation.
    """
    return MomentumExplosionStrategy(
        fast=settings.ema_fast,
        slow=settings.ema_slow,
        atr_period=settings.atr_period,
        lookback=settings.structure_lookback,
        rvol_threshold=settings.relative_volume_threshold,
        atr_expansion=settings.atr_expansion_threshold,
        cutoff=settings.momentum_entry_cutoff,
        cooldown=settings.momentum_cooldown_minutes,
        adx_min=settings.adx_min,
        min_score=settings.momentum_min_score,
        timezone_name=settings.timezone,
        params={
            "option_max_spread_pct": getattr(settings, "option_max_spread_pct", 2.0),
            "option_min_volume": getattr(settings, "option_min_volume", 1000),
            "option_min_open_interest": getattr(settings, "option_min_open_interest", 5000),
        },
    )


class LiveRuntime:
    def __init__(self,settings,engine,universe_path=None):
        self.settings=settings; self.engine=engine; self.Session=sessionmaker(bind=engine,expire_on_commit=False)
        self.universe=Universe(universe_path or settings.universe_path); self.universe.validate(); self.client=None; self.ws=None; self.tasks=[]; self.running=False
        self.one=CandleBuilder(1); self.five=CandleBuilder(5); self.one_hist={}; self.hist={}; self.day_refs={}; self.open_ranges={}; self.orb_done=set()
        self._repair_lock=asyncio.Lock(); self.repair_blocked_keys=set()
        self.warmup_blocked_keys=set(); self.suite_warmup_blocked_keys=set()
        self.session_context_blocked_keys=set()
        self.hydrated_unprocessed_five={}
        self._diagnostic_window_end=None
        self.strategy_diagnostics={"ORB_GAP":{},"MOMENTUM_EXPLOSION":{},"HYBRID_CALL_PUT":{},"ARBITER":{}}
        self.option_tasks=set(); self.option_enrichment_semaphore=asyncio.Semaphore(2)
        self.orb=ORBGapStrategy(settings.orb_range_minutes,settings.orb_entry_cutoff,settings.gap_min_pct,settings.orb_min_quality_score)
        self.momentum=_build_momentum_strategy(settings)
        self.momentum_engine = MomentumExplosionEngine(
            self.momentum, enabled=getattr(settings, "enable_momentum_explosion_engine", True)
        )
        self.engine_manager=EngineManager([self.momentum_engine])
        self.signal_suite=SignalSuite(
            settings.ema_fast, settings.ema_slow, settings.adx_min,
            getattr(settings, "signal_suite_rvol_min", 1.5),
            getattr(settings, "signal_suite_cooldown_minutes", 30),
            settings.momentum_entry_cutoff, settings.timezone,
        )
        self.hybrid=HybridCallPutStrategy(HybridConfig(
            enable_put=bool(getattr(settings,"enable_put",False)),
            enable_call=bool(getattr(settings,"enable_call",False)),
            adx_min=getattr(settings,"hybrid_adx_min",30.0),
            rsi_put_min=getattr(settings,"rsi_put_min",35.0), rsi_put_max=getattr(settings,"rsi_put_max",50.0),
            rsi_call_min=getattr(settings,"rsi_call_min",55.0), rsi_call_max=getattr(settings,"rsi_call_max",62.0),
            ema_gap_max_pct=getattr(settings,"ema_gap_max_pct",0.05), atr_pct_max=getattr(settings,"atr_pct_max",0.40),
            vwap_dist_max_pct_call=getattr(settings,"vwap_dist_max_pct_call",0.30),
            vwap_dist_tier_pct=getattr(settings,"vwap_dist_tier_pct",0.30),
            rvol_min_call=getattr(settings,"rvol_min_call",1.0), rvol_tier_min=getattr(settings,"rvol_tier_min",1.0),
            window_start=getattr(settings,"window_start","10:00"), window_end=getattr(settings,"window_end","14:00"),
            sl_atr_mult=getattr(settings,"hybrid_sl_atr_mult",1.5), tp_atr_mult=getattr(settings,"hybrid_tp_atr_mult",3.0),
            exit_time=getattr(settings,"hybrid_exit_time","15:15"),
            cooldown_minutes=getattr(settings,"hybrid_cooldown_minutes",30), paper_mode=True,
        ), settings.timezone)
        self.hybrid_call_guarded=False
        self.engine_manager.register(HybridCallPutEngine(
            self.hybrid,
            enabled=bool(getattr(settings, "enable_hybrid_engine", True)
                         and (getattr(settings, "enable_put", False) or getattr(settings, "enable_call", False))),
        ))
        self.option_expiry_cache={}
        self.option_contract_cache={}
        self.coordinator=SignalCoordinator()
        self.signal_arbiter=SignalArbiter()
        # Best-effort shadow observers; never authoritative for signals or alerts.
        self.shadow_actors=ShadowActorRegistry(mailbox_size=256,max_symbols=max(1,len(self.universe.instruments)))
    def _angel_mode(self):
        return getattr(self.settings, "market_data_provider", "upstox") == "angel"

    async def _prepare_feed_instruments_angel(self):
        """Angel-only: resolve index futures and the Angel token map from the scrip master."""
        from datetime import date, datetime
        from zoneinfo import ZoneInfo
        from .market_data.angel.instrument_map import AngelInstrumentMap
        from .market_data.angel.scrip_master import load_scrip_master

        symbols = [r["symbol"] for r in self.universe.instruments if r.get("segment") == "NSE_EQ"]
        http = await self.session.client()
        data = await load_scrip_master(http, symbols)
        today = datetime.now(ZoneInfo(self.settings.timezone)).date()
        futures = {}
        for r in data["rows"]:
            if r.get("exch_seg") == "NFO" and r.get("instrumenttype") == "FUTIDX":
                try:
                    exp = datetime.strptime(str(r["expiry"]).title(), "%d%b%Y").date()
                except ValueError:
                    continue
                name = str(r["name"]).upper()
                if exp >= today and (name not in futures or exp < futures[name][0]):
                    futures[name] = (exp, r)
        self.index_future_by_symbol = {}
        self.signal_instruments = []
        self.spot_reference_instruments = []
        for original in self.universe.instruments:
            row = dict(original)
            if row.get("segment") == "NSE_INDEX":
                hit = futures.get(row["symbol"])
                if not hit:
                    raise RuntimeError(f"Current-month index future missing: {row['symbol']}")
                exp, fut = hit
                self.spot_reference_instruments.append(dict(original))
                row["spot_instrument_key"] = original["instrument_key"]
                row["instrument_key"] = f"NSE_FO|{fut['token']}"
                row["segment"] = "NSE_FO"
                row["instrument_type"] = "FUTIDX"
                row["future_expiry"] = exp.isoformat()
                self.index_future_by_symbol[row["symbol"]] = {"instrument_key": row["instrument_key"], "expiry": exp.isoformat()}
            self.signal_instruments.append(row)
        self.feed_instruments = self.signal_instruments + self.spot_reference_instruments
        self.signal_instrument_by_key = {r["instrument_key"]: r for r in self.signal_instruments}
        self.signal_instrument_by_symbol = {r["symbol"]: r for r in self.signal_instruments}
        self.spot_reference_keys = {r["instrument_key"] for r in self.spot_reference_instruments}
        self.latest_ticks = {}
        self.angel_map = AngelInstrumentMap.build(data["rows"], self.feed_instruments, today=today)
        self.client.configure(self.angel_map, self.universe.instruments, data["opts"])
        self.client.spot_lookup = lambda key: (
            getattr(self.latest_ticks.get(key), "price", None))
        log.info("Angel feed instruments resolved: %d tokens; index futures=%s",
                 len(self.angel_map.by_token), self.index_future_by_symbol)

    async def _prepare_feed_instruments(self):
        """Use current-month FUTIDX for index signals while retaining spot references."""
        if self._angel_mode():
            return await self._prepare_feed_instruments_angel()
        from datetime import datetime
        from zoneinfo import ZoneInfo
        from .market_data.instrument_master import InstrumentMaster

        raw = await self.client.instrument_master("NSE")
        futures = InstrumentMaster().resolve_current_month_index_futures(
            raw, today=datetime.now(ZoneInfo(self.settings.timezone)).date()
        )
        self.index_future_by_symbol = futures
        self.signal_instruments = []
        self.spot_reference_instruments = []
        for original in self.universe.instruments:
            row = dict(original)
            if row.get("segment") == "NSE_INDEX":
                future = futures.get(row["symbol"])
                if not future:
                    raise RuntimeError(f"Current-month index future missing: {row['symbol']}")
                self.spot_reference_instruments.append(dict(original))
                row["spot_instrument_key"] = original["instrument_key"]
                row["instrument_key"] = future["instrument_key"]
                row["segment"] = "NSE_FO"
                row["instrument_type"] = "FUTIDX"
                row["future_expiry"] = future["expiry"]
            self.signal_instruments.append(row)
        self.feed_instruments = self.signal_instruments + self.spot_reference_instruments
        self.signal_instrument_by_key = {
            row["instrument_key"]: row for row in self.signal_instruments
        }
        self.signal_instrument_by_symbol = {
            row["symbol"]: row for row in self.signal_instruments
        }
        self.spot_reference_keys = {
            row["instrument_key"] for row in self.spot_reference_instruments
        }
        self.latest_ticks = {}
        log.info(
            "Index signal feeds resolved to current-month futures: %s",
            {symbol: item["instrument_key"] for symbol, item in futures.items()},
        )

    async def start(self):
        if self._angel_mode():
            from .market_data.angel.login import AngelSession
            from .market_data.angel.client import AngelClient
            cfg = self.settings
            self.session = AngelSession(cfg.angel_api_key, cfg.angel_client_code, cfg.angel_password, cfg.angel_totp_secret)
            if not self.session.configured():
                raise RuntimeError('Angel One credentials missing')
            await self.session.ensure()
            self.client = AngelClient(self.session)
        else:
            if not self.settings.upstox_access_token: raise RuntimeError('UPSTOX_ACCESS_TOKEN missing')
            self.client=UpstoxClient(self.settings.upstox_access_token)
        await self._prepare_feed_instruments()
        self.shadow_actors.start()
        if self._angel_mode():
            from .market_data.angel.subscription_manager import SubscriptionManager, PRIORITY_A, MODE_QUOTE
            from .market_data.angel.websocket_manager import AngelWebsocketManager
            subs = SubscriptionManager(max_tokens=self.settings.angel_max_subscriptions)
            for exch, token in self.angel_map.by_token:
                subs.add(exch, token, PRIORITY_A, MODE_QUOTE)
            subs.reconcile()  # fail fast if priority-A set exceeds the account limit
            self.ws = AngelWebsocketManager(
                self.session, subs, self.angel_map, self.on_tick,
                before_connect=self._repair_after_reconnect,
                stale_seconds=self.settings.websocket_stale_seconds,
                signal_stale_seconds=getattr(self.settings, "signal_tick_max_age_seconds", 5),
                queue_size=self.settings.angel_queue_size,
                first_packet_timeout=self.settings.angel_first_packet_timeout_seconds,
                pong_timeout=self.settings.angel_pong_timeout_seconds,
            )
        else:
            self.ws=WebsocketManager(
                self.client,[x['instrument_key'] for x in self.feed_instruments],
                decode_market_data_packet,self.on_tick,
                stale_seconds=self.settings.websocket_stale_seconds,
                signal_stale_seconds=getattr(self.settings,"signal_tick_max_age_seconds",5),
                on_snapshot=self.on_snapshot,before_connect=self._repair_after_reconnect
            )
        await self._warmup()
        # Reconcile paper-trade records from earlier sessions before the
        # WebSocket starts. This does not depend on a fresh tick arriving for
        # every symbol after a Render restart.
        self._expire_previous_session_trades()
        self._restore_module_state()
        # A process restart cancels in-flight option enrichment tasks. Release
        # their durable alerts with an explicit unavailable reason; never send
        # the stale "lookup pending" placeholder to Telegram.
        self._recover_interrupted_option_context()
        if self._angel_mode():
            # Angel sends no initial snapshot, so the in-progress bar has no volume baseline: skip it.
            _now = datetime.now(timezone.utc)
            self.one.reset_after_reconnect(_now); self.five.reset_after_reconnect(_now)
        self.tasks=[asyncio.create_task(self.ws.run(),name='angel-feed' if self._angel_mode() else 'upstox-v3-feed'),asyncio.create_task(DeliveryWorker(self.Session,self.settings).run(),name='telegram-outbox')]
        self.running=True
        log.info('Runtime started: universe=%s instruments=%d active_engines=%s reserved_engines=%s',self.universe.version,len(self.feed_instruments),self.engine_manager.active_engine_ids,tuple(x for x in self.engine_manager.registered_engine_ids if x not in self.engine_manager.active_engine_ids))
    async def stop(self):
        self.running=False
        if self.ws:self.ws.stop()
        for t in self.tasks:t.cancel()
        for t in list(self.option_tasks): t.cancel()
        if self.tasks: await asyncio.gather(*self.tasks,return_exceptions=True)
        if self.option_tasks: await asyncio.gather(*list(self.option_tasks),return_exceptions=True)
        self.option_tasks.clear()
        await self.shadow_actors.stop()
        shadow_summary=self.shadow_actors.snapshot(); shadow_summary.pop('actors',None)
        log.info('Shadow actor summary: %s',shadow_summary)
        self._flush_strategy_diagnostics()
        if self.client: await self.client.close()
    async def _repair_after_reconnect(self, now=None):
        """Backfill completed session candles before the feed resumes live subscriptions.

        Historical bars rebuild indicator context but are deliberately not replayed
        through strategy evaluation, preventing stale retroactive Telegram alerts.
        A symbol whose repair request or payload validation fails remains blocked
        from signal processing until a later reconnect repairs it successfully.
        """
        from zoneinfo import ZoneInfo

        now=now or datetime.now(timezone.utc)
        if not self.universe.instruments:
            return
        if not hasattr(self,"session_context_blocked_keys"):
            self.session_context_blocked_keys=set()
        feed_instruments=getattr(self,"feed_instruments",self.universe.instruments)
        async with self._repair_lock:
            semaphore=asyncio.Semaphore(4)
            repaired=0
            failed=[]
            async def repair(inst):
                nonlocal repaired
                key=inst['instrument_key']
                try:
                    async with semaphore:
                        five_response=await self.client.intraday_candles(key,'minutes',5)
                        five_data=five_response.get('data') if isinstance(five_response,dict) else None
                        if not isinstance(five_data,dict) or not isinstance(five_data.get('candles'),list):
                            raise ValueError('Upstox 5m intraday response is missing data.candles')
                        five=parse_upstox_candles(key,five_data['candles'],5,now=now,timezone_name=self.settings.timezone)
                        one=[]
                        if getattr(self.settings, "enable_signal_suite", False) or self.one_hist.get(key):
                            one_response=await self.client.intraday_candles(key,'minutes',1)
                            one_data=one_response.get('data') if isinstance(one_response,dict) else None
                            if not isinstance(one_data,dict) or not isinstance(one_data.get('candles'),list):
                                raise ValueError('Upstox 1m intraday response is missing data.candles')
                            one=parse_upstox_candles(key,one_data['candles'],1,now=now,timezone_name=self.settings.timezone)
                    # Merge by candle timestamp, not only after the newest bar: this
                    # repairs holes inside the retained session as well as the tail.
                    # Exchange history replaces partial live bars for matching times.
                    self.hist[key]=merge_candle_history(self.hist.get(key,[]),five)
                    self._update_session_context(key,five,now)
                    if one or self.one_hist.get(key):
                        self.one_hist[key]=merge_candle_history(self.one_hist.get(key,[]),one)
                    self.repair_blocked_keys.discard(key)
                    self._refresh_previous_close_from_history(key, now)
                    if self.hist.get(key) and self.day_refs.get(key, {}).get('previous_close'):
                        getattr(self,"warmup_blocked_keys",set()).discard(key)
                    if len(self.one_hist.get(key, [])) >= 2:
                        getattr(self,"suite_warmup_blocked_keys",set()).discard(key)
                    repaired+=1
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.repair_blocked_keys.add(key)
                    failed.append(key)
                    log.warning('Candle gap repair failed for %s; signals remain blocked: %s',key,exc)
            await asyncio.gather(*(repair(inst) for inst in feed_instruments))
            completed_at=datetime.now(timezone.utc)
            for inst in feed_instruments:
                key=inst['instrument_key']
                if key not in self.repair_blocked_keys:
                    self._restore_opening_range_from_history(key,completed_at)
            # A cumulative daily volume counter jumps over all trades during a
            # disconnect. Discard the reconnect interval rather than attributing
            # the whole gap to one candle or creating partial OHLCV bars.
            self.one.reset_after_reconnect(completed_at)
            self.five.reset_after_reconnect(completed_at)
            log.info('Reconnect candle repair complete: repaired=%d/%d blocked=%d',repaired,len(feed_instruments),len(failed))

    def _restore_opening_range_from_history(self,key,now):
        """Rebuild today's ORB range and exact 09:15 open from repaired bars."""
        from datetime import time,timedelta
        from zoneinfo import ZoneInfo

        zone=ZoneInfo(self.settings.timezone)
        today=now.astimezone(zone).date()
        session_start=datetime.combine(today,time(9,15),tzinfo=zone)
        range_end=session_start+timedelta(minutes=self.settings.orb_range_minutes)
        today_bars=[]
        for candle in getattr(self,"hist",{}).get(key,[]):
            start=candle.start.astimezone(zone)
            end=candle.end.astimezone(zone)
            if start.date()==today:
                today_bars.append((start,end,candle))
        opening=next((c for start,_,c in today_bars if start.time().replace(tzinfo=None)==time(9,15)),None)
        if opening is not None:
            self.day_refs.setdefault(key,{})['open']=float(opening.open)
        range_bars=sorted(
            [(start,end,c) for start,end,c in today_bars if start>=session_start and end<=range_end],
            key=lambda item:item[0],
        )
        expected=self.settings.orb_range_minutes//5
        expected_starts=[session_start+timedelta(minutes=5*i) for i in range(expected)]
        contiguous_prefix=(
            0<len(range_bars)<=expected
            and [start for start,_,_ in range_bars]==expected_starts[:len(range_bars)]
            and all(end-start==timedelta(minutes=5) for start,end,_ in range_bars)
        )
        self.open_ranges.pop((key,today),None)
        if contiguous_prefix:
            candles=[c for _,_,c in range_bars]
            self.open_ranges[(key,today)]={
                'high':max(float(c.high) for c in candles),
                'low':min(float(c.low) for c in candles),
                'count':len(candles),
            }

    def _refresh_previous_close_from_history(self,key,now):
        """Roll the gap reference forward to the most recent completed prior session."""
        from zoneinfo import ZoneInfo

        local_day=now.astimezone(ZoneInfo(self.settings.timezone)).date()
        prior=[
            candle for candle in self.hist.get(key,[])
            if candle.end.astimezone(ZoneInfo(self.settings.timezone)).date()<local_day
        ]
        if prior:
            latest=max(prior,key=lambda candle:candle.end)
            local_dates={}
            zone=ZoneInfo(self.settings.timezone)
            for candle in prior:
                day=candle.end.astimezone(zone).date()
                local_dates.setdefault(day,[]).append(candle)
            previous_day=max(local_dates)
            day_rows=local_dates[previous_day]
            refs=self.day_refs.setdefault(key,{})
            refs['previous_close']=float(max(day_rows,key=lambda item:item.end).close)
            refs['previous_day_high']=max(float(getattr(item,"high",item.close)) for item in day_rows)
            refs['previous_day_low']=min(float(getattr(item,"low",item.close)) for item in day_rows)

    def _remember_session_open(self,c):
        """Use the actual 09:15 five-minute candle open, never an arbitrary tick."""
        from datetime import time
        from zoneinfo import ZoneInfo

        local=c.start.astimezone(ZoneInfo(self.settings.timezone))
        if local.time().replace(tzinfo=None)==time(9,15):
            blocked=getattr(self,"session_context_blocked_keys",set())
            # A process that started mid-bar must not treat its partial first
            # candle as the official 09:15 open. Intraday hydration supplies it.
            if c.instrument_key not in blocked:
                self.day_refs.setdefault(c.instrument_key,{})['open']=float(c.open)

    async def on_snapshot(self,tick):
        """Seed cumulative-volume baselines from Upstox initial snapshots only."""
        if tick.cumulative_volume is None:
            return
        self.one.seed_cumulative_volume(tick)
        self.five.seed_cumulative_volume(tick)

    async def on_tick(self,tick):
        # Defense in depth: reject non-normal or unknown exchange segments even
        # if this method is invoked by a test, replay, or future alternate feed.
        if self.ws is not None and hasattr(self.ws, "instrument_market_open"):
            if not self.ws.instrument_market_open(tick.instrument_key):
                return
        # Never evaluate or alert on an instrument whose reconnect gap is unresolved.
        if tick.instrument_key in self.repair_blocked_keys:
            return
        # Non-blocking, bounded shadow fan-out. Signal processing below is unchanged.
        self.shadow_actors.submit(tick)
        # Tick-confirmed momentum entries also require the symbol's 5m
        # warmup context; do not let the fast path bypass the candle gate.
        if tick.instrument_key in getattr(self, "warmup_blocked_keys", set()):
            confirmed = []
        else:
            confirmed = self.engine_manager.on_tick(tick, {"timestamp": tick.timestamp})
        for signal in confirmed:
            rows = self.hist.get(tick.instrument_key, [])
            if rows and await self._persist_signal(signal, rows[-1]):
                self.engine_manager.mark_persisted(signal)
        self.latest_ticks[tick.instrument_key] = tick
        self.one.add(tick); self.five.add(tick)
        now=tick.timestamp
        for c in self.one.flush_before(now): self._remember(c,1)
        closed_five=self.five.flush_before(now)
        nifty_key=self.signal_instrument_by_symbol.get("NIFTY",{}).get("instrument_key")
        # Process the NIFTY candle first at each boundary so stock signals never
        # confirm against a stale index candle from the previous 5m interval.
        closed_five.sort(key=lambda candle:(candle.end,0 if candle.instrument_key==nifty_key else 1,candle.instrument_key))
        for c in closed_five: await self._on_five(c)
    def _restore_module_state(self):
        """Restore today's deduplication and Momentum cooldown state after Render restart."""
        from datetime import datetime,timezone
        import json
        from sqlalchemy import select
        from zoneinfo import ZoneInfo
        today=datetime.now(ZoneInfo(self.settings.timezone)).date()
        with self.Session() as s:
            rows=s.scalars(select(SignalRow).where(SignalRow.timestamp>=datetime.combine(today,datetime.min.time(),tzinfo=ZoneInfo(self.settings.timezone)).astimezone(timezone.utc))).all()
            rows=sorted(rows,key=lambda row:(
                row.timestamp.replace(tzinfo=timezone.utc)
                if row.timestamp.tzinfo is None else row.timestamp.astimezone(timezone.utc)
            ))
            key_by_symbol={x['symbol']:x['instrument_key'] for x in getattr(self,"signal_instruments",self.universe.instruments)}
            latest_momentum = {}
            latest_hybrid = {}
            latest_momentum_breakout = {}
            latest_suite = {}
            for row in rows:
                stamp = row.timestamp
                # SQLite may return naive values for timezone-aware columns;
                # persisted signal timestamps are normalized to UTC.
                if stamp.tzinfo is None:
                    stamp = stamp.replace(tzinfo=timezone.utc)
                sig=Signal(row.signal_id,row.symbol,row.module,row.direction,row.setup,stamp,row.entry,{},row.relation)
                self.coordinator.ids.add(row.signal_id)
                self.coordinator.by_symbol_day.setdefault((row.symbol,stamp.date()),[]).append(sig)
                if row.module == "MOMENTUM_EXPLOSION":
                    prior = latest_momentum.get(row.symbol)
                    if prior is None or stamp > prior:
                        latest_momentum[row.symbol] = stamp
                    local_day = stamp.astimezone(ZoneInfo(self.settings.timezone)).date().isoformat()
                    count_key = (row.symbol, local_day)
                    daily_counts = getattr(self.momentum, "daily_counts", None)
                    if daily_counts is not None:
                        daily_counts[count_key] = daily_counts.get(count_key, 0) + 1
                    try:
                        meta = json.loads(row.metadata_json or "{}")
                        if not isinstance(meta, dict):
                            meta = {}
                    except (TypeError, ValueError):
                        # Keep signal IDs, cooldown and daily limits recoverable even if
                        # one legacy metadata payload is malformed; only its optional
                        # pending-breakout detail is unavailable.
                        log.warning("Skipping malformed signal metadata during recovery: %s", row.signal_id)
                        meta = {}
                    if (row.setup in {"SQUEEZE_DONCHIAN_BREAKOUT", "WAIT_FOR_PULLBACK"}
                            and meta.get("breakout_level") is not None
                            and not meta.get("is_pullback_reentry")):
                        latest_momentum_breakout[row.symbol] = {
                            "direction": row.direction, "level": float(meta["breakout_level"]),
                            "timestamp": stamp,
                        }
                    elif row.setup == "PULLBACK_REENTRY":
                        latest_momentum_breakout.pop(row.symbol, None)
                elif row.module == "HYBRID_CALL_PUT":
                    hybrid_key = (row.symbol, row.direction)
                    prior = latest_hybrid.get(hybrid_key)
                    if prior is None or stamp > prior:
                        latest_hybrid[hybrid_key] = stamp
                suite = getattr(self, "signal_suite", None)
                if suite is not None and row.module in suite.MODULES:
                    suite_key = (row.module, row.symbol)
                    prior = latest_suite.get(suite_key)
                    if prior is None or stamp > prior:
                        latest_suite[suite_key] = stamp
                if row.module=='ORB_GAP' and row.symbol in key_by_symbol: self.orb_done.add((key_by_symbol[row.symbol],today))
            # Query order is not guaranteed: restore the newest persisted signal
            # per symbol so cooldown checks never compare against an older row.
            self.momentum.last_signal.update(latest_momentum)
            # Restore Hybrid same-direction cooldown from today's persisted signals.
            hybrid_strategy = getattr(self, "hybrid", None)
            if hybrid_strategy is not None:
                hybrid_strategy.last_signal.update(latest_hybrid)
            # Restore post-exit cooldown from durable trade state after a restart.
            for trade, signal in s.execute(
                select(TradeRow, SignalRow).join(
                    SignalRow, TradeRow.signal_id == SignalRow.signal_id
                ).where(SignalRow.module.in_({"MOMENTUM_EXPLOSION", "HYBRID_CALL_PUT"}))
            ).all():
                try:
                    trade_state = json.loads(trade.state_json or "{}")
                    trade_status = trade_state.get("state")
                    if trade_status not in {"CLOSED", "EXPIRED", "INVALIDATED"}:
                        try:
                            metadata = json.loads(signal.metadata_json or "{}")
                            if not isinstance(metadata, dict):
                                metadata = {}
                        except (TypeError, ValueError):
                            metadata = {}
                        signal_stamp = signal.timestamp
                        if signal_stamp.tzinfo is None:
                            signal_stamp = signal_stamp.replace(tzinfo=timezone.utc)
                        restored_signal = Signal(
                            signal.signal_id, signal.symbol, signal.module,
                            signal.direction, signal.setup, signal_stamp,
                            signal.entry, metadata, signal.relation,
                        )
                        manager = getattr(self, "engine_manager", None)
                        if manager is not None:
                            manager.restore_active(restored_signal)
                    exit_stamp = (
                        trade_state.get("exit_timestamp")
                        or trade_state.get("expired_at")
                    )
                    if trade_state.get("state") in {"CLOSED","EXPIRED","INVALIDATED"} and exit_stamp:
                        parsed_exit = datetime.fromisoformat(exit_stamp)
                        if parsed_exit.tzinfo is None:
                            parsed_exit = parsed_exit.replace(tzinfo=timezone.utc)
                        if signal.module == "MOMENTUM_EXPLOSION":
                            exit_key = (signal.symbol, signal.direction)
                            prior_exit = self.momentum.last_exit.get(exit_key)
                            if prior_exit is None or parsed_exit > prior_exit:
                                self.momentum.last_exit[exit_key] = parsed_exit
                        elif signal.module == "HYBRID_CALL_PUT":
                            cooldown_key = (signal.symbol.strip().upper(), signal.direction)
                            prior_exit = latest_hybrid.get(cooldown_key)
                            if prior_exit is None or parsed_exit > prior_exit:
                                latest_hybrid[cooldown_key] = parsed_exit
                except (TypeError,ValueError,OverflowError):
                    log.warning("Skipping malformed trade exit timestamp for %s",trade.signal_id)
            # Exit timestamps override signal timestamps for the Hybrid cooldown.
            if hybrid_strategy is not None:
                hybrid_strategy.last_signal.update(latest_hybrid)
            pending_breakouts = getattr(self.momentum, "pending_breakouts", None)
            if pending_breakouts is not None:
                pending_breakouts.update(latest_momentum_breakout)
            suite = getattr(self, "signal_suite", None)
            if suite is not None:
                suite.last_signal.update(latest_suite)
    def _update_session_context(self,key,bars,now):
        """Restore the official open and only a contiguous prefix of today's ORB range."""
        from datetime import time,timedelta
        from zoneinfo import ZoneInfo

        zone=ZoneInfo(self.settings.timezone)
        local_day=now.astimezone(zone).date()
        session_start=datetime.combine(local_day,time(9,15),tzinfo=zone)
        range_end=session_start+timedelta(minutes=self.settings.orb_range_minutes)
        self._restore_opening_range_from_history(key,now)
        opening_found=any(
            bar.start.astimezone(zone)==session_start for bar in bars
        )
        range_bars=sorted(
            [bar for bar in bars
             if bar.start.astimezone(zone)>=session_start
             and bar.end.astimezone(zone)<=range_end],
            key=lambda bar:bar.start,
        )
        expected=self.settings.orb_range_minutes//5
        expected_starts=[session_start+timedelta(minutes=5*i) for i in range(expected)]
        contiguous_prefix=(
            len(range_bars)<=expected
            and [bar.start.astimezone(zone) for bar in range_bars]
                == expected_starts[:len(range_bars)]
        )
        ready=opening_found and contiguous_prefix
        if ready:
            self.session_context_blocked_keys.discard(key)
        else:
            self.session_context_blocked_keys.add(key)
        return ready

    def _accept_live_five_candle(self,c):
        """Accept a live close once, including the matching startup-hydrated bar.

        A candle already in history is normally a duplicate and must not be
        replayed. The sole exception is the latest bar fetched during startup
        hydration: its first live-builder close is evaluated once so the cold
        start does not silently skip that evaluation window.
        """
        if not hasattr(self,"hist"):
            self.hist={}
        if not hasattr(self,"hydrated_unprocessed_five"):
            self.hydrated_unprocessed_five={}
        rows=self.hist.setdefault(c.instrument_key,[])
        marker=self.hydrated_unprocessed_five.get(c.instrument_key)
        if rows:
            latest=rows[-1].start
            if c.start<latest:
                return False
            if c.start==latest:
                if marker!=c.start:
                    return False
                rows[-1]=c
                self.hydrated_unprocessed_five.pop(c.instrument_key,None)
                return True
        rows.append(c)
        self.hydrated_unprocessed_five.pop(c.instrument_key,None)
        if len(rows)>1200:
            del rows[:-1200]
        return True

    async def _hydrate_current_session(self,key,now=None):
        """Merge completed current-session candles and restore open/ORB context."""
        from zoneinfo import ZoneInfo

        now=now or datetime.now(timezone.utc)
        try:
            response=await self.client.intraday_candles(key,'minutes',5)
            data=response.get('data') if isinstance(response,dict) else None
            if not isinstance(data,dict) or not isinstance(data.get('candles'),list):
                raise ValueError('Upstox intraday 5m response is missing data.candles')
            bars=parse_upstox_candles(
                key,data['candles'],5,now=now,timezone_name=self.settings.timezone
            )
            self.hist[key]=merge_candle_history(self.hist.get(key,[]),bars)
            self._refresh_previous_close_from_history(key,now)
            zone=ZoneInfo(self.settings.timezone)
            local_day=now.astimezone(zone).date()
            current=[bar for bar in bars
                     if bar.start.astimezone(zone).date()==local_day
                     and bar.end<=now]
            if current:
                if not hasattr(self,"hydrated_unprocessed_five"):
                    self.hydrated_unprocessed_five={}
                self.hydrated_unprocessed_five[key]=max(current,key=lambda bar:bar.start).start
            return self._update_session_context(key,bars,now)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.session_context_blocked_keys.add(key)
            log.warning(
                'Current-session warmup failed for %s; entry context remains gated: %s',
                key, exc,
            )
            return False

    async def _warmup(self):
        """Warm 5m indicators and prior close before accepting live entries."""
        from datetime import date,timedelta
        from zoneinfo import ZoneInfo
        from .market_data.models import Candle
        sem=asyncio.Semaphore(2 if self._angel_mode() else 6); today=datetime.now(ZoneInfo(self.settings.timezone)).date(); end=today-timedelta(days=1); start=end-timedelta(days=28)
        completed=0
        succeeded=0
        failed=[]
        progress_lock=asyncio.Lock()
        async def load(inst):
            nonlocal completed, succeeded
            async with sem:
                key=inst['instrument_key']
                try:
                    hist=await self.client.historical_candles(key,'minutes',5,end.isoformat(),start.isoformat())
                    data=hist.get('data') if isinstance(hist,dict) else None
                    if not isinstance(data,dict) or not isinstance(data.get('candles'),list):
                        raise ValueError('Upstox historical 5m response is missing data.candles')
                    parsed=parse_upstox_candles(
                        key,data['candles'],5,
                        now=datetime.now(timezone.utc),
                        timezone_name=self.settings.timezone,
                    )
                    self.hist[key]=parsed[-500:]
                    # The final completed 5m historical candle is the prior close.
                    if parsed:
                        self.day_refs.setdefault(key,{})['previous_close']=float(parsed[-1].close)
                    # Historical candles stop at the prior session. Hydrate today's
                    # completed 5m bars too, so cold starts after 09:15 restore the
                    # true session open and opening range before strategies evaluate.
                    await self._hydrate_current_session(key)
                    if not parsed or not self.day_refs.get(key, {}).get('previous_close'):
                        raise ValueError("historical 5m warmup returned no usable candles or previous close")
                    if getattr(self.settings, "enable_signal_suite", False):
                        one_end = today - timedelta(days=1)
                        one_start = one_end - timedelta(days=5)
                        one_response = await self.client.historical_candles(
                            key, 'minutes', 1, one_end.isoformat(), one_start.isoformat()
                        )
                        one_data = one_response.get('data') if isinstance(one_response, dict) else None
                        if not isinstance(one_data, dict) or not isinstance(one_data.get('candles'), list):
                            raise ValueError('Upstox historical 1m response is missing data.candles')
                        one_parsed = parse_upstox_candles(
                            key, one_data['candles'], 1,
                            now=datetime.now(timezone.utc),
                            timezone_name=self.settings.timezone,
                        )
                        self.one_hist[key] = one_parsed[-1500:]
                    succeeded += 1
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    failed.append(key)
                    log.warning(
                        'Warmup failed for %s: error_type=%s detail=%s',
                        key, type(exc).__name__, str(exc)[:180],
                    )
                finally:
                    async with progress_lock:
                        completed += 1
                        if completed % 25 == 0 or completed == len(feed_instruments):
                            log.info(
                                'Historical warmup progress: %d/%d instruments processed',
                                completed, len(feed_instruments),
                            )
        feed_instruments=getattr(self,"feed_instruments",self.universe.instruments)
        await asyncio.gather(*(load(x) for x in feed_instruments))
        # Rebuild opening ranges once more after all session history has landed.
        completed_at=datetime.now(timezone.utc)
        for inst in feed_instruments:
            key=inst['instrument_key']
            if key not in self.session_context_blocked_keys:
                self._restore_opening_range_from_history(key,completed_at)
        missing = self._warmup_missing_keys()
        ready_count = len(feed_instruments) - len(missing)
        log.info(
            'Historical warmup complete: %d/%d instruments have usable 5m history and prior close',
            ready_count, len(feed_instruments),
        )
        self.warmup_blocked_keys = {
            inst['instrument_key'] for inst in feed_instruments
            if not self.hist.get(inst['instrument_key'])
            or not self.day_refs.get(inst['instrument_key'], {}).get('previous_close')
        }
        self.suite_warmup_blocked_keys = {
            inst['instrument_key'] for inst in feed_instruments
            if getattr(self.settings, 'enable_signal_suite', False)
            and len(self.one_hist.get(inst['instrument_key'], [])) < 2
        }
        log.info(
            'Warmup result: provider=%s succeeded=%d/%d failed=%d five_minute_blocked=%d suite_one_minute_blocked=%d session_context_blocked=%d',
            'angel' if self._angel_mode() else 'upstox',
            succeeded, len(feed_instruments), len(failed), len(self.warmup_blocked_keys),
            len(self.suite_warmup_blocked_keys), len(self.session_context_blocked_keys),
        )
        if failed:
            log.warning(
                'Warmup failed instrument keys (%d): %s',
                len(failed), ','.join(failed[:30]),
            )
        if self.warmup_blocked_keys or self.suite_warmup_blocked_keys:
            log.warning(
                'Warmup degraded: five_minute_blocked=%d suite_one_minute_blocked=%d; affected instruments remain signal-gated',
                len(self.warmup_blocked_keys), len(self.suite_warmup_blocked_keys),
            )

    def _warmup_missing_keys(self):
        """Return instruments missing the minimum history required by enabled modules."""
        suite_enabled = bool(
            getattr(getattr(self, "settings", None), "enable_signal_suite", False)
        )
        one_history = getattr(self, "one_hist", {})
        feed_instruments = getattr(self,"feed_instruments",self.universe.instruments)
        return sorted(
            inst['instrument_key']
            for inst in feed_instruments
            if not self.hist.get(inst['instrument_key'])
            or not self.day_refs.get(inst['instrument_key'], {}).get('previous_close')
            or (suite_enabled and len(one_history.get(inst['instrument_key'], [])) < 2)
        )
    def _remember(self,c,minutes):
        target=self.one_hist if minutes==1 else self.hist
        df=target.setdefault(c.instrument_key,[])
        # Historical repair can close bars that the live builder was still holding
        # when the socket dropped. Ignore those delayed duplicates after backfill.
        if df and c.start<=df[-1].start: return
        df.append(c)
        # Retain bounded rolling history.
        if len(df)>1200: del df[:-1200]
    def _flush_strategy_diagnostics(self):
        """Emit one compact rejection summary per completed 5m evaluation window."""
        window_end = getattr(self,"_diagnostic_window_end",None)
        if window_end is None:
            return
        for strategy, counts in getattr(self,"strategy_diagnostics",{}).items():
            if not counts.get("evaluated"):
                continue
            top = sorted(
                counts.get("rejections", {}).items(),
                key=lambda item: (-item[1], item[0]),
            )[:8]
            log.info(
                "Strategy diagnostics: strategy=%s candle_end=%s evaluated=%d signals=%d top_rejections=%s",
                strategy, window_end.isoformat(), counts["evaluated"],
                counts.get("signals", 0), top,
            )

    def _begin_strategy_diagnostic_window(self, candle_end):
        current=getattr(self,"_diagnostic_window_end",None)
        if current is None:
            self._diagnostic_window_end=candle_end
            if not hasattr(self,"strategy_diagnostics"):
                self.strategy_diagnostics={"ORB_GAP":{},"MOMENTUM_EXPLOSION":{},"HYBRID_CALL_PUT":{},"ARBITER":{}}
            return
        if candle_end==current:
            return
        self._flush_strategy_diagnostics()
        self.strategy_diagnostics={"ORB_GAP":{},"MOMENTUM_EXPLOSION":{},"HYBRID_CALL_PUT":{},"ARBITER":{}}
        self._diagnostic_window_end=candle_end

    def _record_strategy_result(self, strategy, signal, reason=None):
        diagnostics=getattr(self,"strategy_diagnostics",None)
        if diagnostics is None:
            diagnostics={}
            self.strategy_diagnostics=diagnostics
        counts = diagnostics.setdefault(strategy, {})
        counts["evaluated"] = counts.get("evaluated", 0) + 1
        if signal is not None:
            counts["signals"] = counts.get("signals", 0) + 1
            return
        reason = reason or "NO_SIGNAL_REASON_REPORTED"
        rejected = counts.setdefault("rejections", {})
        rejected[reason] = rejected.get(reason, 0) + 1

    def _evaluate_orb(self,c,symbol,now,df=None):
        """Evaluate completed post-range candles and report every rejection gate."""
        from datetime import timedelta
        from zoneinfo import ZoneInfo

        local=now.astimezone(ZoneInfo(self.settings.timezone))
        day=local.date()
        start=local.replace(hour=9,minute=15,second=0,microsecond=0)
        range_end=start+timedelta(minutes=self.settings.orb_range_minutes)
        day_key=(c.instrument_key,day)

        if c.start>=start and c.end<=range_end:
            # Rebuild from unique chronological candles in history; never
            # increment a preloaded opening-range count for the same bar twice.
            rows=getattr(self,"hist",{}).get(c.instrument_key)
            if rows is not None:
                if not any(bar.start==c.start for bar in rows):
                    if not rows or c.start>rows[-1].start:
                        rows.append(c)
                self._restore_opening_range_from_history(c.instrument_key,c.end)
            else:
                # Keep the strategy independently testable when only its seeded
                # opening-range state is supplied and no runtime history exists.
                state=getattr(self,"open_ranges",{}).get(day_key)
                if state is not None:
                    state["high"]=max(state["high"],c.high)
                    state["low"]=min(state["low"],c.low)
                    state["count"]+=1
            self._record_strategy_result("ORB_GAP",None,"BUILDING_OPENING_RANGE")
            return None

        if c.end<=range_end:
            self._record_strategy_result("ORB_GAP",None,"OPENING_RANGE_NOT_COMPLETE")
            return None
        if day_key in self.orb_done:
            self._record_strategy_result("ORB_GAP",None,"ALREADY_SIGNALED_TODAY")
            return None

        if local.time().replace(tzinfo=None)>self.orb.cutoff:
            self.orb_done.add(day_key)
            self._record_strategy_result("ORB_GAP",None,"ENTRY_CUTOFF_PASSED")
            return None

        if c.instrument_key in getattr(self,"session_context_blocked_keys",set()):
            self._record_strategy_result("ORB_GAP",None,"CURRENT_SESSION_CONTEXT_UNAVAILABLE")
            return None

        state=self.open_ranges.get(day_key)
        expected=self.settings.orb_range_minutes//5
        refs=getattr(self,"day_refs",{}).get(c.instrument_key,{})
        if not state or state["count"]<expected:
            self._record_strategy_result("ORB_GAP",None,"OPENING_RANGE_INCOMPLETE")
            return None
        if not refs.get("open") or not refs.get("previous_close"):
            self._record_strategy_result("ORB_GAP",None,"SESSION_OPEN_OR_PREVIOUS_CLOSE_MISSING")
            return None

        vwap=float(session_vwap(df).iloc[-1]) if df is not None and len(df) else None
        rvol=float(relative_volume(df).iloc[-1]) if df is not None and len(df) else None
        if vwap is not None and not pd.notna(vwap): vwap=None
        if rvol is not None and not pd.notna(rvol): rvol=None
        signal=self.orb.evaluate(
            symbol,refs["open"],refs["previous_close"],
            state["high"],state["low"],c,now,vwap=vwap,rvol=rvol
        )
        self._record_strategy_result(
            "ORB_GAP",signal,getattr(self.orb,"last_rejection_reason",None)
        )
        return signal

    async def _on_five(self,c):
        self._begin_strategy_diagnostic_window(c.end)
        if c.instrument_key in getattr(self,"session_context_blocked_keys",set()):
            # Retry once per completed bar for symbols whose startup snapshot was
            # unavailable. On success, authoritative exchange candles replace
            # partial live bars before strategy evaluation.
            await self._hydrate_current_session(c.instrument_key,now=c.end)
        if not self._accept_live_five_candle(c):
            return
        self._remember_session_open(c)
        self._refresh_previous_close_from_history(c.instrument_key,c.end)
        rows=self.hist[c.instrument_key]
        # Spot index candles are retained only for option strike selection;
        # all index signal evaluation and trade management use current-month FUTIDX.
        if c.instrument_key in getattr(self,"spot_reference_keys",set()):
            return
        await self._manage_trades(c, rows)
        # Continue managing existing paper trades, but never generate a new
        # signal from a symbol whose required historical 5m context is missing.
        if c.instrument_key in getattr(self, "warmup_blocked_keys", set()):
            self._record_strategy_result("MOMENTUM_EXPLOSION", None, "WARMUP_CONTEXT_UNAVAILABLE")
            self._record_strategy_result("HYBRID_CALL_PUT", None, "WARMUP_CONTEXT_UNAVAILABLE")
            return
        df=pd.DataFrame([{"open":x.open,"high":x.high,"low":x.low,"close":x.close,"volume":x.volume} for x in rows],index=pd.DatetimeIndex(pd.to_datetime([x.start for x in rows],utc=True)))
        inst=getattr(self,"signal_instrument_by_key",{}).get(c.instrument_key)
        if inst is None:
            inst=next((x for x in self.universe.instruments if x.get("instrument_key")==c.instrument_key),None)
        if not inst:return
        symbol=inst["symbol"]; now=c.end
        index_inst=getattr(self,"signal_instrument_by_symbol",{}).get("NIFTY")
        if index_inst is None:
            index_inst=next((x for x in self.universe.instruments if x.get("symbol")=="NIFTY"),None)
        if symbol=="NIFTY":
            index_df=df
        elif index_inst and self.hist.get(index_inst["instrument_key"]):
            ix=[x for x in self.hist[index_inst["instrument_key"]] if x.end<=c.end]
            # Fail closed unless the corresponding NIFTY 5m candle is complete.
            if ix and ix[-1].end==c.end:
                index_df=pd.DataFrame([{"open":x.open,"high":x.high,"low":x.low,"close":x.close,"volume":x.volume} for x in ix],index=pd.DatetimeIndex(pd.to_datetime([x.start for x in ix],utc=True)))
            else:
                index_df=None
        else:
            index_df=None
        refs=getattr(self, "day_refs", {}).get(c.instrument_key,{})
        gap_pct=None
        previous_day_high=refs.get("previous_day_high")
        previous_day_low=refs.get("previous_day_low")
        nifty_refs={}
        nifty_change_pct=None
        if index_inst:
            nifty_refs=getattr(self,"day_refs",{}).get(index_inst["instrument_key"],{})
        if nifty_refs.get("previous_close") and index_df is not None and len(index_df):
            nifty_change_pct=(float(index_df.close.iloc[-1])/float(nifty_refs["previous_close"])-1.0)*100.0
        stock_change_pct=None
        if refs.get("previous_close") and len(df):
            stock_change_pct=(float(df.close.iloc[-1])/float(refs["previous_close"])-1.0)*100.0
        if index_df is not None and len(index_df):
            from .strategies.indicators import session_vwap as _session_vwap
            index_df=index_df.copy()
            index_df["vwap"]=_session_vwap(index_df,self.settings.timezone)
        is_index=symbol in {"NIFTY","BANKNIFTY"}
        call_guarded=self._hybrid_call_guarded()
        context={"symbol":symbol,"index_df":index_df,"gap_pct":gap_pct,
                 "previous_day_high":previous_day_high,"previous_day_low":previous_day_low,
                 "stock_change_pct":stock_change_pct,"nifty_change_pct":nifty_change_pct,
                 "is_index":is_index,"call_guarded":call_guarded}
        candidates=self.engine_manager.on_candle_close(c,df,context)
        candidate_by_module = {item.module: item for item in candidates}
        self._record_strategy_result(
            "MOMENTUM_EXPLOSION", candidate_by_module.get("MOMENTUM_EXPLOSION"),
            getattr(self.momentum, "last_rejection_reason", None),
        )
        self._record_strategy_result(
            "HYBRID_CALL_PUT", candidate_by_module.get("HYBRID_CALL_PUT"),
            getattr(getattr(self, "hybrid", None), "last_rejection_reason", None),
        )
        # Both engines evaluate independently, then one shared controller arbitrates
        # their candidates before any alert or paper-trade state is persisted.
        decision=(
            self.signal_arbiter.resolve(
                candidates,
                # Avoid a database round-trip on every completed candle when no
                # engine proposed a candidate.
                has_active_trade=self._has_open_trade(symbol),
            )
            if candidates else None
        )
        if decision is not None and decision.blocked_reason:
            self._record_strategy_result("ARBITER", None, decision.blocked_reason)
            log.info("Signal arbiter blocked %s candidates for %s: %s",
                     len(candidates),symbol,decision.blocked_reason)
        elif decision is not None and decision.signal is not None:
            candidate=decision.signal
            # A Momentum candidate reserves this symbol while its 3-second
            # live-tick confirmation is pending. Do not let the independent
            # Hybrid engine create a competing persisted trade in that gap.
            pending_momentum = getattr(self.momentum, "pending_tick_setups", {}).get(symbol)
            if pending_momentum is not None and candidate.module != "MOMENTUM_EXPLOSION":
                log.info("Signal arbiter blocked %s for %s: momentum tick confirmation pending",
                         candidate.module, symbol)
                return
            if candidate.module=="MOMENTUM_EXPLOSION":
                self.momentum_engine.arm_tick_confirmation(candidate,c.instrument_key)
            elif candidate.module=="HYBRID_CALL_PUT":
                if self._hybrid_daily_cap_reached(symbol,now):
                    log.info("Signal arbiter blocked Hybrid daily cap for %s",symbol)
                else:
                    saved=await self._persist_hybrid_signal(candidate,c,log_only=(candidate.direction=="CALL" and call_guarded))
                    if saved and not (candidate.direction=="CALL" and call_guarded):
                        self.engine_manager.mark_persisted(candidate)
        # ORB/GAP and Signal Suite remain outside the two-engine registry.
        if (self.engine_manager.is_enabled("SIGNAL_SUITE") and getattr(self.settings, "enable_signal_suite", False)
                and c.instrument_key not in getattr(self, "suite_warmup_blocked_keys", set())):
            one_rows = self.one_hist.get(c.instrument_key, [])
            one_df = pd.DataFrame(
                [{"open":x.open,"high":x.high,"low":x.low,"close":x.close,"volume":x.volume} for x in one_rows],
                index=pd.DatetimeIndex(pd.to_datetime([x.start for x in one_rows], utc=True)),
            )
            for candidate in self.signal_suite.evaluate(symbol, df, one_df):
                if await self._persist_signal(candidate, c):
                    self.signal_suite.mark_persisted(candidate)
    def _expire_previous_session_trades(self, now=None):
        """Close stale intraday paper states during startup, even without a new tick."""
        import json
        from datetime import timedelta
        from zoneinfo import ZoneInfo
        from sqlalchemy import select

        now = now or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        zone = ZoneInfo(self.settings.timezone)
        today = now.astimezone(zone).date()
        expired = 0
        with self.Session() as session:
            records = session.execute(
                select(TradeRow, SignalRow)
                .join(SignalRow, TradeRow.signal_id == SignalRow.signal_id)
            ).all()
            for trade, signal in records:
                try:
                    state = json.loads(trade.state_json)
                    if not isinstance(state, dict):
                        raise ValueError("trade state must be a JSON object")
                    if state.get("state") in {"CLOSED", "INVALIDATED", "EXPIRED"}:
                        continue
                    signal_time = signal.timestamp
                    if signal_time.tzinfo is None:
                        signal_time = signal_time.replace(tzinfo=timezone.utc)
                    if signal_time.astimezone(zone).date() >= today:
                        continue
                except (TypeError, ValueError, OverflowError) as exc:
                    log.error(
                        "Skipping malformed persisted trade during startup expiry %s: %s",
                        trade.signal_id, exc,
                    )
                    continue

                state.update({
                    "state": "EXPIRED",
                    "expiry_reason": "SESSION_EXPIRED",
                    "expired_at": now.astimezone(timezone.utc).isoformat(),
                })
                trade.state_json = json.dumps(state)
                session.add(SignalEventRow(
                    signal_id=trade.signal_id,
                    event="SESSION_EXPIRED",
                    payload_json=json.dumps({
                        "reason": "PREVIOUS_SESSION",
                        "expired_at": now.astimezone(timezone.utc).isoformat(),
                    }),
                ))
                # Include a per-row microsecond offset in the deterministic signal ID
                # so multiple stale trades for one symbol cannot collide at startup.
                exit_timestamp = now + timedelta(microseconds=expired)
                exit_sig = Signal.create(
                    signal.symbol,
                    f"{signal.module}_EXIT",
                    signal.direction,
                    "SESSION_EXPIRED",
                    exit_timestamp,
                    float(signal.entry),
                    {
                        "source_signal_id": signal.signal_id,
                        "exit_reason": "SESSION_EXPIRED",
                        "paper_mode": True,
                        "order_placement": False,
                        "no_exit_fill_recorded": True,
                    },
                )
                existing_exit = session.get(SignalRow, exit_sig.signal_id)
                if existing_exit is None:
                    session.add(SignalRow(
                        signal_id=exit_sig.signal_id,
                        symbol=exit_sig.symbol,
                        module=exit_sig.module,
                        direction=exit_sig.direction,
                        setup=exit_sig.setup,
                        timestamp=exit_sig.timestamp,
                        entry=exit_sig.entry,
                        metadata_json=json.dumps(exit_sig.metadata),
                        relation="INDEPENDENT",
                    ))
                    session.flush()
                    session.add(OutboxRow(
                        alert_id=exit_sig.signal_id,
                        body=(
                            f"🔔 {signal.symbol} — {signal.module.replace('_',' ')} EXIT\\n"
                            f"Direction: {'Call' if signal.direction == 'CALL' else 'Put'}\\n"
                            "Reason: SESSION_EXPIRED\\n"
                            "Status: Signal expired at startup; no exit fill was recorded.\\n"
                            f"Time: {now.astimezone(zone).strftime('%d-%b-%Y %H:%M IST')}\\n"
                            f"Signal ID: {signal.signal_id}\\n"
                            "PAPER MODE — expiry alert only; no order has been placed."
                        ),
                    ))
                expired += 1
            session.commit()
        if expired:
            log.warning(
                "Startup reconciliation expired %d prior-session paper trades",
                expired,
            )
        return expired

    def _has_open_trade(self,symbol):
        """Shared cross-engine lock: any non-terminal paper trade blocks this symbol."""
        import json
        from sqlalchemy import select
        terminal={"CLOSED","INVALIDATED","EXPIRED"}
        with self.Session() as session:
            records=session.execute(
                select(TradeRow.state_json).join(
                    SignalRow,TradeRow.signal_id==SignalRow.signal_id
                ).where(SignalRow.symbol==symbol)
            ).all()
        for (raw,) in records:
            try:
                state=json.loads(raw)
                if not isinstance(state,dict) or state.get("state") not in terminal:
                    return True
            except (TypeError,ValueError):
                # A malformed trade state must fail closed, not permit overlap.
                return True
        return False

    def _hybrid_has_open_trade(self,symbol):
        import json
        from sqlalchemy import select
        with self.Session() as session:
            records=session.execute(select(TradeRow.state_json).join(
                SignalRow,TradeRow.signal_id==SignalRow.signal_id
            ).where(SignalRow.symbol==symbol,SignalRow.module=="HYBRID_CALL_PUT")).all()
        for (raw,) in records:
            try:
                if json.loads(raw).get("state") not in {"CLOSED","INVALIDATED","EXPIRED"}:
                    return True
            except (TypeError,ValueError):
                return True
        return False

    def _hybrid_daily_cap_reached(self,symbol,now):
        cap=int(getattr(self.settings,"max_signals_per_day",0) or 0)
        if cap<=0:
            return False
        from sqlalchemy import select
        from zoneinfo import ZoneInfo
        local=now.astimezone(ZoneInfo(self.settings.timezone))
        start=datetime.combine(local.date(),datetime.min.time(),tzinfo=local.tzinfo).astimezone(timezone.utc)
        with self.Session() as session:
            rows=session.scalars(select(SignalRow.signal_id).where(
                SignalRow.module=="HYBRID_CALL_PUT",
                SignalRow.symbol==symbol,
                SignalRow.timestamp>=start,
            )).all()
        return len(rows)>=cap

    def _hybrid_call_guarded(self):
        if getattr(self, "hybrid_call_guarded", False):
            return True
        # Lightweight test/recovery objects may not have a DB session factory;
        # absence of persisted guard context must not crash candle dispatch.
        if not hasattr(self, "Session"):
            return False
        import json
        with self.Session() as session:
            row=session.get(ModuleStateRow,"hybrid_call_guard")
        if row:
            try:
                self.hybrid_call_guarded=bool(json.loads(row.value_json).get("guarded"))
            except (TypeError,ValueError):
                self.hybrid_call_guarded=False
        return self.hybrid_call_guarded

    async def _persist_hybrid_signal(self,sig,candle,log_only=False):
        import json
        meta=sig.metadata
        levels={"entry":sig.entry,"sl":float(meta["sl"]),"tp1":float(meta["target"]),
                "tp2":float(meta["target"]),"rr":float(meta["rr"])}
        if sig.signal_id in self.coordinator.ids:
            return False
        self.coordinator.classify(sig)
        option_enabled=bool(getattr(self.settings,"enable_option_context",False))
        option_context={"status":"UNAVAILABLE","reason":"asynchronous_lookup_pending" if option_enabled else "option_context_disabled"}
        body=format_hybrid_signal(sig,levels,options=option_context)
        state={
            "state":"ENTRY_ACTIVE","strategy":"HYBRID_CALL_PUT","entry":sig.entry,
            "original_sl":levels["sl"],"trail_sl":levels["sl"],
            "tp1":levels["tp1"],"tp2":levels["tp2"],"target":levels["tp1"],
            "tier":meta["tier"],"paper_mode":True,"order_placement":False,
            "signal_timestamp":sig.timestamp.isoformat(),
        }
        with self.Session() as session:
            if log_only:
                session.add(SignalRow(signal_id=sig.signal_id,symbol=sig.symbol,module=sig.module,
                    direction=sig.direction,setup=sig.setup,timestamp=sig.timestamp,entry=sig.entry,
                    metadata_json=json.dumps(sig.metadata),relation=sig.relation))
                # A guarded CALL is an audit-only signal, not a paper entry.
                # Do not create risk levels or ENTRY_ACTIVE trade state: those
                # phantom trades would block later signals and pollute guard stats.
                session.add(SignalEventRow(signal_id=sig.signal_id,event="CALL_GUARD_LOG_ONLY",
                    payload_json=json.dumps({"reason":"call_performance_guard_active",
                                             "trade_opened":False,"order_placement":False})))
                session.commit()
                saved=True
            else:
                from zoneinfo import ZoneInfo
                local_signal_time = sig.timestamp.astimezone(ZoneInfo(self.settings.timezone))
                daily_start = datetime.combine(
                    local_signal_time.date(), datetime.min.time(),
                    tzinfo=local_signal_time.tzinfo,
                ).astimezone(timezone.utc)
                saved=SignalRepository(session).save_with_alert(
                    sig,body,levels,state,
                    option_context_pending=option_enabled,
                    option_context_timeout_seconds=getattr(self.settings,"option_context_timeout_seconds",180),
                    daily_signal_cap=int(getattr(self.settings,"max_signals_per_day",0) or 0),
                    daily_signal_start=daily_start,
                    daily_signal_module="HYBRID_CALL_PUT",
                )
        if not saved:
            return False
        self.coordinator.accept(sig)
        if log_only:
            log.warning("CALL signal %s persisted log-only because performance guard is active",sig.signal_id)
        elif option_enabled:
            task=asyncio.create_task(self._enrich_pending_option_context(sig,levels))
            self.option_tasks.add(task)
            task.add_done_callback(self.option_tasks.discard)
        return True

    async def _evaluate_hybrid_guards(self):
        import json
        from sqlalchemy import select
        from .alerts.telegram import TelegramClient
        from zoneinfo import ZoneInfo
        with self.Session() as session:
            records=session.execute(select(SignalRow.direction,TradeRow.state_json).join(
                TradeRow,TradeRow.signal_id==SignalRow.signal_id
            ).where(SignalRow.module=="HYBRID_CALL_PUT")).all()
            call_row=session.get(ModuleStateRow,"hybrid_call_guard")
        closed={"CALL":[],"PUT":[]}
        for direction,raw in records:
            try:
                state=json.loads(raw)
            except (TypeError,ValueError):
                continue
            if state.get("state")=="CLOSED" and state.get("net_r") is not None and direction in closed:
                closed[direction].append(float(state["net_r"]))
        call_values=closed["CALL"]
        guarded=self.hybrid_call_guarded
        if call_row:
            try:
                guarded=guarded or bool(json.loads(call_row.value_json).get("guarded",False))
            except (TypeError,ValueError):
                pass
        if len(call_values)>=int(self.settings.call_guard_min_signals) and sum(call_values)/len(call_values)<float(self.settings.call_guard_min_net_r):
            self.hybrid_call_guarded=True
            state={"guarded":True,"signals":len(call_values),
                   "net_r_per_trade":sum(call_values)/len(call_values),"notified":False}
            with self.Session() as session:
                row=session.get(ModuleStateRow,"hybrid_call_guard")
                if row:
                    try:
                        prior=json.loads(row.value_json)
                        state["notified"]=bool(prior.get("notified"))
                    except (TypeError,ValueError):
                        pass
                    row.value_json=json.dumps(state)
                else:
                    session.add(ModuleStateRow(key="hybrid_call_guard",value_json=json.dumps(state)))
                session.commit()
            guarded=True
        if guarded:
            with self.Session() as session:
                row=session.get(ModuleStateRow,"hybrid_call_guard")
                try:
                    state=json.loads(row.value_json) if row else {"notified":False}
                except (TypeError,ValueError):
                    state={"notified":False}
            if not state.get("notified"):
                client=TelegramClient(self.settings.telegram_bot_token,self.settings.telegram_chat_id)
                try:
                    average=sum(call_values)/len(call_values) if call_values else 0.0
                    await client.send(
                        f"CALL performance guard activated: {len(call_values)} completed calls, "
                        f"net average {average:.3f}R. New CALL signals are log-only; PUT is unchanged."
                    )
                    state.update({"guarded":True,"notified":True})
                    with self.Session() as session:
                        row=session.get(ModuleStateRow,"hybrid_call_guard")
                        if row:
                            row.value_json=json.dumps(state)
                        else:
                            session.add(ModuleStateRow(key="hybrid_call_guard",value_json=json.dumps(state)))
                        session.commit()
                except Exception as exc:
                    log.warning("CALL guard notification pending retry: %s",exc)
                finally:
                    await client.close()

        put_values=closed["PUT"]
        if len(put_values)>=int(self.settings.put_guard_min_signals) and sum(put_values)/len(put_values)<float(self.settings.put_guard_min_net_r):
            now=datetime.now(ZoneInfo(self.settings.timezone))
            iso=now.isocalendar()
            key=f"hybrid_put_week_warning_{iso.year}_{iso.week:02d}"
            with self.Session() as session:
                already=session.get(ModuleStateRow,key)
            if not already:
                client=TelegramClient(self.settings.telegram_bot_token,self.settings.telegram_chat_id)
                try:
                    average=sum(put_values)/len(put_values)
                    await client.send(
                        f"Weekly PUT performance warning: {len(put_values)} completed puts, "
                        f"net average {average:.3f}R (<{self.settings.put_guard_min_net_r:.2f}R). Review paper results."
                    )
                    with self.Session() as session:
                        session.add(ModuleStateRow(key=key,value_json=json.dumps({
                            "signals":len(put_values),"net_r_per_trade":average
                        })))
                        session.commit()
                except Exception as exc:
                    log.warning("PUT weekly warning notification failed: %s",exc)
                finally:
                    await client.close()

    async def _manage_trades(self,c,rows):
        """Advance persisted trade lifecycle from completed underlying 5m bars."""
        import json
        from sqlalchemy import select
        from .risk.trade_manager import (
            TradeState,
            momentum_chandelier_stop,
            momentum_exit_reason,
            session_expiry_reason,
            advance_momentum_explosion_trade,
        )
        prior=rows[:-1][-3:]
        hybrid_closed=False
        closed_signal_ids=set()
        hybrid_closed_signal_ids=set()
        with self.Session() as s:
            active_instrument=getattr(self,"signal_instrument_by_key",{}).get(c.instrument_key)
            if active_instrument is None:
                active_instrument=next((x for x in self.universe.instruments if x.get("instrument_key")==c.instrument_key),{})
            records=s.execute(select(TradeRow,SignalRow).join(SignalRow,TradeRow.signal_id==SignalRow.signal_id).where(SignalRow.symbol==active_instrument.get("symbol",""))).all()
            for trade,signal in records:
                try:
                    data=json.loads(trade.state_json)
                    if not isinstance(data,dict):
                        raise ValueError("trade state must be a JSON object")
                    if data.get('state') in {'CLOSED','INVALIDATED','EXPIRED'}:
                        continue
                    if signal.module == "HYBRID_CALL_PUT":
                        from datetime import time as clock_time
                        from zoneinfo import ZoneInfo
                        if c.end <= signal.timestamp:
                            continue
                        # Never book a next-session candle as an intraday exit fill.
                        from .risk.trade_manager import session_expiry_reason
                        expiry_reason=session_expiry_reason(signal.timestamp,c.end,self.settings.timezone)
                        if expiry_reason == "PREVIOUS_SESSION":
                            data.update({"state":"EXPIRED","expiry_reason":"PREVIOUS_SESSION",
                                "expired_at":c.end.isoformat(),"no_exit_fill_recorded":True})
                            trade.state_json=json.dumps(data)
                            s.add(SignalEventRow(signal_id=trade.signal_id,event="SESSION_EXPIRED",
                                payload_json=json.dumps({"reason":"PREVIOUS_SESSION",
                                "candle_end":c.end.isoformat(),"no_exit_fill_recorded":True})))
                            if signal.module == "HYBRID_CALL_PUT":
                                hybrid_closed_signal_ids.add(trade.signal_id)
                                hybrid_closed = True
                            continue
                        side=signal.direction
                        stop=float(data["original_sl"]); target=float(data["target"]); entry=float(data["entry"])
                        stop_hit=(c.low<=stop) if side=="CALL" else (c.high>=stop)
                        target_hit=(c.high>=target) if side=="CALL" else (c.low<=target)
                        local_end=c.end.astimezone(ZoneInfo(self.settings.timezone))
                        if stop_hit:
                            outcome,exit_price="SL",stop
                        elif target_hit:
                            outcome,exit_price="TP",target
                        elif local_end.time().replace(tzinfo=None)>=clock_time.fromisoformat(self.settings.hybrid_exit_time):
                            outcome,exit_price="TIME",float(c.close)
                        else:
                            continue
                        risk=abs(entry-stop)
                        gross_points=(exit_price-entry) if side=="CALL" else (entry-exit_price)
                        gross_r=gross_points/risk if risk>0 else 0.0
                        cost_r=(entry*0.0004)/risk if risk>0 else 0.0
                        net_r=gross_r-cost_r
                        data.update({"state":"CLOSED","outcome":outcome,"exit":exit_price,
                            "exit_timestamp":c.end.isoformat(),"gross_r":gross_r,"cost_r":cost_r,"net_r":net_r})
                        trade.state_json=json.dumps(data)
                        s.add(SignalEventRow(signal_id=trade.signal_id,event="TRADE_CLOSED",
                            payload_json=json.dumps({"outcome":outcome,"exit":exit_price,
                            "gross_r":gross_r,"cost_r":cost_r,"net_r":net_r,"candle_end":c.end.isoformat()})))
                        exit_sig=Signal.create(
                            signal.symbol,"HYBRID_CALL_PUT_EXIT",side,outcome,c.end,
                            exit_price,{"parent_signal_id":signal.signal_id,"net_r":net_r,
                                        "paper_mode":True,"order_placement":False},
                        )
                        s.add(SignalRow(
                            signal_id=exit_sig.signal_id,symbol=exit_sig.symbol,
                            module=exit_sig.module,direction=exit_sig.direction,
                            setup=exit_sig.setup,timestamp=exit_sig.timestamp,
                            entry=exit_sig.entry,metadata_json=json.dumps(exit_sig.metadata),
                            relation="INDEPENDENT",
                        ))
                        s.flush()
                        s.add(OutboxRow(
                            alert_id=exit_sig.signal_id,
                            body=(f"🔔 {signal.symbol} — HYBRID CALL/PUT EXIT\\n"
                                  f"Direction: {'Call' if side=='CALL' else 'Put'}\\n"
                                  f"Reason: {outcome}\\nExit reference: ₹{exit_price:.2f}\\n"
                                  f"Net result: {net_r:.3f}R\\nTime: {c.end.isoformat()}\\n"
                                  f"Signal ID: {signal.signal_id}\\n"
                                  "PAPER MODE — exit alert only; no order has been placed."),
                        ))
                        hybrid_closed_signal_ids.add(trade.signal_id)
                        hybrid_closed=True
                        continue
                    entry=float(data['entry'])
                    original_stop=float(data['original_sl'])
                    current_stop=float(data.get('trail_sl',original_stop))
                    tp1=float(data['tp1'])
                    tp2=float(data['tp2'])
                    momentum_state_complete = all(
                        key in data for key in ("atr","box_high","box_low")
                    )
                    if signal.module == "MOMENTUM_EXPLOSION" and momentum_state_complete:
                        state=None
                    else:
                        state=TradeState(
                            status=data.get('state','ENTRY_ACTIVE'),
                            tp1_hit=bool(data.get('tp1_hit')),
                            stop=current_stop,
                            entry=entry,
                            direction=signal.direction,
                            original_stop=original_stop,
                        )
                except (KeyError,TypeError,ValueError,OverflowError) as exc:
                    # One damaged persisted trade must not block management of
                    # other valid trades for this symbol. Leave it untouched
                    # and surface an explicit recovery error for investigation.
                    log.error("Skipping malformed persisted trade %s: %s",trade.signal_id,exc)
                    continue
                expiry_reason = session_expiry_reason(
                    signal.timestamp, c.end, self.settings.timezone
                )
                if expiry_reason == "PREVIOUS_SESSION":
                    if signal.module == "MOMENTUM_EXPLOSION":
                        data["state"] = "EXPIRED"
                        state=type("MomentumState",(),{
                            "status":"EXPIRED",
                            "tp1_hit":bool(data.get("tp1_hit")),
                            "stop":float(data.get("trail_sl",data.get("original_sl",original_stop))),
                        })()
                    else:
                        state.status = "EXPIRED"
                    events = ["SESSION_EXPIRED"]
                else:
                    events = []
                    swing=None
                    if prior: swing=min(x.low for x in prior) if signal.direction=='CALL' else max(x.high for x in prior)
                    if signal.module == "MOMENTUM_EXPLOSION" and state is None:
                        signal_time=signal.timestamp if signal.timestamp.tzinfo else signal.timestamp.replace(tzinfo=timezone.utc)
                        # Do not use an OHLC bar that began before entry: its high/low may predate the signal tick.
                        from .risk.trade_manager import completed_candles_after_entry
                        active_rows=[
                            x for x in completed_candles_after_entry(rows, signal_time)
                            if x.end <= c.end
                        ]
                        if active_rows:
                            events=advance_momentum_explosion_trade(
                                data, signal.direction, c, active_rows, self.settings.timezone
                            )
                        state=type("MomentumState",(),{
                            "status":data.get("state","ENTRY_ACTIVE"),
                            "tp1_hit":bool(data.get("tp1_hit")),
                            "stop":float(data.get("trail_sl",data.get("original_sl",original_stop))),
                        })()
                    else:
                        events=state.on_candle(c.high,c.low,float(data['tp1']),float(data['tp2']),swing)
                if expiry_reason == "SESSION_CLOSE" and state.status not in {
                    "CLOSED", "INVALIDATED", "EXPIRED"
                }:
                    state.status = "EXPIRED"
                    events.append("SESSION_EXPIRED")
                if not events and state.status==data.get('state') and state.stop==float(data.get('trail_sl',data.get('original_sl'))): continue
                data.update({'state':state.status,'tp1_hit':state.tp1_hit,'trail_sl':state.stop})
                if state.status in {"CLOSED","EXPIRED","INVALIDATED"}:
                    data["exit_timestamp"]=c.end.isoformat()
                    if events:
                        data["exit_reason"]=events[-1]
                trade.state_json=json.dumps(data)
                if signal.module == "MOMENTUM_EXPLOSION" and state.status in {"CLOSED", "INVALIDATED", "EXPIRED"}:
                    closed_signal_ids.add(signal.signal_id)
                for event in events:
                    payload={'stop':state.stop,'candle_end':c.end.isoformat()}
                    s.add(SignalEventRow(signal_id=trade.signal_id,event=event,payload_json=json.dumps(payload)))
                    if event == "SESSION_EXPIRED" or (
                        signal.module == "MOMENTUM_EXPLOSION" and event in {
                            "T1_PARTIAL","BOX_REENTRY_EXIT","TIME_STOP","SESSION_FORCE_EXIT",
                            "SL_HIT","TRAILING_SL_HIT",
                        }
                    ):
                        exit_meta={"source_signal_id":signal.signal_id,"exit_reason":event,
                                   "paper_mode":True,"order_placement":False}
                        is_partial = event == "T1_PARTIAL"
                        exit_module = (
                            "MOMENTUM_EXPLOSION_UPDATE" if is_partial
                            else f"{signal.module}_EXIT" if event == "SESSION_EXPIRED"
                            else "MOMENTUM_EXPLOSION_EXIT"
                        )
                        exit_price = float(signal.entry) if event == "SESSION_EXPIRED" else float(c.close)
                        exit_sig=Signal.create(signal.symbol,exit_module,
                                                signal.direction,event,c.end,exit_price,exit_meta)
                        exit_stamp=c.end.astimezone(__import__("zoneinfo").ZoneInfo(self.settings.timezone)).strftime("%d-%b-%Y %H:%M IST")
                        if event == "SESSION_EXPIRED":
                            exit_body=(f"🔔 {signal.symbol} — {signal.module.replace('_',' ')} EXIT\n"
                                       f"Direction: {'Call' if signal.direction=='CALL' else 'Put'}\n"
                                       "Reason: SESSION_EXPIRED\n"
                                       "Status: Signal expired at session close; no exit fill was recorded.\n"
                                       f"Time: {exit_stamp}\nSignal ID: {signal.signal_id}\n"
                                       "PAPER MODE — expiry alert only; no order has been placed.")
                        elif is_partial:
                            exit_body=(f"🔔 {signal.symbol} — MOMENTUM EXPLOSION T1 UPDATE\n"
                                       f"Direction: {'Call' if signal.direction=='CALL' else 'Put'}\n"
                                       "T1 reached: 50% partial reference; remaining 50% continues.\n"
                                       f"Breakeven stop: ₹{entry:.2f}\nTime: {exit_stamp}\n"
                                       f"Signal ID: {signal.signal_id}\n"
                                       "PAPER MODE — update only; no order has been placed.")
                        else:
                            exit_body=(f"🔔 {signal.symbol} — MOMENTUM EXPLOSION EXIT\n"
                                       f"Direction: {'Call' if signal.direction=='CALL' else 'Put'}\n"
                                       f"Reason: {event}\nExit reference: ₹{float(data.get('exit_price',c.close)):.2f}\n"
                                       f"Time: {exit_stamp}\nSignal ID: {signal.signal_id}\n"
                                       "PAPER MODE — exit alert only; no order has been placed.")
                        # The outbox row has a database FK to signals.signal_id.
                        # Flush the parent explicitly before inserting the child:
                        # the ORM mappings intentionally have no relationship() and
                        # PostgreSQL must not be left to infer mapper insert order.
                        s.add(SignalRow(signal_id=exit_sig.signal_id,symbol=exit_sig.symbol,
                                        module=exit_sig.module,direction=exit_sig.direction,
                                        setup=exit_sig.setup,timestamp=exit_sig.timestamp,
                                        entry=exit_sig.entry,metadata_json=json.dumps(exit_sig.metadata),
                                        relation="INDEPENDENT"))
                        s.flush()
                        s.add(OutboxRow(alert_id=exit_sig.signal_id,body=exit_body))
            s.commit()
        if hasattr(self, "engine_manager"):
            for signal_id in closed_signal_ids:
                self.engine_manager.mark_closed(signal_id, "MOMENTUM_EXPLOSION", closed_at=c.end)
            for signal_id in hybrid_closed_signal_ids:
                self.engine_manager.mark_closed(signal_id, "HYBRID_CALL_PUT", closed_at=c.end)
        if hybrid_closed:
            await self._evaluate_hybrid_guards()
    def _recover_interrupted_option_context(self):
        """Release option-enrichment alerts left waiting by a previous process."""
        from sqlalchemy import select

        recovered = 0
        with self.Session() as session:
            now = datetime.now(timezone.utc)
            rows = session.scalars(
                select(OutboxRow).where(
                    OutboxRow.status == "WAITING_CONTEXT",
                    OutboxRow.lease_until.is_not(None),
                    OutboxRow.lease_until < now,
                )
            ).all()
            for row in rows:
                row.body = row.body.replace(
                    "asynchronous_lookup_pending",
                    "option_context_unavailable_runtime_restart",
                )
                row.status = "PENDING"
                row.lease_until = None
                row.lease_owner = None
                row.last_error = "option_context_interrupted_by_runtime_restart"
                recovered += 1
            if recovered:
                session.commit()
        if recovered:
            log.warning(
                "Recovered %d alerts interrupted during option enrichment; "
                "they will be delivered with explicit unavailable context",
                recovered,
            )
        return recovered

    async def _resolve_option_context(self, sig, force=False):
        """Resolve a verified near-ATM option quote; never submit an order."""
        from datetime import date
        from .market_data.options import resolve_nearest_option, resolve_hybrid_option_suggestions
        if not force and not getattr(self.settings, "enable_option_context", False):
            return {"status": "UNAVAILABLE", "reason": "option_context_disabled"}
        instrument = next(
            (item for item in self.universe.instruments if item["symbol"] == sig.symbol),
            None,
        )
        if instrument is None:
            return {"status": "UNAVAILABLE", "reason": "underlying_instrument_not_found"}
        underlying_key = instrument["instrument_key"]
        spot_price = float(sig.entry)
        if instrument.get("segment") == "NSE_INDEX":
            spot_key = instrument["instrument_key"]
            spot_tick = getattr(self,"latest_ticks",{}).get(spot_key)
            if spot_tick is None:
                return {"status":"UNAVAILABLE","reason":"fresh_index_spot_tick_missing"}
            tick_age = (sig.timestamp - spot_tick.timestamp).total_seconds()
            if tick_age < -1 or tick_age > getattr(self.settings,"signal_tick_max_age_seconds",5):
                return {"status":"UNAVAILABLE","reason":"index_spot_tick_stale"}
            spot_price = float(spot_tick.price)
        today = sig.timestamp.astimezone(__import__("zoneinfo").ZoneInfo(self.settings.timezone)).date()
        cache_key = (underlying_key, today.isoformat())
        try:
            expiry = self.option_expiry_cache.get(cache_key)
            contracts = self.option_contract_cache.get(cache_key)
            if expiry is None or contracts is None:
                contracts_payload = await asyncio.wait_for(
                    self.client.option_contracts(underlying_key), timeout=getattr(self.settings, "option_request_timeout_seconds", 15)
                )
                contracts = contracts_payload.get("data") if isinstance(contracts_payload, dict) else None
                if not isinstance(contracts, list):
                    return {"status": "UNAVAILABLE", "reason": "invalid_option_contract_response"}
                expiries = set()
                for contract in contracts:
                    if not isinstance(contract, dict) or not contract.get("expiry"):
                        continue
                    try:
                        candidate = date.fromisoformat(str(contract["expiry"])[:10])
                    except ValueError:
                        continue
                    if candidate >= today:
                        expiries.add(candidate)
                if not expiries:
                    return {"status": "UNAVAILABLE", "reason": "no_valid_future_expiry"}
                expiry = min(expiries).isoformat()
                self.option_expiry_cache[cache_key] = expiry
                self.option_contract_cache[cache_key] = contracts
            chain = await asyncio.wait_for(
                self.client.option_chain(underlying_key, expiry), timeout=getattr(self.settings, "option_request_timeout_seconds", 15)
            )
            if sig.module == "HYBRID_CALL_PUT":
                return resolve_hybrid_option_suggestions(
                    chain, sig.direction, spot_price, expiry, contracts,
                    max_spread_pct=getattr(self.settings, "option_max_spread_pct", 2.0),
                    min_volume=getattr(self.settings, "option_min_volume", 1000),
                    min_open_interest=getattr(self.settings, "option_min_open_interest", 5000),
                )
            is_index = instrument.get("segment") == "NSE_INDEX"
            max_spread = (0.75 if is_index else 1.5) if sig.module == "MOMENTUM_EXPLOSION" else getattr(self.settings, "option_max_spread_pct", 2.0)
            result = resolve_nearest_option(
                chain, sig.direction, spot_price, expiry,
                max_spread_pct=max_spread,
                min_volume=0 if sig.module == "MOMENTUM_EXPLOSION" else getattr(self.settings, "option_min_volume", 1),
                min_open_interest=0 if sig.module == "MOMENTUM_EXPLOSION" else getattr(self.settings, "option_min_open_interest", 1),
            )
            return result
        except Exception as exc:
            log.warning("Option context unavailable for %s (%s): %r", sig.symbol, type(exc).__name__, exc)
            return {"status": "UNAVAILABLE", "reason": "upstox_option_lookup_failed"}

    async def _enrich_pending_option_context(self, sig, levels):
        """Resolve option details before releasing the durable Telegram alert."""
        try:
            async with self.option_enrichment_semaphore:
                option_context = await self._resolve_option_context(sig)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Keep the alert deliverable even when option enrichment fails.
            log.warning(
                "Option enrichment failed for %s (%s): %r",
                sig.signal_id, type(exc).__name__, exc,
            )
            option_context = {
                "status": "UNAVAILABLE",
                "reason": "option_context_enrichment_failed",
            }

        if option_context.get("status") == "AVAILABLE" and hasattr(self, "engine_manager"):
            self.engine_manager.on_option_resolved(sig, option_context)

        body = (format_hybrid_signal(sig, levels, options=option_context)
                if sig.module == "HYBRID_CALL_PUT" else format_signal(sig, levels, options=option_context))

        def release_waiting_alert():
            with self.Session() as session:
                result = session.execute(
                    update(OutboxRow)
                    .where(
                        OutboxRow.alert_id == sig.signal_id,
                        OutboxRow.status == "WAITING_CONTEXT",
                    )
                    .values(
                        body=body,
                        status="PENDING",
                        lease_until=None,
                        last_error=None,
                    )
                    .execution_options(synchronize_session=False)
                )
                session.commit()
                return result.rowcount == 1

        released = await asyncio.to_thread(release_waiting_alert)
        if not released:
            log.info(
                "Option context for %s was not applied because its alert already "
                "passed the enrichment deadline or was claimed",
                sig.signal_id,
            )

    async def _persist_signal(self,sig,candle):
        atr=float(sig.metadata.get('atr') or max(candle.high-candle.low,0))
        if sig.module == 'MOMENTUM_EXPLOSION' and sig.metadata.get('stop_loss') is not None:
            sl=float(sig.metadata['stop_loss'])
            momentum_params=getattr(self.momentum,"params",{})
            levels=calculate_levels(
                sig.entry,sl,sig.direction,
                float(sig.metadata.get('target_1_r',momentum_params.get('target_1_r',1.5))),
                float(sig.metadata.get('target_2_r',momentum_params.get('target_2_r',2.5))),
            )
        else:
            sl=structural_stop(sig,atr,self.settings.sl_atr_buffer)
            if sl is None: log.info('Rejected %s: structural stop unavailable',sig.signal_id); return
            levels=calculate_levels(sig.entry,sl,sig.direction,self.settings.target_1_r,self.settings.target_2_r)
        # Recheck the shared symbol lock after the 3-second confirmation wait;
        # another engine may have persisted a trade while this candidate waited.
        if sig.module == "MOMENTUM_EXPLOSION" and self._has_open_trade(sig.symbol):
            log.info("Momentum candidate %s blocked: another engine already has an active symbol trade",sig.signal_id)
            return False
        # Do not advance process-local deduplication/cooldown until the
        # signal, risk levels, trade state and alert outbox commit atomically.
        if sig.signal_id in self.coordinator.ids:
            return False
        self.coordinator.classify(sig)
        # Momentum Explosion alerts require a real, spread-qualified ATM/ITM
        # option contract. Never deliver an underlying-only pseudo-option alert.
        momentum_signal = sig.module == "MOMENTUM_EXPLOSION"
        if momentum_signal:
            semaphore=getattr(self,"option_enrichment_semaphore",asyncio.Semaphore(1))
            async with semaphore:
                option_context = await self._resolve_option_context(sig, force=True)
            if option_context.get("status") != "AVAILABLE":
                log.warning("Momentum signal %s suppressed: option contract unavailable (%s)",
                            sig.signal_id, option_context.get("reason"))
                return False
            sig.metadata["option_contract"] = dict(option_context)
        else:
            option_context = {
                "status": "UNAVAILABLE",
                "reason": "asynchronous_lookup_pending" if getattr(self.settings, "enable_option_context", False) else "option_context_disabled",
            }
        body=format_signal(sig,levels,options=option_context)
        with self.Session() as s:
            repo=SignalRepository(s)
            wait_only = False
            trade_state = None
            if not wait_only:
                trade_state = {
                    'state':'ENTRY_ACTIVE','entry':sig.entry,**levels,
                    'original_sl':sl,'tp1_hit':False,'trail_sl':sl,
                }
                if momentum_signal:
                    trade_state.update({
                        'atr':float(sig.metadata['atr']),
                        'box_high':float(sig.metadata['box_high']),
                        'box_low':float(sig.metadata['box_low']),
                        'entry_timestamp':sig.timestamp.isoformat(),
                        'partial_exit_pct':0,
                    })
            saved=repo.save_with_alert(
                sig,body,levels,trade_state,
                option_context_pending=(False if momentum_signal else bool(getattr(self.settings, "enable_option_context", False))),
                option_context_timeout_seconds=max(180, int(getattr(self.settings, "option_context_timeout_seconds", 180))),
            )
        if not saved:
            return False
        self.coordinator.accept(sig)
        if getattr(self.settings, "enable_option_context", False) and not momentum_signal:
            task = asyncio.create_task(self._enrich_pending_option_context(sig, levels))
            self.option_tasks.add(task)
            task.add_done_callback(self.option_tasks.discard)
        if sig.module == 'MOMENTUM_EXPLOSION':
            self.momentum.last_signal[sig.symbol] = sig.timestamp
        if sig.module == 'ORB_GAP':
            key = next((x['instrument_key'] for x in self.universe.instruments if x['symbol'] == sig.symbol), None)
            if key:
                self.orb_done.add((key, sig.timestamp.astimezone(__import__('zoneinfo').ZoneInfo(self.settings.timezone)).date()))
        return True
