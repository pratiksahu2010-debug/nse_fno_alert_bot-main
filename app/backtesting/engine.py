"""Event-driven underlying-price backtester. OHLC ambiguity is resolved conservatively."""
import pandas as pd
from datetime import timedelta
from ..strategies.orb_gap import ORBGapStrategy
from ..strategies.momentum_explosion import MomentumExplosionStrategy
from ..strategies.signal_suite import SignalSuite
from ..risk.stop_loss import structural_stop
from ..risk.targets import calculate_levels
from ..risk.trade_manager import TradeState
from ..strategies.indicators import atr

class BacktestEngine:
    def __init__(self,orb=None,momentum=None,slippage_bps=5,brokerage_per_trade=20,other_costs_per_trade=0,signal_suite=None):
        self.orb=orb or ORBGapStrategy(); self.momentum=momentum or MomentumExplosionStrategy()
        self.signal_suite=signal_suite or SignalSuite()
        self.slip=slippage_bps/10000; self.fee=brokerage_per_trade+other_costs_per_trade
    def _simulate(self,df,i,sig,symbol):
        from ..risk.trade_manager import momentum_chandelier_stop, momentum_exit_reason
        from ..strategies.indicators import ema

        is_momentum = sig.module == "MOMENTUM_EXPLOSION"
        a=float(sig.metadata.get('atr') or 0)
        if is_momentum:
            try:
                raw_stop = sig.metadata.get("stop_loss")
                sl = float(raw_stop) if raw_stop is not None else structural_stop(sig, a)
                params = getattr(self.momentum, "params", {})
                target_1_r = float(sig.metadata.get("target_1_r", params.get("target_1_r", 1.5)))
                target_2_r = float(sig.metadata.get("target_2_r", params.get("target_2_r", 2.5)))
            except (TypeError, ValueError, OverflowError):
                return None
        else:
            sl=structural_stop(sig,a)
            target_1_r, target_2_r = 1.0, 2.0
        if sl is None:return None
        try:
            lv=calculate_levels(sig.entry,sl,sig.direction,target_1_r,target_2_r)
        except (TypeError, ValueError, OverflowError):
            return None
        state=TradeState(entry=sig.entry,stop=sl,direction=sig.direction)
        exit_price=None; reason='OPEN'; exit_ts=None
        future=df.iloc[i+1:]
        # These are intraday signal strategies: never carry a simulated position
        # into the next NSE session. Convert aware timestamps to the strategy zone.
        from zoneinfo import ZoneInfo
        zone=ZoneInfo(getattr(self.momentum,"params",{}).get("timezone","Asia/Kolkata"))
        if isinstance(future.index, pd.DatetimeIndex) and len(future):
            if future.index.tz is None:
                future_dates = future.index.date
                signal_day = (
                    sig.timestamp.astimezone(zone).date()
                    if sig.timestamp.tzinfo is not None else sig.timestamp.date()
                )
            else:
                future_dates = future.index.tz_convert(zone).date
                signal_day = (
                    sig.timestamp.astimezone(zone).date()
                    if sig.timestamp.tzinfo is not None else sig.timestamp.date()
                )
            future = future.loc[future_dates == signal_day]
        for j,(ts,bar) in enumerate(future.iterrows()):
            old_status=state.status
            if is_momentum:
                prefix_end = int(df.index.get_indexer([ts])[0]) + 1
                prefix = df.iloc[:prefix_end]
                active = df.iloc[i:prefix_end]
                ema_value = ema(prefix.close, int(self.momentum.params["ema_fast"])).iloc[-1]
                ema_value = float(ema_value) if pd.notna(ema_value) else None
                stop_hit = (
                    float(bar.low) <= state.stop
                    if sig.direction == "CALL"
                    else float(bar.high) >= state.stop
                )
                if stop_hit:
                    events=state.on_candle(float(bar.high),float(bar.low),lv['tp1'],lv['tp2'],None)
                elif ema_value is not None and (
                    (sig.direction == "CALL" and float(bar.close) < ema_value)
                    or (sig.direction == "PUT" and float(bar.close) > ema_value)
                ):
                    state.status="CLOSED"
                    events=["EMA9_CLOSE_EXIT"]
                else:
                    swing=None
                    if a>0 and state.tp1_hit:
                        swing=momentum_chandelier_stop(
                            sig.direction,
                            active.high.astype(float).tolist(),
                            active.low.astype(float).tolist(),
                            a,
                            float(sig.metadata.get("chandelier_atr",self.momentum.params.get("chandelier_atr",2.0))),
                        )
                    relative_volumes=self.momentum._relative_volume(prefix)
                    weak_bars=max(1,int(sig.metadata.get("weak_momentum_bars",2)))
                    exit_reason=momentum_exit_reason(
                        sig.direction,
                        active.close.astype(float).tolist(),
                        ema_value,
                        relative_volumes.iloc[-weak_bars:].tolist(),
                        weak_bars,
                        float(sig.metadata.get("exit_if_rvol_below",1.0)),
                    )
                    if exit_reason:
                        state.status="CLOSED"
                        events=[exit_reason]
                    else:
                        events=state.on_candle(float(bar.high),float(bar.low),lv['tp1'],lv['tp2'],swing)
            else:
                prior=future.iloc[max(0,j-3):j]
                swing=None
                if len(prior): swing=float(prior.low.min() if sig.direction=='CALL' else prior.high.max())
                events=state.on_candle(float(bar.high),float(bar.low),lv['tp1'],lv['tp2'],swing)
            if 'SL_HIT' in events or 'TRAILING_SL_HIT' in events:
                exit_price=sl if old_status=='ENTRY_ACTIVE' else state.stop; reason=events[0]; exit_ts=ts; break
            if 'TP2_HIT' in events: exit_price=lv['tp2']; reason='TP2_HIT'; exit_ts=ts; break
            if is_momentum and events and events[0] in {"EMA9_CLOSE_EXIT","RVOL_MOMENTUM_FADE_EXIT"}:
                exit_price=float(bar.close); reason=events[0]; exit_ts=ts; break
        if exit_price is None and len(future):
            exit_price=float(future.iloc[-1].close); exit_ts=future.index[-1]; reason='EOD'
        if exit_price is None:return None
        # Adverse slippage on both sides; CALL is long underlying, PUT is short underlying.
        if sig.direction=='CALL': entry_exec=sig.entry*(1+self.slip); exit_exec=exit_price*(1-self.slip); gross=exit_exec-entry_exec
        else: entry_exec=sig.entry*(1-self.slip); exit_exec=exit_price*(1+self.slip); gross=entry_exec-exit_exec
        pnl=gross-self.fee
        return {'signal_id':sig.signal_id,'symbol':symbol,'module':sig.module,'direction':sig.direction,'setup':sig.setup,'timestamp':sig.timestamp,'exit_timestamp':exit_ts,'entry':sig.entry,'entry_exec':entry_exec,'sl':sl,'tp1':lv['tp1'],'tp2':lv['tp2'],'exit':exit_price,'exit_exec':exit_exec,'reason':reason,'tp1_hit':state.tp1_hit,'gross_pnl':gross,'net_pnl':pnl,'fees':self.fee,'holding_minutes':(exit_ts-sig.timestamp).total_seconds()/60 if exit_ts is not None else 0}
    def run_momentum(self,df,symbol,index_df=None,timezone_name=None):
        """Backtest Momentum Explosion with the same index, gap, entry and exit gates as live."""
        from datetime import time
        from zoneinfo import ZoneInfo

        if df is None or df.empty:
            return pd.DataFrame()
        if not isinstance(df.index,pd.DatetimeIndex) or df.index.tz is None:
            raise ValueError("Momentum backtest requires timezone-aware 5m timestamps")
        history=df.sort_index().copy()
        if history.index.has_duplicates or not history.index.is_monotonic_increasing:
            raise ValueError("Momentum backtest requires unique chronological 5m timestamps")
        symbol_is_index=symbol.strip().upper() in {"NIFTY","NIFTY 50"}
        if index_df is None:
            if not symbol_is_index:
                raise ValueError("--index-input is required for non-NIFTY Momentum Explosion backtests")
            index_history=history
        else:
            if not isinstance(index_df.index,pd.DatetimeIndex) or index_df.index.tz is None:
                raise ValueError("NIFTY index confirmation data must have timezone-aware timestamps")
            index_history=index_df.sort_index().copy()
            if index_history.index.has_duplicates or not index_history.index.is_monotonic_increasing:
                raise ValueError("NIFTY index data requires unique chronological timestamps")
            if index_history.index.tz != history.index.tz:
                raise ValueError("Stock and NIFTY 5m indexes must use the same timezone")
        zone=ZoneInfo(timezone_name or self.momentum.params.get("timezone","Asia/Kolkata"))
        local_index=history.index.tz_convert(zone)
        session_days=[stamp.date() for stamp in local_index]
        gap_by_day={}
        previous_close=None
        for day in dict.fromkeys(session_days):
            positions=[position for position,value in enumerate(session_days) if value==day]
            day_bars=history.iloc[positions]
            day_stamps=[local_index[position] for position in positions]
            open_position=next(
                (position for position,stamp in zip(positions,day_stamps)
                 if stamp.time().replace(tzinfo=None)==time(9,15)),
                None,
            )
            if previous_close is not None and open_position is not None:
                day_open=float(history.iloc[open_position].open)
                gap_by_day[day]=(day_open-previous_close)/previous_close*100.0
            else:
                gap_by_day[day]=None
            # Only a complete 15:25–15:30 final bar may seed the next session's gap.
            if day_stamps and day_stamps[-1].time().replace(tzinfo=None)==time(15,25):
                previous_close=float(day_bars.close.iloc[-1])
            else:
                previous_close=None

        for name in ("last_signal","daily_counts","pending_breakouts"):
            value=getattr(self.momentum,name,None)
            if hasattr(value,"clear"):
                value.clear()
        rows=[]; last_exit=-1
        for i in range(40,len(history)):
            if i<=last_exit: continue
            stamp=history.index[i]
            index_prefix=index_history.loc[index_history.index<=stamp]
            if index_prefix.empty or index_prefix.index[-1]!=stamp:
                index_prefix=None
            sig=self.momentum.evaluate(
                symbol,history.iloc[:i+1],index_df=index_prefix,
                gap_pct=gap_by_day.get(session_days[i]),
            )
            if not sig:continue
            # WAIT_FOR_PULLBACK is an alert only, not an active simulated position.
            # It updates the pending breakout state exactly as the live runtime does.
            if sig.metadata.get("wait_for_pullback") or sig.metadata.get("entry_type")=="WAIT_FOR_PULLBACK":
                self.momentum.mark_persisted(sig)
                continue
            trade=self._simulate(history,i,sig,symbol)
            self.momentum.mark_persisted(sig)
            if trade:
                rows.append(trade)
                if trade['exit_timestamp'] is not None:last_exit=history.index.get_loc(trade['exit_timestamp'])
        return pd.DataFrame(rows)
    def run_orb(self,df,symbol):
        history=df.sort_index().copy(); rows=[]
        if history.empty:return pd.DataFrame(rows)
        # Separate by local session date; index timestamps should be timezone-aware IST or UTC.
        local_index=history.index.tz_convert('Asia/Kolkata') if history.index.tz is not None else history.index
        history=history.copy(); history['_session']=local_index.date
        dates=list(dict.fromkeys(history['_session'].tolist()))
        for di,day in enumerate(dates):
            daydf=history[history['_session']==day].drop(columns=['_session'])
            if len(daydf)<self.orb.range_minutes//5+2 or di==0:continue
            prevday=history[history['_session']==dates[di-1]].drop(columns=['_session'])
            prev_close=float(prevday.iloc[-1].close); day_open=float(daydf.iloc[0].open)
            n=self.orb.range_minutes//5; opening=daydf.iloc[:n]; hi=float(opening.high.max()); lo=float(opening.low.min())
            for j in range(n,len(daydf)):
                sig=self.orb.evaluate(symbol,day_open,prev_close,hi,lo, type('Bar',(),{'open':float(daydf.iloc[j].open),'close':float(daydf.iloc[j].close),'high':float(daydf.iloc[j].high),'low':float(daydf.iloc[j].low),'end':daydf.index[j]+timedelta(minutes=5)})(),daydf.index[j]+timedelta(minutes=5))
                if sig:
                    # ORB stop buffer uses true range of the breakout bar as conservative volatility proxy.
                    sig.metadata['atr']=max(float(daydf.iloc[j].high-daydf.iloc[j].low),0.01)
                    trade=self._simulate(daydf,j,sig,symbol)
                    if trade: rows.append(trade)
                    break
        return pd.DataFrame(rows)


    def run_signal_suite(self, five_minute_df, one_minute_df, symbol):
        """Replay a combined single-position portfolio without future 1m leakage."""
        if five_minute_df is None or one_minute_df is None or five_minute_df.empty or one_minute_df.empty:
            return pd.DataFrame()
        history = five_minute_df.sort_index().copy()
        minute_history = one_minute_df.sort_index().copy()
        if not isinstance(history.index, pd.DatetimeIndex) or not isinstance(minute_history.index, pd.DatetimeIndex):
            raise ValueError("Signal Suite replay requires DatetimeIndex inputs")
        if history.index.has_duplicates or minute_history.index.has_duplicates:
            raise ValueError("Signal Suite replay does not accept duplicate candle timestamps")
        if not history.index.is_monotonic_increasing or not minute_history.index.is_monotonic_increasing:
            raise ValueError("Signal Suite replay requires chronological candle timestamps")
        if history.index.tz != minute_history.index.tz:
            raise ValueError("5m and 1m replay indexes must use the same timezone")
        if hasattr(self.signal_suite, "last_signal"):
            self.signal_suite.last_signal.clear()

        # Precompute 1m close times once; each decision uses only completed bars.
        minute_ends = minute_history.index + pd.Timedelta(minutes=1)
        rows = []
        last_exit_index = -1
        for i in range(29, len(history)):
            if i <= last_exit_index:
                continue
            candle_end = history.index[i] + timedelta(minutes=5)
            prefix_end = int(minute_ends.searchsorted(candle_end, side="right"))
            minute_prefix = minute_history.iloc[:prefix_end]
            candidates = self.signal_suite.evaluate(symbol, history.iloc[:i + 1], minute_prefix)
            # These seven modules share one underlying portfolio: one open trade
            # per symbol, even when several modules trigger on the same candle.
            for signal in candidates:
                trade = self._simulate(history, i, signal, symbol)
                if not trade:
                    continue
                rows.append(trade)
                self.signal_suite.mark_persisted(signal)
                if trade["exit_timestamp"] is not None:
                    last_exit_index = int(history.index.get_indexer([trade["exit_timestamp"]])[0])
                break
        return pd.DataFrame(rows)
