from pydantic_settings import BaseSettings,SettingsConfigDict
from pydantic import Field,field_validator,model_validator
from zoneinfo import ZoneInfo
class Settings(BaseSettings):
    model_config=SettingsConfigDict(env_file='.env',extra='ignore',case_sensitive=False)
    upstox_access_token:str=''; upstox_api_key:str=''; upstox_api_secret:str=''; upstox_redirect_uri:str=''; upstox_token_path:str='.upstox_access_token.json'; telegram_bot_token:str=''; telegram_chat_id:str=''; database_url:str=''
    log_level:str='INFO'; timezone:str='Asia/Kolkata'; universe_path:str='config/nse_fno_universe.json'
    orb_range_minutes:int=Field(15,ge=5,le=15); orb_entry_cutoff:str='11:30'; orb_min_quality_score:int=Field(85,ge=40,le=100); momentum_entry_cutoff:str='14:45'
    momentum_cooldown_minutes:int=Field(30,ge=0); relative_volume_threshold:float=Field(1.8,gt=0)
    atr_expansion_threshold:float=Field(1.0,gt=0); structure_lookback:int=Field(6,ge=2); atr_period:int=Field(14,ge=2)
    adx_min:float=Field(22,ge=22,le=60); momentum_min_score:int=Field(0,ge=0,le=100)
    ema_fast:int=Field(9,ge=2); ema_slow:int=Field(21,ge=3); gap_min_pct:float=Field(1.0,ge=0)
    sl_atr_buffer:float=Field(.2,ge=0); target_1_r:float=Field(1,gt=0); target_2_r:float=Field(2,gt=0)
    websocket_stale_seconds:int=90; signal_tick_max_age_seconds:int=5; enable_live_runtime:bool=True
    # Telegram delivery is fail-closed until an operator explicitly enables it.
    enable_telegram_delivery:bool=False
    # Two independent CALL/PUT engines share a symbol-level arbiter.
    # Momentum Explosion and Hybrid remain signal-only; orders are never sent.
    enable_momentum_explosion_engine:bool=True
    enable_hybrid_engine:bool=True
    # New strategy suite stays opt-in until its historical out-of-sample review passes.
    enable_signal_suite:bool=False
    signal_suite_cooldown_minutes:int=Field(30,ge=0)
    signal_suite_rvol_min:float=Field(1.5,gt=0)
    enable_option_context:bool=True
    option_max_spread_pct:float=Field(2.0,gt=0,le=25)
    option_min_volume:int=Field(1000,ge=0)
    option_min_open_interest:int=Field(5000,ge=0)
    # Match the Upstox HTTP client's 15s default; 5s caused false lookup timeouts.
    option_request_timeout_seconds:int=Field(15,ge=5,le=60)
    # Bulk signal bursts need time for the rate-limited option-contract/chain queue.
    option_context_timeout_seconds:int=Field(180,ge=30,le=600)
    @field_validator('timezone')
    @classmethod
    def valid_timezone(cls,v): ZoneInfo(v); return v
    @field_validator('database_url')
    @classmethod
    def normalize_db(cls,v):
        if v.startswith('postgres://'): return v.replace('postgres://','postgresql+psycopg://',1)
        if v.startswith('postgresql://'): return v.replace('postgresql://','postgresql+psycopg://',1)
        return v
    @model_validator(mode='after')
    def validate_ema(self):
        if self.ema_fast>=self.ema_slow: raise ValueError('EMA_FAST must be less than EMA_SLOW')
        if self.orb_range_minutes not in (5,10,15): raise ValueError('ORB_RANGE_MINUTES must be 5, 10, or 15')
        return self

    # Hybrid CALL/PUT is independently configurable and shares the signal arbiter.
    enable_put:bool=True
    enable_call:bool=True
    hybrid_adx_min:float=Field(30,ge=1,le=60,validation_alias="ADX_MIN")
    rsi_put_min:float=Field(35,ge=0,le=100)
    rsi_put_max:float=Field(50,ge=0,le=100)
    rsi_call_min:float=Field(55,ge=0,le=100)
    rsi_call_max:float=Field(62,ge=0,le=100)
    ema_gap_max_pct:float=Field(.05,gt=0)
    atr_pct_max:float=Field(.40,gt=0)
    vwap_dist_max_pct_call:float=Field(.30,gt=0)
    vwap_dist_tier_pct:float=Field(.30,gt=0)
    rvol_min_call:float=Field(1.0,gt=0)
    rvol_tier_min:float=Field(1.0,gt=0)
    window_start:str="10:00"
    window_end:str="14:00"
    hybrid_sl_atr_mult:float=Field(1.5,gt=0,validation_alias="SL_ATR_MULT")
    hybrid_tp_atr_mult:float=Field(3.0,gt=0,validation_alias="TP_ATR_MULT")
    hybrid_exit_time:str=Field("15:15",validation_alias="EXIT_TIME")
    hybrid_cooldown_minutes:float=Field(30,ge=0,le=1440)
    max_signals_per_day:int=Field(0,ge=0)
    paper_mode:bool=True
    call_guard_min_signals:int=Field(30,ge=1)
    call_guard_min_net_r:float=0.0
    put_guard_min_signals:int=Field(50,ge=1)
    put_guard_min_net_r:float=0.10

    # Angel One SmartAPI market-data provider (default feed; set MARKET_DATA_PROVIDER=upstox to roll back).
    market_data_provider:str='angel'
    angel_api_key:str=''; angel_client_code:str=''; angel_password:str=''; angel_totp_secret:str=''
    angel_max_subscriptions:int=Field(1000,ge=1,le=1000)
    angel_queue_size:int=Field(5000,ge=100)
    angel_first_packet_timeout_seconds:int=Field(45,ge=10,le=300)
    angel_pong_timeout_seconds:int=Field(10,ge=3,le=20)
