"""Angel One SmartAPI authentication (password + TOTP). No new dependencies.

Secrets are never logged; exceptions carry only a status/message field.
"""
import base64
import hashlib
import hmac
import logging
import struct
import time

log = logging.getLogger(__name__)
BASE = "https://apiconnect.angelbroking.com"
LOGIN_PATH = "/rest/auth/angelbroking/user/v1/loginByPassword"
REFRESH_PATH = "/rest/auth/angelbroking/jwt/v1/generateTokens"


def totp_now(secret, at=None, digits=6, step=30):
    """RFC 6238 TOTP (SHA-1) from a base32 secret."""
    key = base64.b32decode(secret.replace(" ", "").upper() + "=" * (-len(secret.replace(" ", "")) % 8))
    counter = int((time.time() if at is None else at) // step)
    mac = hmac.new(key, struct.pack(">Q", counter), hashlib.sha1).digest()
    off = mac[-1] & 0x0F
    code = (struct.unpack(">I", mac[off:off + 4])[0] & 0x7FFFFFFF) % (10 ** digits)
    return str(code).zfill(digits)


class AngelAuthError(RuntimeError):
    pass


class AngelSession:
    """Holds jwt/refresh/feed tokens; re-login on demand or near expiry."""

    def __init__(self, api_key, client_code, password, totp_secret, http=None, max_age_seconds=6 * 3600):
        self.api_key, self.client_code = api_key, client_code
        self._password, self._totp_secret = password, totp_secret
        self._http = http
        self.max_age = max_age_seconds
        self.jwt = self.refresh_token = self.feed_token = None
        self.authenticated_at = None
        self.login_count = 0

    def configured(self):
        return all([self.api_key, self.client_code, self._password, self._totp_secret])

    def _headers(self):
        return {"Content-Type": "application/json", "Accept": "application/json",
                "X-UserType": "USER", "X-SourceID": "WEB", "X-PrivateKey": self.api_key,
                "X-ClientLocalIP": "127.0.0.1", "X-ClientPublicIP": "127.0.0.1",
                "X-MACAddress": "00:00:00:00:00:00"}

    async def _client(self):
        if self._http is None:
            import httpx
            self._http = httpx.AsyncClient(base_url=BASE, timeout=15)
        return self._http

    client = _client

    @property
    def valid(self):
        return bool(self.jwt and self.feed_token and self.authenticated_at
                    and time.time() - self.authenticated_at < self.max_age)

    def invalidate(self):
        self.jwt = self.feed_token = None
        self.authenticated_at = None

    async def login(self):
        if not self.configured():
            raise AngelAuthError("Angel One credentials are not fully configured")
        http = await self._client()
        body = {"clientcode": self.client_code, "password": self._password,
                "totp": totp_now(self._totp_secret)}
        resp = await http.post(LOGIN_PATH, json=body, headers=self._headers())
        payload = resp.json() if resp.content else {}
        data = payload.get("data") if isinstance(payload, dict) else None
        if resp.status_code != 200 or not payload.get("status") or not isinstance(data, dict):
            raise AngelAuthError(f"login failed: http={resp.status_code} "
                                 f"message={str(payload.get('message', ''))[:120]}")
        self.jwt, self.refresh_token, self.feed_token = (
            data.get("jwtToken"), data.get("refreshToken"), data.get("feedToken"))
        if not (self.jwt and self.feed_token):
            raise AngelAuthError("login response missing jwtToken/feedToken")
        self.jwt = self.jwt.removeprefix("Bearer ").strip()
        self.authenticated_at = time.time()
        self.login_count += 1
        log.info("Angel One login succeeded (count=%d)", self.login_count)

    async def ensure(self):
        if not self.valid:
            await self.login()
        return self

    def ws_headers(self):
        return {"Authorization": self.jwt, "x-api-key": self.api_key,
                "x-client-code": self.client_code, "x-feed-token": self.feed_token}
