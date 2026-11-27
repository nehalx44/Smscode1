"""Async SMSCode.gg v2 client (httpx, pooled keep-alive connections)."""
import httpx


class ApiError(Exception):
    def __init__(self, code, message="", status=0, retry_after=None):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status = status
        self.retry_after = retry_after


class SMSCode:
    def __init__(self, token: str, base_url: str = "https://api.smscode.gg/v2"):
        self.http = httpx.AsyncClient(
            base_url=base_url,
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            timeout=httpx.Timeout(15.0, connect=5.0),
            limits=httpx.Limits(max_connections=60, max_keepalive_connections=30),
        )

    async def close(self):
        await self.http.aclose()

    async def _req(self, method, path, *, params=None, json=None, idem=None):
        headers = {"Idempotency-Key": idem} if idem else None
        try:
            r = await self.http.request(
                method, path, params=params, json=json, headers=headers
            )
        except httpx.HTTPError as e:
            raise ApiError("NETWORK", str(e) or type(e).__name__)
        ra = r.headers.get("Retry-After")
        retry_after = int(ra) if ra and ra.isdigit() else None
        try:
            body = r.json()
        except ValueError:
            raise ApiError("BAD_RESPONSE", f"HTTP {r.status_code}", r.status_code, retry_after)
        if not body.get("success"):
            err = body.get("error") or {}
            raise ApiError(
                err.get("code", "UNKNOWN"), err.get("message", ""), r.status_code, retry_after
            )
        return body

    # ---- account / catalog ----
    async def balance(self):
        return (await self._req("GET", "/balance"))["data"]["balance"]

    async def countries(self):
        return (await self._req("GET", "/catalog/countries"))["data"]

    async def services(self):
        return (await self._req("GET", "/catalog/services"))["data"]

    async def products(self, country_id, platform_id, limit=50):
        params = {
            "country_id": country_id,
            "platform_id": platform_id,
            "sort": "price_asc",
            "limit": limit,
            "page": 1,
        }
        return (await self._req("GET", "/catalog/products", params=params))["data"]

    # ---- orders ----
    async def create(self, catalog_product_id, max_price, idem):
        body = {
            "catalog_product_id": catalog_product_id,
            "max_price": max_price,
            "policy": "cheapest",
            "quantity": 1,
        }
        r = await self._req("POST", "/orders/create", json=body, idem=idem)
        return r["data"]

    async def active(self):
        return (await self._req("GET", "/orders/active"))["data"]

    async def order(self, oid):
        return (await self._req("GET", f"/orders/{oid}"))["data"]

    async def orders(self, limit=15):
        return (await self._req("GET", "/orders", params={"limit": limit, "offset": 0}))["data"]

    async def cancel(self, oid):
        return (await self._req("POST", "/orders/cancel", json={"id": oid}))["data"]

    async def finish(self, oid):
        return (await self._req("POST", "/orders/finish", json={"id": oid}))["data"]

    async def resend(self, oid):
        return (await self._req("POST", "/orders/resend", json={"id": oid}))["data"]

    async def reactivate_cost(self, oid):
        r = await self._req("GET", f"/orders/{oid}/reactivate-options")
        return r["data"]["cost"]

    async def reactivate(self, oid, idem):
        r = await self._req("POST", "/orders/reactivate", json={"id": oid}, idem=idem)
        return r["data"]
