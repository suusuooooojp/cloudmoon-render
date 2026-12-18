import asyncio
import json
import os
import subprocess
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import httpx

import cloudmoon_proxy as cm


class _FakeRequest:
    def __init__(self, headers=None, client_host="127.0.0.1"):
        self.headers = headers or {}
        self.client = SimpleNamespace(host=client_host)


class CloudMoonProxyUnitTests(unittest.TestCase):
    def test_extract_client_ip_headers_filters_loopback(self):
        self.assertEqual(cm._extract_client_ip_headers(_FakeRequest({}, "127.0.0.1")), {})
        self.assertEqual(cm._extract_client_ip_headers(_FakeRequest({"x-forwarded-for": "::1"}, "::1")), {})
        self.assertEqual(
            cm._extract_client_ip_headers(_FakeRequest({"x-forwarded-for": "203.0.113.5, 10.0.0.1"})),
            {"X-Forwarded-For": "203.0.113.5, 10.0.0.1", "X-Real-IP": "203.0.113.5"},
        )
        self.assertEqual(
            cm._extract_client_ip_headers(_FakeRequest({}, "198.51.100.42")),
            {"X-Forwarded-For": "198.51.100.42", "X-Real-IP": "198.51.100.42"},
        )

    def test_is_upstream_api_rate_limited(self):
        r429 = httpx.Response(429, json={"code": 0})
        r502 = httpx.Response(502, text="bad gateway")
        r80002 = httpx.Response(200, json={"code": 80002, "data": {}, "message": ""})
        r_ok = httpx.Response(200, json={"code": 0, "data": {"list": []}})
        r_40002 = httpx.Response(200, json={"code": 40002, "message": "login required"})

        self.assertTrue(cm._is_upstream_api_rate_limited(r429))
        self.assertTrue(cm._is_upstream_api_rate_limited(r502))
        self.assertTrue(cm._is_upstream_api_rate_limited(r80002))
        self.assertFalse(cm._is_upstream_api_rate_limited(r_ok))
        self.assertFalse(cm._is_upstream_api_rate_limited(r_40002))

    def test_request_upstream_api_fails_over_on_80002(self):
        calls = []

        async def _handler(request: httpx.Request) -> httpx.Response:
            calls.append(f"{request.url.scheme}://{request.url.host}")
            if request.url.host == "api.prod.cloudmoonapp.com":
                return httpx.Response(200, json={"code": 80002, "data": {}, "message": ""})
            return httpx.Response(200, json={"code": 0, "data": {"ok": True}})

        transport = httpx.MockTransport(_handler)

        async def _run():
            old_pref = cm._PREFERRED_API_ORIGIN
            cm._PREFERRED_API_ORIGIN = None
            try:
                async with httpx.AsyncClient(transport=transport) as client:
                    resp1 = await cm._request_upstream_api(client, "GET", "game/server_list?device_type=web", {})
                    self.assertEqual(resp1.json()["code"], 0)
                    self.assertEqual(calls[0], "https://api.prod.cloudmoonapp.com")
                    self.assertEqual(calls[1], "https://api.cloudmoon.cloudbatata.com")
                    self.assertEqual(cm._PREFERRED_API_ORIGIN, "https://api.cloudmoon.cloudbatata.com")

                    # Subsequent call should prefer api.cloudmoon.cloudbatata.com directly
                    resp2 = await cm._request_upstream_api(client, "GET", "game/server_list?device_type=web", {})
                    self.assertEqual(resp2.json()["code"], 0)
                    self.assertEqual(calls[2], "https://api.cloudmoon.cloudbatata.com")
            finally:
                cm._PREFERRED_API_ORIGIN = old_pref

        asyncio.run(_run())

    def test_request_upstream_api_respects_total_budget(self):
        calls = []

        async def _slow_handler(request: httpx.Request) -> httpx.Response:
            calls.append(request.url.host)
            await asyncio.sleep(0.4)
            return httpx.Response(503, text="overloaded")

        transport = httpx.MockTransport(_slow_handler)

        async def _run():
            old_pref = cm._PREFERRED_API_ORIGIN
            cm._PREFERRED_API_ORIGIN = None
            try:
                async with httpx.AsyncClient(transport=transport) as client:
                    resp = await cm._request_upstream_api(
                        client,
                        "POST",
                        "login/pwd",
                        {},
                        content=b"{}",
                        timeout=1.5,
                        total_budget=1.0,
                    )
                    self.assertEqual(resp.status_code, 503)
                    # Budget stops failover early instead of hitting all 5 hosts sequentially
                    self.assertLess(len(calls), len(cm._API_FAILOVER_HOSTS))
            finally:
                cm._PREFERRED_API_ORIGIN = old_pref

        asyncio.run(_run())

    def test_transform_js_patches_oauth_phone_list_and_guest_play(self):
        sample_modal = (
            'async function init(){await Te(i),await Be(Q),s(v,!1)}'
            'async function x(){if(parseInt(e(w))===0){pt(t()("toast.selectServer"),null);return}'
            's(r,!0),s(_,!0),s(g,setTimeout(()=>{Ee()},6e4));try{await Me()}catch(i){console.log(i)}}'
            'async function J(){if(parseInt(e(w))===0){pt(t()("toast.selectServer"),null);return}'
            's(r,!0),s(_,!0);try{await B()}catch(i){console.log(i)}}'
            'async function dt(){s(r,!0);let i=await Pe(e(O),e(tt));if(!i)return;}'
        )
        out_modal = cm._transform_js(sample_modal, is_runsite=False)
        self.assertIn('!window.location.host.endsWith("cloudmoonapp.com")', out_modal)
        self.assertIn("s(v,!0),s(T,", out_modal)
        self.assertIn("e(v)||s(v,!1)", out_modal)
        self.assertIn("if(e(r))return;s(r,!0);", out_modal)
        self.assertIn("Promise.race([Pe(e(O),e(tt))", out_modal)
        self.assertIn("finally{s(r,!1)}", out_modal)
        self.assertIn("code===80002", out_modal)

        sample_api = (
            'let L=null;function de(){if(L)return L;try{const e=sessionStorage.getItem("api_host");if(e)return L=e,e}catch{}return null}'
            'function Qe(e){const t=document.createElement("script");return t.src="https://accounts.google.com/gsi/client",t.async=!0,t.defer=!0,document.head.appendChild(t),new Promise(n=>{t.onload=()=>{n()}})}'
            'function Ze(e){const t=document.createElement("script");return t.src="https://appleid.cdn-apple.com/appleauth/static/jsapi/appleid/1/en_US/appleid.auth.js",t.async=!0,t.defer=!0,document.head.appendChild(t),new Promise(n=>{t.onload=()=>{n()}})}'
            'const w=de(),_=w?[w,...F.filter(m=>m!==w),...N.filter(m=>m!==w)]:[...F,...N];'
            'async function B(){var e,t;try{const n=await (await y("/phone/list")).json();'
            'return n}catch{}}async function He(e,t){const n=i(M),s=i(_e);'
            'let a=0;try{let o=localStorage.getItem("selectedServer")||0;a=parseInt(o)}catch{}}'
        )
        out_api = cm._transform_js(sample_api, is_runsite=False)
        self.assertIn('e.startsWith(window.location.origin+"/cloudmoon/api")', out_api)
        self.assertIn("await B();n=i(M)", out_api)
        self.assertIn('[...new Set(', out_api)
        self.assertIn('return Promise.resolve()', out_api)

        sample_launcher = (
            'async function ge(r){let o;if(!Ke(r.is_guest_available))return;'
            'if(!((o=t())!=null&&o.token)){'
            'localStorage.setItem("lastItemBeforeLogin",JSON.stringify(r)),'
            'C("start_game_btn_no_login",{game:r.id}),Ze.set(!0);return}'
            'if(!h().android_id)return;C("go")}'
        )
        out_launcher = cm._transform_js(sample_launcher, is_runsite=False)
        self.assertIn('Ke(r.is_guest_available)&&!r.h5', out_launcher)
        self.assertIn('/ja/game/', out_launcher)
        self.assertNotIn('!h().android_id', out_launcher)

        # Also verify live 2026-12 SvelteKit bundles (0.Sx7i18UG.js, BVoEMRC-.js, 2.DodWVwHM.js)
        live_modal = (
            'let e=H("0"),r=H(!1),c=H(!1),x=H(""),b=H([]);'
            'async function init(){await Te(i),await Be(Q),s(c,!1)}'
            'async function O(){if(parseInt(t(w))===0){pt(e()("toast.selectServer"),null);return}'
            's(r,!0),s(g,!0),s(v,setTimeout(()=>{Oe()},6e4));try{await Me()}catch(i){console.log(i)}}'
            'async function dt(){s(r,!0);let i=await Pe(t(u),t(m));if(!i)return;}'
        )
        out_live_modal = cm._transform_js(live_modal, is_runsite=False)
        self.assertIn('s(c,!0),s(x,', out_live_modal)
        self.assertIn('t(c)||s(c,!1)', out_live_modal)
        self.assertIn('if(t(r))return;s(r,!0);', out_live_modal)

        live_launcher = (
            'async function f(r,s){'
            'if((_=a())!=null&&_.is_guest&&!Ze(r.is_guest_available)){return}'
            'if(!((c=a())!=null&&c.token)){'
            'localStorage.setItem("lastItemBeforeLogin",JSON.stringify({...r,source:s})),'
            'D("start_game_btn_no_login",{game:r.id},s),Ke.set(!0);return}'
            'if(!w().android_id)return;'
            '}'
        )
        out_live_launcher = cm._transform_js(live_launcher, is_runsite=False)
        self.assertIn('if(Ze(r.is_guest_available)&&!r.h5)', out_live_launcher)
        self.assertNotIn('!w().android_id', out_live_launcher)

        live_runsite = (
            'async function rs(){'
            'if(!1){}'
            'else if(n===`kickout`){if(ze.set(`ERROR`),Z.cleanup(),a===`no_time`||a===`time_run_out`){console.log(a);return}'
            'if(a===`manually_kickout`){X.info({title:`x`}).then(()=>{X.clear(),window.name=``,window.location.href=`/`});return}}'
            'else if(n===`touchState`)F.enableTouch=a===`true`;'
            'if(Z.getManager()?.dataChannelOpen===!1){if(Me(fetch,{failedStage:`ice`,failedReason:`dc_closed`,error:{code:`dc_closed`}}),ze.set(`ERROR`)){}return}'
            'if(Z.getManager()?.pc?.connectionState!==`connected`){if(Me(fetch,{failedStage:`ice`,failedReason:`ice_failed`,error:{code:`pc_failed`}}),ze.set(`ERROR`)){}return}'
            'A=setInterval(()=>{let e=Date.now()-p(D);R(ze)===`READY`&&e>=24e4&&!p(O)&&(H(O,!0))},1e4);'
            'if(!a)throw Error(V(`session.invalid`));xt.set(a);'
            'function Mn(e){return[...new Set([e.coordinatorHost,e.coordinatorTunnel,e.coordinatorCloudfront])].filter(Boolean)}'
            '}'
        )
        out_live_rs = cm._transform_js(live_runsite, is_runsite=True)
        self.assertIn('window.__cmAutoReconnect?.(a)', out_live_rs)
        self.assertIn('a===`manually_kickout`||a===`manually_disconnect`||a===`multiple_connection`', out_live_rs)
        self.assertIn('F.enableTouch=!0', out_live_rs)
        self.assertIn('window.__cmAutoReconnect("dc_closed")', out_live_rs)
        self.assertIn('window.__cmAutoReconnect("ice_failed")', out_live_rs)
        self.assertIn('if(!1)R(ze)===`READY`', out_live_rs)
        self.assertIn('window.__cm_session=a,xt.set(a)', out_live_rs)
        self.assertIn('__sh_ws_host=', out_live_rs)

        for snippet in (out_modal, out_api, out_launcher, out_live_modal, out_live_launcher, out_live_rs):
            with tempfile.NamedTemporaryFile("w", suffix=".mjs", delete=False) as tf:
                tf.write(snippet)
                path = tf.name
            try:
                res = subprocess.run(["node", "--check", path], capture_output=True, text=True)
                self.assertEqual(res.returncode, 0, res.stderr)
            finally:
                os.unlink(path)

    def test_assets_proxy_uses_no_cache_for_transformed_js(self):
        from fastapi import FastAPI

        test_app = FastAPI()
        test_app.include_router(cm.router)

        async def _run():
            key = "_app/immutable/nodes/0.test.js"
            cm._CACHE[key] = b"console.log('ok');"
            try:
                transport = httpx.ASGITransport(app=test_app)
                async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as tc:
                    resp = await tc.get("/_app/immutable/nodes/0.test.js")
                    self.assertEqual(resp.status_code, 200)
                    self.assertEqual(resp.headers.get("cache-control"), "no-cache")
            finally:
                cm._CACHE.pop(key, None)

        asyncio.run(_run())


    def test_api_cache_does_not_store_80002(self):
        from fastapi import FastAPI

        test_app = FastAPI()
        test_app.include_router(cm.router)

        responses = iter([
            httpx.Response(200, json={"code": 80002, "data": {}, "message": ""}),
            httpx.Response(200, json={"code": 0, "data": [{"id": 1, "name": "US"}]}),
        ])

        async def _fake_upstream(client, method, path_and_query, headers, content=None, timeout=None):
            return next(responses)

        async def _run():
            cm._API_CACHE.clear()
            with patch.object(cm, "_request_upstream_api", side_effect=_fake_upstream):
                transport = httpx.ASGITransport(app=test_app)
                async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as tc:
                    r1 = await tc.get("/cloudmoon/api/game/server_list?device_type=web&site=cm")
                    self.assertEqual(r1.status_code, 200)
                    self.assertEqual(r1.json()["code"], 80002)
                    self.assertEqual(len(cm._API_CACHE), 0)

                    r2 = await tc.get("/cloudmoon/api/game/server_list?device_type=web&site=cm")
                    self.assertEqual(r2.status_code, 200)
                    self.assertEqual(r2.json()["code"], 0)
                    self.assertEqual(len(cm._API_CACHE), 1)
            cm._API_CACHE.clear()

        asyncio.run(_run())

    def test_transform_html_disables_hover_preload(self):
        sample = '<html><head><meta charset="utf-8"></head><body data-sveltekit-preload-data="hover" data-sveltekit-preload-code="hover"></body></html>'
        out = cm._transform_html(sample)
        self.assertIn('data-sveltekit-preload-data="off"', out)
        self.assertIn('data-sveltekit-preload-code="off"', out)


    def test_home_does_not_start_background_refill(self):
        from fastapi import FastAPI

        self.assertIn(
            "if ((window.location.pathname || '').startsWith('/run-site')) {\n      setInterval(claimPlaytimeRefill, 30000);",
            cm._CM_ENGINE_JS,
        )

        test_app = FastAPI()
        test_app.include_router(cm.router)

        async def _fake_upstream(client, method, path_and_query, headers, content=None, timeout=None):
            return httpx.Response(200, json={"code": 0, "data": {"user_id": 1}})

        async def _run():
            cm._ACTIVE_CM_SESSIONS.clear()
            with patch.object(cm, "_request_upstream_api", side_effect=_fake_upstream):
                transport = httpx.ASGITransport(app=test_app)
                async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as tc:
                    resp = await tc.get("/cloudmoon/api/user/info", headers={"x-user-token": "tok-home-test"})
                    self.assertEqual(resp.status_code, 200)
                    self.assertNotIn("tok-home-test", cm._ACTIVE_CM_SESSIONS)
            cm._ACTIVE_CM_SESSIONS.clear()

        asyncio.run(_run())

    def test_request_upstream_api_cools_down_failed_hosts(self):
        calls = []

        async def _handler(request: httpx.Request) -> httpx.Response:
            calls.append(request.url.host)
            if request.url.host == "api.prod.cloudmoonapp.com":
                return httpx.Response(503, text="unavailable")
            return httpx.Response(200, json={"code": 0, "data": {"ok": True}})

        transport = httpx.MockTransport(_handler)

        async def _run():
            old_pref = cm._PREFERRED_API_ORIGIN
            old_cd = dict(cm._API_HOST_COOLDOWN_UNTIL)
            cm._PREFERRED_API_ORIGIN = None
            cm._API_HOST_COOLDOWN_UNTIL.clear()
            try:
                async with httpx.AsyncClient(transport=transport) as client:
                    r1 = await cm._request_upstream_api(client, "GET", "game/server_list?device_type=web", {})
                    self.assertEqual(r1.status_code, 200)
                    self.assertGreater(cm._API_HOST_COOLDOWN_UNTIL.get("https://api.prod.cloudmoonapp.com", 0.0), 0.0)
                    cm._PREFERRED_API_ORIGIN = None
                    r2 = await cm._request_upstream_api(client, "GET", "game/server_list?device_type=web", {})
                    self.assertEqual(r2.status_code, 200)
                    self.assertEqual(calls[2], "api.cloudmoon.cloudbatata.com")
            finally:
                cm._PREFERRED_API_ORIGIN = old_pref
                cm._API_HOST_COOLDOWN_UNTIL.clear()
                cm._API_HOST_COOLDOWN_UNTIL.update(old_cd)

        asyncio.run(_run())

    def test_diag_summary_endpoint_and_stats(self):
        from fastapi import FastAPI

        test_app = FastAPI()
        test_app.include_router(cm.router)

        async def _run():
            cm._CM_DIAG_LOGS.clear()
            cm._CM_ENDPOINT_STATS.clear()
            cm._cm_record_stat("api:test/slow", 1450, ok=True, status=200, last_host="https://api.prod.cloudmoonapp.com")
            cm._cm_diag_log("warning", "api", "api_slow_or_failover", path="test/slow", elapsed_ms=1450, status=200)
            transport = httpx.ASGITransport(app=test_app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as tc:
                resp = await tc.get("/cloudmoon/diag-summary?limit=20")
                self.assertEqual(resp.status_code, 200)
                data = resp.json()
                self.assertTrue(data["ok"])
                self.assertIn("prewarm", data)
                self.assertIn("caches", data)
                self.assertTrue(any(s["endpoint"] == "api:test/slow" and s["max_ms"] == 1450 for s in data["stats"]))
                self.assertTrue(any(l["event"] == "api_slow_or_failover" for l in data["logs"]))

        asyncio.run(_run())

    def test_engine_js_has_collapsible_log_viewer_and_valid_syntax(self):
        self.assertIn("__cm_log_dock", cm._CM_ENGINE_JS)
        self.assertIn("__cm_log_tuck", cm._CM_ENGINE_JS)
        self.assertIn("__cm_log_tab_bn", cm._CM_ENGINE_JS)
        self.assertIn("__cm_log_close", cm._CM_ENGINE_JS)
        self.assertIn("__cm_log_tucked", cm._CM_ENGINE_JS)
        self.assertIn("pc_disconnected", cm._CM_ENGINE_JS)
        self.assertIn("datachannel_closed", cm._CM_ENGINE_JS)
        self.assertIn("/cloudmoon/api/web/ad?sync=1", cm._CM_ENGINE_JS)
        self.assertIn("connJson.data.web_path", cm._CM_ENGINE_JS)
        with tempfile.NamedTemporaryFile("w", suffix=".js", delete=False) as tf:
            tf.write(cm._CM_ENGINE_JS)
            path = tf.name
        try:
            res = subprocess.run(["node", "--check", path], capture_output=True, text=True)
            self.assertEqual(res.returncode, 0, res.stderr)
        finally:
            os.unlink(path)

    def test_http_clients_disable_transport_retries_and_use_fast_api_timeout(self):
        async def _run():
            old_http = cm._HTTP_CLIENT
            old_api = cm._API_HTTP_CLIENT
            cm._HTTP_CLIENT = None
            cm._API_HTTP_CLIENT = None
            try:
                c_general = cm._get_http_client()
                c_api = cm._get_api_http_client()
                self.assertLessEqual(c_api.timeout.connect, 2.5)
                self.assertLessEqual(c_general.timeout.connect, 4.0)
                if not cm._HAS_PROXY_ENV:
                    self.assertEqual(c_general._transport._pool._retries, 0)
                    self.assertEqual(c_api._transport._pool._retries, 0)
                await c_general.aclose()
                await c_api.aclose()
            finally:
                cm._HTTP_CLIENT = old_http
                cm._API_HTTP_CLIENT = old_api

        asyncio.run(_run())

    def test_reward_80002_does_not_cooldown_or_clear_preferred_host(self):
        calls = []

        async def _handler(request: httpx.Request) -> httpx.Response:
            calls.append((request.url.host, request.url.path))
            return httpx.Response(200, json={"code": 80002, "data": {}, "message": "cooldown"})

        transport = httpx.MockTransport(_handler)

        async def _run():
            old_pref = cm._PREFERRED_API_ORIGIN
            old_cd = dict(cm._API_HOST_COOLDOWN_UNTIL)
            old_net = dict(cm._API_HOST_NET_ERR_UNTIL)
            cm._PREFERRED_API_ORIGIN = "https://api.prod.cloudmoonapp.com"
            cm._API_HOST_COOLDOWN_UNTIL.clear()
            cm._API_HOST_NET_ERR_UNTIL.clear()
            try:
                async with httpx.AsyncClient(transport=transport) as client:
                    resp = await cm._request_upstream_api(
                        client, "POST", "ad/gpt_reward?device_type=web&site=cm", {}, content=b"{}"
                    )
                    self.assertEqual(resp.json()["code"], 80002)
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(cm._PREFERRED_API_ORIGIN, "https://api.prod.cloudmoonapp.com")
                    self.assertNotIn("https://api.prod.cloudmoonapp.com", cm._API_HOST_COOLDOWN_UNTIL)
            finally:
                cm._PREFERRED_API_ORIGIN = old_pref
                cm._API_HOST_COOLDOWN_UNTIL.clear()
                cm._API_HOST_COOLDOWN_UNTIL.update(old_cd)
                cm._API_HOST_NET_ERR_UNTIL.clear()
                cm._API_HOST_NET_ERR_UNTIL.update(old_net)

        asyncio.run(_run())

    def test_connect_timeout_deprioritizes_dead_host_behind_rate_limited(self):
        calls = []

        async def _handler(request: httpx.Request) -> httpx.Response:
            calls.append(request.url.host)
            if request.url.host == "api.prod.cloudmoonapp.com":
                raise httpx.ConnectTimeout("timed out")
            return httpx.Response(200, json={"code": 0, "data": {"ok": True}})

        transport = httpx.MockTransport(_handler)

        async def _run():
            old_pref = cm._PREFERRED_API_ORIGIN
            old_cd = dict(cm._API_HOST_COOLDOWN_UNTIL)
            old_net = dict(cm._API_HOST_NET_ERR_UNTIL)
            cm._PREFERRED_API_ORIGIN = None
            cm._API_HOST_COOLDOWN_UNTIL.clear()
            cm._API_HOST_NET_ERR_UNTIL.clear()
            try:
                async with httpx.AsyncClient(transport=transport) as client:
                    r1 = await cm._request_upstream_api(client, "GET", "phone/list?device_type=web", {})
                    self.assertEqual(r1.status_code, 200)
                    self.assertEqual(calls[0], "api.prod.cloudmoonapp.com")
                    self.assertEqual(calls[1], "api.cloudmoon.cloudbatata.com")
                    self.assertGreater(cm._API_HOST_NET_ERR_UNTIL.get("https://api.prod.cloudmoonapp.com", 0.0), 0.0)

                    # Even if other hosts enter rate-limit cooldown, net-failed host sorts strictly last
                    cm._PREFERRED_API_ORIGIN = None
                    for h in cm._API_FAILOVER_HOSTS[1:]:
                        cm._API_HOST_COOLDOWN_UNTIL[h] = cm.time.monotonic() + 60.0
                    calls.clear()
                    r2 = await cm._request_upstream_api(client, "GET", "phone/list?device_type=web", {})
                    self.assertEqual(r2.status_code, 200)
                    self.assertEqual(calls[0], "api.cloudmoon.cloudbatata.com")
            finally:
                cm._PREFERRED_API_ORIGIN = old_pref
                cm._API_HOST_COOLDOWN_UNTIL.clear()
                cm._API_HOST_COOLDOWN_UNTIL.update(old_cd)
                cm._API_HOST_NET_ERR_UNTIL.clear()
                cm._API_HOST_NET_ERR_UNTIL.update(old_net)

        asyncio.run(_run())

    def test_auto_claim_upstream_reward_waits_for_maturation_and_stops_on_80002(self):
        events = []

        async def _fake_sleep(sec):
            events.append(("sleep", sec))

        async def _handler_factory(reward_code):
            async def _handler(request: httpx.Request) -> httpx.Response:
                events.append(("req", request.url.path))
                if request.url.path.endswith("/web/ad"):
                    return httpx.Response(200, json={"code": 0, "data": {"rewardHash": "h123", "adSource": "playwire"}})
                return httpx.Response(200, json={"code": reward_code, "data": {}})
            return _handler

        async def _run():
            old_sessions = dict(cm._ACTIVE_CM_SESSIONS)
            old_last = dict(cm._CM_LAST_REWARD_AT)
            cm._CM_LAST_REWARD_AT.clear()
            try:
                # 1) Normal claim waits >=3s before ad/gpt_reward and succeeds
                with patch.object(cm.asyncio, "sleep", side_effect=_fake_sleep):
                    h_ok = await _handler_factory(0)
                    async with httpx.AsyncClient(transport=httpx.MockTransport(h_ok)) as client:
                        ok = await cm._auto_claim_upstream_reward(client, {"x-user-token": "tok-rw-1"}, "com.roblox.client", rounds=1, force=True)
                self.assertTrue(ok)
                self.assertEqual([e[0] for e in events], ["req", "sleep", "req"])
                self.assertGreaterEqual(events[1][1], 3.0)

                # 2) 80002 business cooldown stops cleanly without retrying alt_source
                events.clear()
                with patch.object(cm.asyncio, "sleep", side_effect=_fake_sleep):
                    h_80002 = await _handler_factory(80002)
                    async with httpx.AsyncClient(transport=httpx.MockTransport(h_80002)) as client:
                        ok2 = await cm._auto_claim_upstream_reward(client, {"x-user-token": "tok-rw-2"}, "com.roblox.client", rounds=1, force=True)
                self.assertFalse(ok2)
                self.assertEqual([e for e in events if e[0] == "req"], [("req", "/web/ad"), ("req", "/ad/gpt_reward")])
            finally:
                cm._ACTIVE_CM_SESSIONS.clear()
                cm._ACTIVE_CM_SESSIONS.update(old_sessions)
                cm._CM_LAST_REWARD_AT.clear()
                cm._CM_LAST_REWARD_AT.update(old_last)

        asyncio.run(_run())

    def test_web_ad_sync_awaits_reward_claim(self):
        from fastapi import FastAPI

        test_app = FastAPI()
        test_app.include_router(cm.router)
        awaited = []

        async def _fake_claim(client, req_headers, game_pkg="com.roblox.client", rounds=1, force=False):
            awaited.append((req_headers.get("x-user-token"), game_pkg, rounds, force))
            return True

        async def _run():
            old_sessions = dict(cm._ACTIVE_CM_SESSIONS)
            try:
                with patch.object(cm, "_auto_claim_upstream_reward", side_effect=_fake_claim):
                    transport = httpx.ASGITransport(app=test_app)
                    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as tc:
                        resp = await tc.post(
                            "/cloudmoon/api/web/ad?sync=1",
                            headers={"x-user-token": "tok-sync-1"},
                            json={"game_name": "com.roblox.client"},
                        )
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(awaited, [("tok-sync-1", "com.roblox.client", 1, True)])
            finally:
                cm._ACTIVE_CM_SESSIONS.clear()
                cm._ACTIVE_CM_SESSIONS.update(old_sessions)

        asyncio.run(_run())

    def test_background_refill_does_not_refresh_session_and_home_web_ad_skips_registration(self):
        from fastapi import FastAPI

        self.assertNotIn("} else {\n      claimPlaytimeRefill(true);", cm._CM_ENGINE_JS)
        self.assertIn("X-CM-Runsite", cm._CM_ENGINE_JS)

        test_app = FastAPI()
        test_app.include_router(cm.router)

        async def _ok_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/web/ad"):
                return httpx.Response(200, json={"code": 0, "data": {"rewardHash": "h1", "adSource": "playwire"}})
            return httpx.Response(200, json={"code": 0, "data": {}})

        async def _expired_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"code": 40002, "data": {}, "message": "expired"})

        async def _run():
            old_sessions = dict(cm._ACTIVE_CM_SESSIONS)
            old_last = dict(cm._CM_LAST_REWARD_AT)
            cm._ACTIVE_CM_SESSIONS.clear()
            cm._CM_LAST_REWARD_AT.clear()
            try:
                cm._ACTIVE_CM_SESSIONS["tok-bg"] = {
                    "headers": {"x-user-token": "tok-bg"},
                    "game_pkg": "com.roblox.client",
                    "last_seen": 1000.0,
                }
                async with httpx.AsyncClient(transport=httpx.MockTransport(_ok_handler)) as client:
                    with patch.object(cm.asyncio, "sleep", return_value=None):
                        ok = await cm._auto_claim_upstream_reward(
                            client, {"x-user-token": "tok-bg"}, "com.roblox.client", rounds=1, force=True, refresh_session=False
                        )
                self.assertTrue(ok)
                self.assertEqual(cm._ACTIVE_CM_SESSIONS["tok-bg"]["last_seen"], 1000.0)
                cm._prune_stale_cm_sessions(now=1000.0 + cm._CM_SESSION_TTL_SEC + 5.0)
                self.assertNotIn("tok-bg", cm._ACTIVE_CM_SESSIONS)

                # Expired auth token (40002) evicts session immediately
                cm._ACTIVE_CM_SESSIONS["tok-exp"] = {
                    "headers": {"x-user-token": "tok-exp"},
                    "game_pkg": "com.roblox.client",
                    "last_seen": cm.time.time(),
                }
                async with httpx.AsyncClient(transport=httpx.MockTransport(_expired_handler)) as client:
                    await cm._auto_claim_upstream_reward(
                        client, {"x-user-token": "tok-exp"}, "com.roblox.client", rounds=1, force=True
                    )
                self.assertNotIn("tok-exp", cm._ACTIVE_CM_SESSIONS)

                # Home web/ad without X-CM-Runsite or ?sync=1 must NOT register a background refill session
                async def _noop_claim(*args, **kwargs):
                    return True

                with patch.object(cm, "_auto_claim_upstream_reward", side_effect=_noop_claim), \
                     patch.object(cm, "_request_upstream_api", return_value=httpx.Response(200, json={"code": 0, "data": {}})):
                    transport = httpx.ASGITransport(app=test_app)
                    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as tc:
                        r_home = await tc.post(
                            "/cloudmoon/api/web/ad",
                            headers={"x-user-token": "tok-home-only"},
                            json={"game_name": "com.roblox.client"},
                        )
                        self.assertEqual(r_home.status_code, 200)
                        self.assertNotIn("tok-home-only", cm._ACTIVE_CM_SESSIONS)

                        r_rs = await tc.post(
                            "/cloudmoon/api/web/ad",
                            headers={"x-user-token": "tok-runsite-active", "X-CM-Runsite": "1"},
                            json={"game_name": "com.roblox.client"},
                        )
                        self.assertEqual(r_rs.status_code, 200)
                        self.assertIn("tok-runsite-active", cm._ACTIVE_CM_SESSIONS)

                        r_out = await tc.post(
                            "/cloudmoon/api/user/logout",
                            headers={"x-user-token": "tok-runsite-active"},
                            json={},
                        )
                        self.assertEqual(r_out.status_code, 200)
                        self.assertNotIn("tok-runsite-active", cm._ACTIVE_CM_SESSIONS)
            finally:
                cm._ACTIVE_CM_SESSIONS.clear()
                cm._ACTIVE_CM_SESSIONS.update(old_sessions)
                cm._CM_LAST_REWARD_AT.clear()
                cm._CM_LAST_REWARD_AT.update(old_last)

        asyncio.run(_run())

    def test_singleflight_coalesces_concurrent_asset_fetches(self):
        from fastapi import FastAPI

        test_app = FastAPI()
        test_app.include_router(cm.router)
        upstream_calls = 0

        async def _slow_asset_handler(request: httpx.Request) -> httpx.Response:
            nonlocal upstream_calls
            upstream_calls += 1
            await asyncio.sleep(0.05)
            return httpx.Response(200, headers={"content-type": "application/javascript"}, content=b"console.log('sf');")

        async def _run():
            key = "_app/immutable/chunks/concurrent.test.js"
            cm._CACHE.pop(key, None)
            try:
                async with httpx.AsyncClient(transport=httpx.MockTransport(_slow_asset_handler)) as mock_up:
                    with patch.object(cm, "_get_http_client", return_value=mock_up):
                        transport = httpx.ASGITransport(app=test_app)
                        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as tc:
                            resps = await asyncio.gather(*(tc.get(f"/{key}") for _ in range(6)))
                self.assertEqual(upstream_calls, 1)
                for r in resps:
                    self.assertEqual(r.status_code, 200)
                    self.assertIn(b"console.log('sf')", r.content)
            finally:
                cm._CACHE.pop(key, None)

        asyncio.run(_run())

    def test_prewarm_runs_once_and_warms_runsite_chunks(self):
        async def _handler(request: httpx.Request) -> httpx.Response:
            u = str(request.url)
            if u.endswith("/ja/"):
                return httpx.Response(200, headers={"content-type": "text/html"}, text="<html><head><meta charset='utf-8'></head><body>Home</body></html>")
            if u.endswith("/run-site/"):
                html = (
                    "<html><head><meta charset='utf-8'><link rel='stylesheet' href='./main.css'>"
                    "<link rel='modulepreload' href='/run-site/_app/immutable/entry/app.DicoaVa3.js'></head><body></body></html>"
                )
                return httpx.Response(200, headers={"content-type": "text/html"}, text=html)
            if u.endswith("/run-site/_app/immutable/entry/app.DicoaVa3.js"):
                return httpx.Response(
                    200,
                    headers={"content-type": "application/javascript"},
                    text="const n=[()=>import('../nodes/2.DodWVwHM.js')];",
                )
            if u.endswith("/run-site/_app/immutable/nodes/2.DodWVwHM.js"):
                return httpx.Response(200, headers={"content-type": "application/javascript"}, content=b"export const x=1;")
            if "api." in u or "amazonaws.com" in u:
                return httpx.Response(200, json={"code": 0, "data": {}})
            return httpx.Response(200, headers={"content-type": "text/css"}, content=b"body{}")

        async def _run():
            old_started = cm._CM_PREWARM_STARTED
            old_status = dict(cm._CM_PREWARM_STATUS)
            old_html = dict(cm._HTML_CACHE)
            old_cache = dict(cm._CACHE)
            old_api = dict(cm._API_CACHE)
            cm._CM_PREWARM_STARTED = False
            cm._CM_PREWARM_STATUS.update({"state": "idle", "warmed_items": 0})
            cm._HTML_CACHE.clear()
            cm._CACHE.clear()
            cm._API_CACHE.clear()
            try:
                async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as mock_up:
                    with patch.object(cm, "_get_http_client", return_value=mock_up), \
                         patch.object(cm, "_get_api_http_client", return_value=mock_up), \
                         patch.object(cm.asyncio, "sleep", return_value=None):
                        await asyncio.gather(cm._prewarm_cloudmoon_assets(), cm._prewarm_cloudmoon_assets())
                self.assertEqual(cm._CM_PREWARM_STATUS.get("state"), "done")
                self.assertIn(f"{cm.TARGET_ORIGIN}/ja/", cm._HTML_CACHE)
                self.assertIn(f"{cm.TARGET_ORIGIN}/run-site/", cm._HTML_CACHE)
                self.assertIn("run-site/_app/immutable/entry/app.DicoaVa3.js", cm._CACHE)
                self.assertIn("run-site/_app/immutable/nodes/2.DodWVwHM.js", cm._CACHE)
                self.assertIn("run-site/main.css", cm._CACHE)
            finally:
                cm._CM_PREWARM_STARTED = old_started
                cm._CM_PREWARM_STATUS.clear()
                cm._CM_PREWARM_STATUS.update(old_status)
                cm._HTML_CACHE.clear()
                cm._HTML_CACHE.update(old_html)
                cm._CACHE.clear()
                cm._CACHE.update(old_cache)
                cm._API_CACHE.clear()
                cm._API_CACHE.update(old_api)

        asyncio.run(_run())

    def test_curl_session_per_loop_and_mock_detection(self):
        async def _run():
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200))) as mock_c:
                self.assertTrue(cm._is_mock_or_custom_httpx(mock_c))
            real_c = cm._get_api_http_client()
            self.assertFalse(cm._is_mock_or_custom_httpx(real_c))
            if cm._HAS_CURL_CFFI:
                s1 = cm._get_curl_session()
                s2 = cm._get_curl_session()
                self.assertIsNotNone(s1)
                self.assertIs(s1, s2)

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
