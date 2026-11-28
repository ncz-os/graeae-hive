"""Dashboard api() fetch timeout -- NG2-HV-013 (2026-11-15).

Defect: ``api()`` in ``static/dashboard.js`` called ``fetch(BUS+path, opts)``
with no ``AbortController`` or timeout. One hung socket (bus restart
mid-response, proxy server timeout) left the ``await loadSnapshot()`` in
``refreshAll()`` pending forever: ``_refreshing`` stayed true, every later
tick hit ``if(_refreshing){_refreshQueued=true;return;}``, and every panel
froze on its last render. SSE reconnect could not help (it only calls
``scheduleRefresh``).

Fix pinned here:

1. ``api()`` wraps ``fetch`` in an ``AbortController`` with a 20 s timeout
   (configurable via ``window.HIVE_DASHBOARD_API_TIMEOUT_MS``) and rejects
   with a ``timeout`` error that ``loadSnapshot``/``refreshAll`` already
   collect.
2. ``refreshAll`` tracks consecutive failed refreshes (``noteBusResult``)
   and shows ``bus unreachable since HH:MM`` once N (``BUS_DOWN_AFTER``)
   consecutive refreshes fail; a clean cycle resets the counter.

JS runs in Node against the extracted block, with a ``fetch`` stub that
never resolves (the hung-bus case). On the old code the block markers are
absent, so collection fails loudly; the behavioural assertions (bounded
reject, signal passed, banner text) fail against an untimed ``api()``.
"""

from __future__ import annotations

import json
import subprocess
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
JS_PATH = HERE / "static" / "dashboard.js"

BLOCK_START = "async function api(method,path,body,retry=true){"
BLOCK_END = "// \u2500\u2500 end api timeout"


def _src() -> str:
    return JS_PATH.read_text(encoding="utf-8")


def _block():
    src = _src()
    if BLOCK_START not in src or BLOCK_END not in src:
        return None
    return src[src.index(BLOCK_START) : src.index(BLOCK_END)]


_HARNESS = r"""
'use strict';
global.window={HIVE_DASHBOARD_API_TIMEOUT_MS:60};
global.location={origin:'http://bus.test'};
const BUS='http://bus.test';
let sawSignal=false, sawAborted=false;
global.fetch=(url,opts)=>{
  sawSignal=!!(opts&&opts.signal);
  return new Promise((res,rej)=>{
    const s=opts&&opts.signal;
    if(s){
      if(s.aborted){const e=new Error('aborted');e.name='AbortError';rej(e);return;}
      s.addEventListener('abort',()=>{sawAborted=true;const e=new Error('The operation was aborted');e.name='AbortError';rej(e);});
    }
    // hung socket: never resolves, never rejects on its own
  });
};
async function establishSession(){return {};}
%BLOCK%
(async()=>{
  const out={};
  const t0=Date.now();
  try{await api('GET','/v1/hosts');out.api='RESOLVED-UNEXPECTED';}
  catch(e){out.api='REJECTED:'+String((e&&e.message)||e);out.apiCode=e&&e.code;out.ms=Date.now()-t0;}
  out.sawSignal=sawSignal;out.sawAborted=sawAborted;
  global.fetch=async()=>({status:200,ok:true,json:async()=>({ok:true})});
  out.ok=await api('GET','/v1/hosts');
  noteBusResult(false);out.after1=busDownText();
  noteBusResult(false);out.after2=busDownText();
  noteBusResult(true);out.afterOk=busDownText();
  process.stdout.write(JSON.stringify(out));
})();
"""


def _run() -> dict:
    if subprocess.run(["node", "--version"], capture_output=True).returncode != 0:
        raise unittest.SkipTest("node not available for JS render test")
    prog = _HARNESS.replace("%BLOCK%", _block())
    res = subprocess.run(["node", "-e", prog], capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        raise AssertionError(f"node harness failed: {res.stderr}")
    return json.loads(res.stdout)


MISSING_MSG = (
    "api timeout block not found in static/dashboard.js (NG2-HV-013 not applied: api() has no AbortController/timeout)"
)


def _require_block(tc: unittest.TestCase):
    blk = _block()
    if blk is None:
        tc.fail(MISSING_MSG)
    return blk


class ApiTimeoutTests(unittest.TestCase):
    def setUp(self):
        self.blk = _require_block(self)
        if not hasattr(type(self), "_out"):
            type(self)._out = _run()
        self.out = type(self)._out

    def test_hung_fetch_rejects_with_timeout_error(self):
        self.assertTrue(
            str(self.out["api"]).startswith("REJECTED:") and "timeout" in str(self.out["api"]).lower(),
            f"hung fetch must reject with a timeout error, got {self.out['api']!r}",
        )
        self.assertEqual(self.out.get("apiCode"), "timeout")

    def test_hung_fetch_is_bounded_well_under_60s(self):
        self.assertLess(self.out.get("ms", 10**9), 5000, f"api() took {self.out.get('ms')}ms")

    def test_fetch_receives_an_abort_signal(self):
        self.assertTrue(self.out["sawSignal"], "api() must pass an AbortController signal to fetch()")
        self.assertTrue(self.out["sawAborted"], "the timeout must actually abort the hung fetch")

    def test_healthy_fetch_still_resolves(self):
        self.assertEqual(self.out.get("ok"), {"ok": True})

    def test_timeout_default_is_20s_and_configurable(self):
        src = _src()
        self.assertIn("HIVE_DASHBOARD_API_TIMEOUT_MS", src)
        self.assertIn("20000", self.blk)


class BusDownBannerTests(unittest.TestCase):
    def setUp(self):
        self.blk = _require_block(self)
        if not hasattr(type(self), "_out"):
            type(self)._out = _run()
        self.out = type(self)._out

    def test_banner_hidden_before_threshold(self):
        self.assertEqual(self.out["after1"], "")

    def test_banner_shown_after_n_consecutive_failures(self):
        self.assertRegex(str(self.out["after2"]), r"^bus unreachable since \S+")

    def test_banner_clears_on_success(self):
        self.assertEqual(self.out["afterOk"], "")

    def test_refresh_all_wires_consecutive_failure_tracking(self):
        src = _src()
        self.assertIn("noteBusResult(false)", src)
        self.assertIn("noteBusResult(!(snap.failures||errs.length))", src)
        self.assertIn("bus unreachable since", src)


if __name__ == "__main__":
    unittest.main()
