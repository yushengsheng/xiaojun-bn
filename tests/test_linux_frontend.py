"""Linux panel DOM contract and offline real-browser interaction smoke; no financial API calls."""
from __future__ import annotations

from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import signal
from html.parser import HTMLParser
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "linux_exchange" / "static"


class Ids(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids = []

    def handle_starttag(self, _tag, attrs):
        self.ids.extend(value for name, value in attrs if name == "id")


def browser_binary():
    candidates = [
        shutil.which("google-chrome"), shutil.which("google-chrome-stable"),
        shutil.which("chromium"), shutil.which("chromium-browser"),
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" if sys.platform == "darwin" else None,
    ]
    return next((str(p) for p in candidates if p and Path(p).is_file()), None)


@contextmanager
def smoke_page_server(root):
    # Keep page load pending until the asynchronous assertions have finished.
    complete = threading.Event()
    pixel = bytes.fromhex('47494638396101000100800000000000ffffff21f90401000000002c00000000010001000002024401003b')

    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, directory=str(root), **kwargs)

        def log_message(self, *_args):
            pass

        def do_GET(self):
            if self.path == '/__smoke_done__':
                complete.set()
                self.send_response(204)
                self.end_headers()
            elif self.path == '/__smoke_gate.gif':
                if not complete.wait(15):
                    self.send_error(408)
                    return
                try:
                    self.send_response(200)
                    self.send_header('Content-Type', 'image/gif')
                    self.send_header('Content-Length', str(len(pixel)))
                    self.end_headers()
                    self.wfile.write(pixel)
                except (BrokenPipeError, ConnectionResetError):
                    pass
            else:
                super().do_GET()

    class Server(ThreadingHTTPServer):
        daemon_threads = False

        def get_request(self):
            connection, address = super().get_request()
            connection.settimeout(1)
            return connection, address

    server = Server(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=lambda: server.serve_forever(poll_interval=0.05), daemon=True)
    thread.start()
    try:
        yield f'http://127.0.0.1:{server.server_port}/index.html'
    finally:
        complete.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


class LinuxFrontendTests(unittest.TestCase):
    def test_static_and_generated_controls_have_matching_references(self):
        html = (STATIC / "index.html").read_text(encoding="utf-8")
        js = (STATIC / "app.js").read_text(encoding="utf-8")
        parser = Ids()
        parser.feed(html)
        ids = set(parser.ids)
        self.assertEqual(len(parser.ids), len(ids), "重复的 HTML id")
        generated = set(re.findall(r"\.id='([^']+)'", js))
        from linux_exchange.runtime import field_schema
        generated = {value for value in generated if not value.endswith("-")}
        generated.update("field-" + field["name"] for field in field_schema())
        from exchange_auto_ladder import AutoLadderSettings
        generated.update("auto-" + name for name in AutoLadderSettings.__dataclass_fields__)
        referenced = set(re.findall(r"\$\('([^']+)'\)", js))
        # All fixed-id loop lists also dereference each element via $(id).
        for array in re.findall(r"for\(const id of \[([^\]]+)\]\)", js):
            referenced.update(re.findall(r"'([^']+)'", array))
        self.assertFalse(referenced - ids - generated,
                         "脚本引用了未定义的 HTML/动态控件: " + repr(referenced - ids - generated))
        self.assertNotIn("operation-review", js)
        for target in re.findall(r'data-close="([^"]+)"', html):
            self.assertIn(target, ids)

    def test_browser_renders_idle_and_busy_and_opens_dialogs(self):
        chrome = browser_binary()
        if not chrome:
            if os.environ.get("GITHUB_ACTIONS") == "true" and sys.platform.startswith("linux"):
                self.fail("Linux 发布 runner 缺少 Chrome，无法完成网页按钮交互验收")
            self.skipTest("本机无 Chrome；静态 DOM 契约测试仍执行")
        from linux_exchange.runtime import field_schema
        from exchange_auto_ladder import AutoLadderSettings
        schema = field_schema()
        settings = {field["name"]: field["default"] for field in schema}
        fixture = {
            "server_time": 1, "boot": "smoke", "seq": 0, "logs": [],
            "status": "状态：就绪", "summary": "", "progress": {"value": 0, "maximum": 1},
            "interrupted": False, "settings": settings,
            "auto_ladder": AutoLadderSettings().as_dict(),
            "accounts": [{"id": "fixture-id", "index": 1, "api_key": "test-public-key",
                          "address": "", "network": "BSC", "selected": True, "bnb_topup": True,
                          "status": "就绪", "active": False}],
            "assets": {}, "busy": False, "can_retry": False,
            "proxy_configured": False, "maintenance": {"ready": True, "free_bytes": 1073741824},
        }
        mock = """<script>
const fakeState = JSON.parse(document.getElementById('fixture-state').textContent);
const fakeSchema = JSON.parse(document.getElementById('fixture-schema').textContent);
const errors = [];
const signalSmokeComplete = window.fetch.bind(window);
window.addEventListener('error', e => errors.push(e.message));
window.addEventListener('unhandledrejection', e => errors.push(String(e.reason)));
window.fetch = async (url, options) => {
 if(options && options.method === 'POST') throw Error('smoke forbids mutations');
 const path=String(url);
 const value=path.endsWith('/health')?{configured:true}:
   path.endsWith('/session')?{csrf:'test',schema:fakeSchema}:fakeState;
 return {ok:true,json:async()=>value};
};
window.EventSource = class {
 constructor(url){this.url=url;}
 addEventListener(name,handler){this[name]=handler;}
 close(){}
};
function finish(result){let marker=parent.document.createElement('meta');marker.id='smoke-result';marker.dataset.result=result;parent.document.head.append(marker);signalSmokeComplete('/__smoke_done__');}
window.addEventListener('load',()=>setTimeout(async()=>{
 try {
  const version=document.getElementById('server-version'),tab=document.querySelector('.active-tab');
  if(version.textContent!=='1.1.96'||!version.getClientRects().length||
     version.getBoundingClientRect().left<tab.getBoundingClientRect().right)throw Error('server version missing at top left');
  if(!document.getElementById('field-trade_mode'))throw Error('settings not rendered');
  if(document.getElementById('console').hidden)throw Error('console still hidden');
  if(document.getElementById('accounts').children.length!==1)throw Error('account missing');
  const type=document.getElementById('field-trade_account_type');
  const mode=document.getElementById('field-trade_mode');
  const stopMode=document.getElementById('field-market_stop_mode');
  for(const option of type.options){
   type.value=option.value;
   for(const choice of (option.value==='现货'?mode.options:[{value:mode.value}])){
    mode.value=choice.value;
    for(const stop of (choice.value==='市价'?stopMode.options:[{value:stopMode.value}])){
     stopMode.value=stop.value;layoutSettings();
     if(!document.getElementById('settings-row2').children.length)throw Error('empty '+type.value+'/'+mode.value);
     if(type.value==='现货'&&mode.value==='自动分仓挂单'&&document.getElementById('auto-open').parentElement.id!=='settings-row2')throw Error('auto settings not visible');
     if(type.value==='股票'&&document.getElementById('stock-open').parentElement.id!=='settings-row2')throw Error('stock settings not visible');
    }
   }
  }
  for(const id of ['auto-open','stock-open','volume-open','server-details','show-assets']){
   if(id==='auto-open'){type.value='现货';mode.value='自动分仓挂单';layoutSettings();}
   if(id==='stock-open'){type.value='股票';layoutSettings();}
   const button=document.getElementById(id);button.click();
   const target=({'auto-open':'auto-dialog','stock-open':'stock-dialog','volume-open':'volume-dialog',
                  'server-details':'server-dialog','show-assets':'assets-dialog'})[id];
   if(!document.getElementById(target).open)throw Error(id+' did not open');
   document.getElementById(target).close();
  }
  document.querySelector('.row-menu-button').click();
  if(document.getElementById('account-menu').hidden)throw Error('account menu did not open');
  render({...fakeState,server_time:2,busy:true});
  if(!document.getElementById('lock').disabled)throw Error('busy lock not disabled');
  if(document.getElementById('auto-open').disabled)throw Error('hot settings unexpectedly disabled');
  render({...fakeState,server_time:3,busy:false});
  if(document.getElementById('lock').disabled)throw Error('idle lock still disabled');
  const assets=document.getElementById('assets');let assetTime=3;
  const assetState=values=>render({...fakeState,server_time:++assetTime,assets:values});
  const assetValues={first:{index:1,api_key:'fixture-public-a',address:'fixture-address-a',network:'BSC',total_usdt:'12.30'},
                     second:{index:2,api_key:'fixture-public-b',address:'fixture-address-b',network:'ETH',total_usdt:'0'}};
  assetState(assetValues);
  if(JSON.stringify([...assets.children[0].children].map(cell=>cell.textContent))!==JSON.stringify(['1','fixture-public-a','fixture-address-a','BSC','12.30']))throw Error('asset fields changed');
  const firstAsset=assets.firstElementChild;
  assetState(JSON.parse(JSON.stringify(assetValues)));
  if(assets.firstElementChild!==firstAsset)throw Error('unchanged asset objects rebuilt rows');
  assetState({...assetValues,first:{...assetValues.first,unshown:'ignored'}});
  if(assets.firstElementChild!==firstAsset)throw Error('unshown asset value rebuilt rows');
  assetState({...assetValues,first:{...assetValues.first,index:'1'}});
  if(assets.firstElementChild!==firstAsset)throw Error('identical displayed asset value rebuilt rows');
  for(const [column,name] of ['index','api_key','address','network','total_usdt'].entries()){
   const changed={...assetValues,first:{...assetValues.first,[name]:'changed-'+name}};
   assetState(changed);
   if(assets.firstElementChild.children[column].textContent!=='changed-'+name)throw Error('asset update missing: '+name);
  }
  assetState({second:assetValues.second,first:assetValues.first});
  if(assets.firstElementChild.children[0].textContent!=='2')throw Error('asset order not updated');
  assetState({second:assetValues.second});
  if(assets.children.length!==1||assets.firstElementChild.children[0].textContent!=='2')throw Error('removed asset retained');
  assetState({});const emptyAsset=assets.firstElementChild;
  if(assets.children.length!==1||emptyAsset.textContent!=='暂无查询结果'||emptyAsset.firstElementChild.colSpan!==5)throw Error('asset empty state changed');
  assetState({});
  if(assets.firstElementChild!==emptyAsset)throw Error('unchanged empty asset state rebuilt');
  const largeAssets=Object.fromEntries(Array.from({length:1000},(_,index)=>[String(index),{...assetValues.first,index,total_usdt:String(index)}]));
  assetState(largeAssets);
  if(assets.children.length!==1000)throw Error('large asset results incomplete');
  const observer=new MutationObserver(()=>{});observer.observe(assets,{childList:true,subtree:true});
  for(let i=0;i<20;i++)assetState(JSON.parse(JSON.stringify(largeAssets)));
  const assetMutations=observer.takeRecords().length;observer.disconnect();
  if(assetMutations)throw Error('unchanged 1000-row assets produced '+assetMutations+' DOM mutations across 20 snapshots');
  const activeStream=events,table=document.getElementById('accounts');
  if(!activeStream.url.includes('compact=1')||!activeStream.url.includes('delta=1'))throw Error('missing compact stream');
  const push=data=>activeStream.state({data:JSON.stringify({...data,server_time:++assetTime})});
  const {accounts:rows,assets:unused,...tick}=fakeState;
  await push({...fakeState,assets:largeAssets,tables_version:'a'});
  const firstRow=table.firstElementChild;
  await push({...tick,tables_version:'a',seq:1,logs:[{seq:1,text:'fixture-log'}]});
  if(firstRow!==table.firstElementChild||assets.children.length!==1000||
     document.getElementById('logs').textContent!=='fixture-log')throw Error('heartbeat lost data');
  const log=document.getElementById('logs'),errLog=document.getElementById('error-logs');
  const rowsLog=Array.from({length:1500},(_,i)=>({seq:i+2,text:'🌐 123 失败 '+i,amount_spans:[[2,5]]}));
  await push({...tick,tables_version:'a',seq:1501,logs:rowsLog});
  const kept=log.children[1];
  await push({...tick,tables_version:'a',seq:1502,logs:[{seq:1502,text:'last'}]});
  if(log.firstElementChild!==kept||log.children.length!==1500||errLog.children.length!==1499||
     kept.querySelector('.log-amount').textContent!=='123'||!log.textContent.endsWith('\\nlast'))throw Error('log trim or highlight failed');
  document.getElementById('log-search').value='last';renderLogs();
  if(log.textContent!=='last'||errLog.textContent)throw Error('log filtering failed');
  document.getElementById('log-search').value='';renderLogs();
  if(log.children.length!==1500)throw Error('log filter lost history');
  document.getElementById('clear-view').click();
  if(log.textContent||errLog.textContent)throw Error('log clear failed');
  const secondAsset=assets.children[1];
  await push({...tick,tables_base:'a',tables_version:'b',account_updates:{0:{active:true,status:'live'}},
    asset_updates:{0:{...largeAssets[0],total_usdt:'987'}}});
  if(table.firstElementChild!==firstRow||firstRow.children[6].textContent!=='live'||!firstRow.classList.contains('running')||
     assets.children[1]!==secondAsset||assets.children[0].lastElementChild.textContent!=='987')throw Error('row delta lost or replaced unrelated DOM');
  const previousFetch=window.fetch,requests=[];
  window.fetch=async(url,options)=>{
   requests.push(url);
   if(requests.length!==1||!url.startsWith('/api/selection?')||!url.includes('tables_version=b')||
      options.method!=='POST'||JSON.parse(options.body).accounts[0].selected!==false)throw Error('unexpected selection request');
   return {ok:true,json:async()=>({saved:true,panel:{...tick,server_time:++assetTime,tables_base:'b',tables_version:'c',
      account_updates:{0:{selected:false}},asset_updates:{0:null}}})};
  };
  try{await selection([{...state.accounts[0],selected:false}]);}finally{window.fetch=previousFetch;}
  if(requests.length!==1||state.accounts[0].selected||firstRow.querySelector('input').checked||
     assets.children.length!==999||assets.firstElementChild!==secondAsset)throw Error('action did not apply its own receipt');
  await push({...tick,tables_base:'b',tables_version:'c',account_updates:{0:{selected:true}},asset_updates:{}});
  if(state.accounts[0].selected)throw Error('duplicate stream delta applied over receipt');
  await activeStream.state({data:JSON.stringify({...fakeState,server_time:assetTime-3})});
  if(state.accounts[0].selected)throw Error('late update overwrote receipt');
  await push({...tick,tables_version:'c',busy:true});
  if(!table.querySelectorAll('input')[1].disabled)throw Error('busy state did not update');
  fakeState.server_time=++assetTime;
  let fallbacks=0;
  window.fetch=async(url,options)=>{
   if(url.includes('tables_version=')||options.method==='POST')throw Error('recovery must only read a full snapshot');
   fallbacks++;await Promise.resolve();return previousFetch(url,options);
  };
  try{
   await Promise.all([push({...tick,tables_version:'missing'}),
                      push({...tick,tables_base:'stale',tables_version:'d',account_updates:{},asset_updates:{}})]);
  }finally{window.fetch=previousFetch;}
  if(fallbacks!==1)throw Error('recovery requests were not coalesced');
  if(state.accounts.length!==1||state.busy||state.assets!==fakeState.assets)throw Error('missing baseline not recovered');
  if('api_key' in preservedRows()[0]||'status' in preservedRows()[0])throw Error('editor sent view-only fields');
  signedOut();
  await push({...fakeState,assets:largeAssets});
  if(table.children.length||table.dataset.signature||state)throw Error('closed stream restored account data');
  if(assets.children.length)throw Error('signed-out asset results retained');
  fakeState.assets=assetValues;fakeState.tables_version='baseline';fakeState.server_time=++assetTime;await connected();
  if(!events.url.includes('tables_version=baseline'))throw Error('opening stream requested a duplicate full table');
  if(document.getElementById('console').hidden||assets.children.length!==2)throw Error('asset results not restored after reconnect');
  if(table.children.length!==1)throw Error('same accounts not restored after reconnect');
  assetState({});
  if(assets.children.length!==1||assets.firstElementChild.textContent!=='暂无查询结果')throw Error('cleared asset results retained');
  const bulk=Array.from({length:2788},(_,i)=>({...rows[0],id:'fixture-'+i,index:i+1}));
  render({...fakeState,accounts:bulk,tables_version:'bulk',server_time:++assetTime});
  const held=table.children[2011],adjacent=table.children[2012];
  const watch=new MutationObserver(()=>{});watch.observe(table,{childList:true});
  render({...tick,server_time:++assetTime,tables_base:'bulk',tables_version:'bulk2',
          account_updates:{2011:{status:'one row',active:true,bnb_topup:false}},asset_updates:{}});
  if(watch.takeRecords().length||held!==table.children[2011]||table.children[2012]!==adjacent||
     held.children[6].textContent!=='one row'||held.querySelectorAll('input')[1].checked)throw Error('large table rebuilt or wrong row');
  watch.disconnect();
  held.querySelector('button').click();
  if([...document.querySelectorAll('#account-menu button')].find(b=>b.textContent==='停止')?.disabled!==false)throw Error('menu used stale activity');
  closeMenu();
  if(errors.length)throw Error(errors.join(' / '));
  finish('ok');
 }catch(e){finish('error: '+e.message)}
},100));
</script>"""
        with tempfile.TemporaryDirectory(prefix="linux-frontend-") as tmp:
            root = Path(tmp)
            script = (STATIC / "app.js").read_bytes()
            (root / "app.js").write_bytes(script)
            (root / "style.css").write_bytes((STATIC / "style.css").read_bytes())
            html = (STATIC / "index.html").read_text(encoding="utf-8")
            html = html.replace('<!--release-version-->', '1.1.96')
            data = (f'<script id="fixture-state" type="application/json">{json.dumps(fixture, ensure_ascii=False)}</script>'
                    f'<script id="fixture-schema" type="application/json">{json.dumps(schema, ensure_ascii=False)}</script>')
            html = html.replace('<link rel="stylesheet" href="/style.css">',
                                '<link rel="stylesheet" href="style.css">')
            html = html.replace('<script defer src="/app.js"></script>', data + mock + '<script defer src="app.js"></script>')
            (root / "app.html").write_text(html, encoding="utf-8")
            (root / "index.html").write_text(
                '<!doctype html><html><head><meta charset="utf-8"></head><body style="margin:0">'
                '<iframe src="app.html" style="width:100vw;height:100vh;border:0"></iframe>'
                '<img src="/__smoke_gate.gif" alt="" hidden></body></html>', encoding="utf-8")
            command = [chrome, "--headless=new", "--disable-gpu", "--no-sandbox", "--disable-dev-shm-usage",
                       "--no-first-run", "--disable-background-networking", f"--user-data-dir={root / 'profile'}",
                       "--dump-dom"]
            stdout, stderr = root / "chrome.stdout", root / "chrome.stderr"
            with smoke_page_server(root) as page_url, stdout.open("w+") as out, stderr.open("w+") as err:
                process = subprocess.Popen([*command, page_url], stdout=out, stderr=err, start_new_session=True)
                try:
                    for _ in range(120):
                        if 'id="smoke-result"' in stdout.read_text(encoding="utf-8", errors="replace") or process.poll() is not None:
                            break
                        time.sleep(0.1)
                    else:
                        self.fail("Chrome 未完成网页渲染；stdout=" + stdout.read_text(encoding="utf-8", errors="replace")[-1600:]
                                  + "；stderr=" + stderr.read_text(encoding="utf-8", errors="replace")[-1600:])
                    exited = process.poll() is not None
                finally:
                    # Some macOS Chrome builds keep the --dump-dom process alive
                    # after printing; terminate only this isolated browser group.
                    if process.poll() is None:
                        if os.name == "posix":
                            try:
                                os.killpg(process.pid, signal.SIGKILL)
                            except ProcessLookupError:
                                pass  # Browser exited between poll and signal.
                            except PermissionError:
                                if process.poll() is None:
                                    process.kill()
                        else:
                            process.kill()
                    process.wait(timeout=5)
                out.seek(0)
                err.seek(0)
                document, diagnostics = out.read(), err.read()
            if exited:
                self.assertEqual(process.returncode, 0, diagnostics[-800:])
            match = re.search(r'<meta id="smoke-result" data-result="([^"]+)"', document)
            self.assertIsNotNone(match, document[-1600:] + diagnostics[-500:])
            self.assertEqual(match.group(1), "ok", diagnostics[-500:])

    def test_smoke_server_waits_for_active_responses(self):
        entered, release, closed = (threading.Event() for _ in range(3))
        files, workers = [], []
        copyfile = SimpleHTTPRequestHandler.copyfile

        def hold_response(handler, source, target):
            files.append(source)
            workers.append(threading.current_thread())
            entered.set()
            release.wait(5)
            copyfile(handler, source, target)

        with tempfile.TemporaryDirectory(prefix='smoke-lifetime-') as tmp:
            root = Path(tmp)
            (root/'index.html').write_text('fixture', encoding='utf-8')
            server = smoke_page_server(root)
            url = server.__enter__()
            client = HTTPConnection('127.0.0.1', urlsplit(url).port, timeout=2)

            def close_server():
                server.__exit__(None, None, None)
                closed.set()

            closer = threading.Thread(target=close_server)
            try:
                with patch.object(SimpleHTTPRequestHandler, 'copyfile', hold_response):
                    client.request('GET', '/index.html')
                    self.assertTrue(entered.wait(2))
                    closer.start()
                    self.assertFalse(closed.wait(0.15), 'server returned with an active response')
            finally:
                release.set()
                if closer.ident is None:
                    close_server()
                else:
                    closer.join(timeout=7)
                for worker in workers:
                    worker.join(timeout=2)
                client.close()
            self.assertTrue(closed.is_set())
            self.assertFalse(closer.is_alive())
            self.assertTrue(all(file.closed for file in files))

    def _assert_browser_capture_rejected(self, document, returncode, expected):
        def launch(*_args, **kwargs):
            kwargs['stdout'].write(document)
            kwargs['stdout'].flush()
            return SimpleNamespace(poll=lambda: returncode, wait=lambda **_kw: returncode,
                                   returncode=returncode)
        with patch.object(sys.modules[__name__], 'browser_binary', return_value='fixture-chrome'), \
                patch.object(sys.modules[__name__], 'subprocess', SimpleNamespace(Popen=launch)), \
                self.assertRaisesRegex(AssertionError, expected):
            self.test_browser_renders_idle_and_busy_and_opens_dialogs()

    def test_browser_exit_without_completion_is_rejected(self):
        self._assert_browser_capture_rejected('<html>no smoke marker</html>', 0, 'no smoke marker')

    def test_browser_failure_even_with_success_marker_is_rejected(self):
        self._assert_browser_capture_rejected('<meta id="smoke-result" data-result="ok">', 23, '23 != 0')

    def _assert_script_failure(self, injection, expected, *, prepend=False):
        read = Path.read_bytes
        def broken_script(path):
            content = read(path)
            if path == STATIC / 'app.js':
                return injection + content if prepend else content + injection
            return content
        with patch.object(Path, 'read_bytes', broken_script), \
                self.assertRaisesRegex(AssertionError, expected):
            self.test_browser_renders_idle_and_busy_and_opens_dialogs()

    def test_browser_rejects_failed_page_initialization(self):
        self._assert_script_failure(b"throw new Error('fixture initialization failure');\n",
                                    'settings not rendered', prepend=True)

    def test_browser_rejects_unhandled_promise_rejection(self):
        self._assert_script_failure(b"\nPromise.reject(new Error('fixture async failure'));\n",
                                    'fixture async failure')

    def test_browser_rejects_load_handler_exception(self):
        self._assert_script_failure(
            b"\nwindow.addEventListener('load',()=>{throw new Error('fixture load failure')});\n",
            'fixture load failure')

    def test_browser_rejects_load_handler_rejection(self):
        self._assert_script_failure(
            b"\nwindow.addEventListener('load',()=>Promise.reject(new Error('fixture load rejection')));\n",
            'fixture load rejection')


if __name__ == "__main__":
    unittest.main()
