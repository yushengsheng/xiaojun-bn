"""Run only on the clean Linux release runner. Uses no real exchange accounts."""
from pathlib import Path
import argparse
import hashlib
import http.cookiejar
import json
import os
import re
import secrets
import shutil
from datetime import datetime
import socket
import ssl
import subprocess
import tarfile
import time
import urllib.error
import urllib.request


def run(*args):
    return subprocess.check_output(args, text=True).strip()


def encrypted_recovery(data, password, identity=None):
    code = '''
import json,sys
from pathlib import Path
from app_lock import AppLockManager
from secret_box import SecretBox
from operation_journal import OperationJournal
from secure_config import config_context,unseal_config_payload
value=json.load(sys.stdin); data=Path(value['data'])
box=SecretBox(data/'.secret.key'); lock=AppLockManager(data/'app_lock.json',box)
lock.unlock(value['password'])
journal=OperationJournal(data/'acceptance-recovery.json',secret_box=box)
if value['identity'] is None:
    print(journal.begin('exchange-order','disposable-account',{'order_id':'disposable-order'}))
else:
    assert journal.active_entries()[0]['id']==value['identity']
    raw,_=unseal_config_payload(json.loads((data/'accounts.json').read_text()),secret_box=box,context=config_context(data/'accounts.json'))
    accounts=raw if isinstance(raw,list) else raw['accounts']
    assert box.decrypt(accounts[0]['api_secret'])=='disposable-uninstall-fixture-secret'
    print('ARCHIVED ENCRYPTED RECOVERY OK')
'''
    result = subprocess.run(['/opt/xiaojun-exchange/venv/bin/python', '-c', code],
        input=json.dumps(dict(data=str(data), password=password, identity=identity)),
        cwd='/opt/xiaojun-exchange/current', text=True, capture_output=True, check=True, timeout=30)
    return result.stdout.strip()


def expected_index(template, tag):
    assert re.fullmatch(r'v[0-9]+\.[0-9]+\.[0-9]+', tag), 'Invalid release version'
    marker = b'<!--release-version-->'
    assert template.count(marker) == 1, 'Expected one release version placeholder'
    return template.replace(marker, tag[1:].encode('ascii'))


def check_served_assets(request, bundle):
    static = bundle / 'linux_exchange' / 'static'
    tag = (bundle / 'version.txt').read_text(encoding='utf-8').strip()
    for path, name in (('/', 'index.html'), ('/app.js', 'app.js'), ('/style.css', 'style.css')):
        expected = (static / name).read_bytes()
        if name == 'index.html':
            expected = expected_index(expected, tag)
        response, content = request(path)
        assert response.status == 200 and content == expected, f'Published {path} differs from tested source for {tag}'
        assert response.headers.get('Cache-Control') == 'no-store', f'{path} must not serve a stale UI'


def check_log_retention(root):
    # Exercise the installed policy on disposable paths. Repeated hourly checks
    # must not truncate a large log written today or disturb trading services.
    directory = root / 'log-retention'; directory.mkdir()
    unit = run('systemctl', 'cat', 'xiaojun-exchange-logrotate.service')
    assert 'ExecStart=/usr/sbin/logrotate /etc/logrotate.d/xiaojun-exchange' in unit
    assert '--state' not in unit, 'System and project schedulers must share the default rotation state'
    log, cert_log = directory / 'error.log', directory / 'cert.log'
    policy = Path('/etc/logrotate.d/xiaojun-exchange').read_text()
    policy = policy.replace('/var/log/xiaojun-exchange-nginx/error.log', str(log))
    policy = policy.replace('/var/log/xiaojun-exchange-acme/*.log', str(cert_log))
    config, state = directory / 'config', directory / 'state'
    config.write_text(policy)
    today = datetime.now().strftime('%Y-%m-%d')
    state.write_text(f'logrotate state -- version 2\n"{log}" {today}-0:0:0\n')
    with log.open('wb') as target:
        target.write(b'first recent diagnostic\n')
        target.truncate(6 * 1024 * 1024)
    for index in range(2):
        with log.open('ab') as target:
            target.write(f'recent check {index}\n'.encode())
        run('/usr/sbin/logrotate', '--state', str(state), str(config))
    content = log.read_bytes()
    assert b'first recent diagnostic' in content and b'recent check 0' in content and b'recent check 1' in content


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('bundle')
    args = parser.parse_args()
    assert os.geteuid() == 0 and not Path('/opt/xiaojun-exchange').exists(), 'Fresh disposable runner required'
    root = Path('测试文件夹') / f'linux-install-acceptance-{time.time_ns()}'
    root = root.resolve(); root.mkdir(parents=True)
    (root / '.task-owner').write_text('Disposable Linux release acceptance; no real accounts')
    os.environ.update(TEMP=str(root), TMP=str(root), TMPDIR=str(root), PYTHONDONTWRITEBYTECODE='1')
    with tarfile.open(args.bundle) as archive:
        for entry in archive.getmembers():
            assert entry.isfile() and not Path(entry.name).is_absolute() and '..' not in Path(entry.name).parts
            path = root/'source'/entry.name; path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(archive.extractfile(entry).read()); path.chmod(entry.mode)
    cert, key = root/'cert.pem', root/'key.pem'
    run('openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2',
        '-subj', '/CN=127.0.0.1', '-addext', 'subjectAltName=IP:127.0.0.1', '-keyout', str(key), '-out', str(cert))
    sentinel = socket.socket(); sentinel.bind(('127.0.0.1', 35123)); sentinel.listen()
    try:
        password = secrets.token_urlsafe(24)
        command = ['python3', str(root/'source/linux_exchange/deploy.py'), '--source', str(root/'source'),
                   '--host', '127.0.0.1', '--port', '26483', '--tls-cert', str(cert), '--tls-key', str(key)]
        installed = subprocess.run(command, capture_output=True, text=True, check=True)
        setup_file = Path('/var/lib/xiaojun-exchange/setup-token')
        initial_token = setup_file.read_text().strip()
        assert '/#setup=' + initial_token in installed.stdout, 'First-visit setup link missing'
        origin = 'https://127.0.0.1:26483'
        cookies = http.cookiejar.CookieJar()
        opener = urllib.request.build_opener(urllib.request.HTTPSHandler(context=ssl.create_default_context(cafile=str(cert))),
                                             urllib.request.HTTPCookieProcessor(cookies))
        last_login = None
        def request(path, payload=None, headers=None):
            nonlocal last_login
            if path == '/api/login':
                # Respect the installed nginx policy (3 requests/minute). Even
                # rejected setup/password attempts consume its shared bucket.
                if last_login is not None:
                    time.sleep(max(0, 21 - (time.monotonic() - last_login)))
                last_login = time.monotonic()
            body = None if payload is None else json.dumps(payload).encode()
            req = urllib.request.Request(origin+path, data=body, headers={'Content-Type':'application/json', **(headers or {})})
            with opener.open(req, timeout=15) as response:
                return response, response.read()
        _, body = request('/api/health'); assert json.loads(body) == dict(configured=False, unlocked=False, busy=False)
        try:
            request('/api/state'); raise AssertionError('Unauthenticated state exposed')
        except urllib.error.HTTPError as exc: assert exc.code == 401
        for invalid in ('', 'incorrect-setup-proof'):
            try:
                request('/api/login', {'password':password, 'setup_token':invalid}, {'Origin':origin})
                raise AssertionError('First-visit password setup accepted without setup proof')
            except urllib.error.HTTPError as exc: assert exc.code == 401
        response, body = request('/api/login', {'password':password, 'setup_token':initial_token}, {'Origin':origin})
        assert not setup_file.exists(), 'Setup proof was not consumed'
        assert all(x in response.headers['Set-Cookie'].lower() for x in ('secure', 'httponly', 'samesite=strict'))
        csrf = json.loads(body)['csrf']; headers = {'Origin':origin,'X-CSRF-Token':csrf}
        _, body = request('/api/state'); assert json.loads(body)['accounts'] == []
        try:
            request('/api/settings', {'settings':{'max_threads':2}}, {'Origin':origin})
            raise AssertionError('Missing CSRF accepted')
        except urllib.error.HTTPError as exc: assert exc.code == 403
        request('/api/settings', {'settings':{'max_threads':2}}, headers)
        check_served_assets(request, root / 'source')
        pid = run('systemctl', 'show', 'xiaojun-exchange-worker.service', '--property=MainPID', '--value')
        request('/api/logout', {}, headers)
        run('systemctl', 'restart', 'xiaojun-exchange-web.service')
        # Type=simple becomes active before uvicorn binds. Require a successful
        # HTTPS request after restart before checking service isolation/listeners.
        for attempt in range(20):
            try:
                _, body = request('/api/health')
                assert json.loads(body)['configured'] is True
                break
            except (urllib.error.URLError, TimeoutError):
                if attempt == 19:
                    raise
                time.sleep(0.25)
        assert pid == run('systemctl','show','xiaojun-exchange-worker.service','--property=MainPID','--value')
        data = Path('/var/lib/xiaojun-exchange')
        snapshot = {p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in data.iterdir() if p.is_file()}
        retry = subprocess.run(['python3', str(root/'source/linux_exchange/install.py'), *command[2:]], capture_output=True)
        assert retry.returncode != 0, 'Existing installation overwritten'
        assert all(hashlib.sha256((data/name).read_bytes()).hexdigest()==value for name,value in snapshot.items())
        assert pid == run('systemctl','show','xiaojun-exchange-worker.service','--property=MainPID','--value')
        for unit in ('worker.service','web.service','nginx.service','maintenance.timer','logrotate.timer'):
            assert run('systemctl','is-active',f'xiaojun-exchange-{unit}') == 'active'
        run('systemctl','start','xiaojun-exchange-maintenance.service','xiaojun-exchange-logrotate.service')
        check_log_retention(root)
        assert run('systemctl','show','xiaojun-exchange-worker.service','--property=NRestarts','--value') == '0'
        assert data.stat().st_mode & 0o777 == 0o700
        assert Path('/run/xiaojun-exchange/worker.sock').stat().st_mode & 0o777 == 0o600
        assert sentinel.getsockname()[1] == 35123
        assert '127.0.0.1:18880' in run('ss','-lnt')
        for name, command_name in (('sing-box','version'),('hysteria','version'),('xray','version')):
            run(f'/opt/xiaojun-exchange/proxy-bin/{name}',command_name)
        # The automatic entrypoint must be a no-op for an identical release.
        deployment = ['python3', str(root/'source/linux_exchange/deploy.py'), '--source', str(root/'source')]
        run(*deployment)
        assert pid == run('systemctl','show','xiaojun-exchange-worker.service','--property=MainPID','--value')
        # Upgrade a disposable copy of this verified release to a distinct version.
        # Only service/payload boundaries are real; no exchange account is present.
        updated = root / 'upgrade-source'; shutil.copytree(root/'source', updated)
        numbers = list(map(int, (updated/'version.txt').read_text().strip()[1:].split('.')))
        numbers[2] += 1
        upgraded_version = 'v' + '.'.join(map(str, numbers))
        (updated/'version.txt').write_text(upgraded_version)
        manifest = json.loads((updated/'linux-release-manifest.json').read_text())
        manifest['version.txt'] = hashlib.sha256((updated/'version.txt').read_bytes()).hexdigest()
        (updated/'linux-release-manifest.json').write_text(json.dumps(manifest))
        protected = {p: p.read_bytes() for p in data.glob('*.json*')}
        tls_key = Path('/etc/xiaojun-exchange/tls/privkey.pem').read_bytes()
        upgrade = ['python3', str(updated/'linux_exchange/deploy.py'), '--source', str(updated)]
        run(*upgrade, '--check')
        assert pid == run('systemctl','show','xiaojun-exchange-worker.service','--property=MainPID','--value')
        run(*upgrade)
        assert (Path('/opt/xiaojun-exchange/current')/'version.txt').read_text() == upgraded_version
        upgraded_pid = run('systemctl','show','xiaojun-exchange-worker.service','--property=MainPID','--value')
        assert pid != upgraded_pid
        check_served_assets(request, updated)
        assert all(p.read_bytes() == content for p, content in protected.items()), 'Upgrade changed encrypted data'
        assert Path('/etc/xiaojun-exchange/tls/privkey.pem').read_bytes() == tls_key
        _, body = request('/api/health'); assert json.loads(body) == dict(configured=True, unlocked=False, busy=False)
        response, body = request('/api/login', {'password':password}, {'Origin':origin})
        _, body = request('/api/state'); assert json.loads(body)['settings']['max_threads'] == 2
        run(*upgrade)
        assert upgraded_pid == run('systemctl','show','xiaojun-exchange-worker.service','--property=MainPID','--value')
        # Same-version deployment may explicitly change the password. Retain all
        # encrypted account/settings bytes while rewrapping only the master key.
        unchanged = {p:p.read_bytes() for p in data.glob('*.json*') if not p.name.startswith('app_lock.json')}
        new_password = secrets.token_urlsafe(24)
        changed = subprocess.run([*upgrade, '--credentials-stdin'], input=(new_password+'\0'+password).encode(),
                                 check=True, capture_output=True)
        assert new_password.encode() not in changed.stdout + changed.stderr
        assert all(p.read_bytes() == content for p, content in unchanged.items())
        assert upgraded_pid == run('systemctl','show','xiaojun-exchange-worker.service','--property=MainPID','--value')
        try:
            request('/api/login', {'password':password}, {'Origin':origin})
            raise AssertionError('Old password still accepted after change')
        except urllib.error.HTTPError as exc: assert exc.code == 401
        response, body = request('/api/login', {'password':new_password}, {'Origin':origin})
        headers = {'Origin':origin, 'X-CSRF-Token':json.loads(body)['csrf']}
        _, body = request('/api/state'); assert json.loads(body)['settings']['max_threads'] == 2
        hashes = {p:p.read_bytes() for p in data.glob('*.json*')}
        subprocess.run([*upgrade, '--credentials-stdin'], input=b'\0', check=True)
        assert all(p.read_bytes() == content for p, content in hashes.items()), 'Blank password must preserve existing password'
        downgrade = subprocess.run(deployment, capture_output=True)
        assert downgrade.returncode != 0
        assert upgraded_pid == run('systemctl','show','xiaojun-exchange-worker.service','--property=MainPID','--value')
        assert sentinel.getsockname()[1] == 35123
        # Exercise the actual HTTPS account writer and encrypted operation journal.
        # No exchange request or financial submission is made by these fixtures.
        request('/api/accounts', {'accounts':[dict(api_key='disposable-uninstall-fixture-key',
            api_secret='disposable-uninstall-fixture-secret', selected=True)]}, headers)
        identity = encrypted_recovery(data, new_password)
        protected_data = {p.name:p.read_bytes() for p in data.iterdir()
                          if p.is_file() and ('.json' in p.name or p.name == '.secret.key')}
        assert b'disposable-uninstall-fixture-secret' not in protected_data['accounts.json']
        remover = ['python3', '/opt/xiaojun-exchange/current/linux_exchange/uninstall.py']
        run(*remover, '--check')
        assert upgraded_pid == run('systemctl','show','xiaojun-exchange-worker.service','--property=MainPID','--value')
        run(*remover)
        assert not any(path.exists() for path in (Path('/opt/xiaojun-exchange'), Path('/etc/xiaojun-exchange'), data))
        assert not list(Path('/etc/systemd/system').glob('xiaojun-exchange-*'))
        records = list(Path('/var/backups/xiaojun-exchange').glob('*/uninstall-complete.json'))
        assert len(records) == 1
        record = records[0]; archived = json.loads(record.read_text())
        saved_data = record.parent / archived['paths'][str(data)]
        assert record.parent.stat().st_mode & 0o777 == 0o700
        assert all((saved_data/name).read_bytes() == value for name,value in protected_data.items())
        # Reinstall is a genuinely fresh setup with a new selected port/password.
        reinstall = list(command); reinstall[reinstall.index('--port')+1] = '27483'
        reinstalled = subprocess.run(reinstall, capture_output=True, text=True)
        if reinstalled.returncode:
            detail = reinstalled.stderr
            for private in (password, new_password, initial_token, str(cert), str(key), str(root)):
                detail = detail.replace(private, '<redacted>')
            detail = re.sub(r'https?://\S+|\b(?:\d{1,3}\.){3}\d{1,3}\b', '<address>', detail)
            raise AssertionError(f'Reinstall failed ({reinstalled.returncode}): {detail[-2000:]}')
        origin = 'https://127.0.0.1:27483'; cookies.clear()
        new_token = setup_file.read_text().strip()
        assert new_token != initial_token and '/#setup='+new_token in reinstalled.stdout
        _, body = request('/api/health'); assert json.loads(body)['configured'] is False
        fresh_password = secrets.token_urlsafe(24)
        response, body = request('/api/login', {'password':fresh_password,'setup_token':new_token}, {'Origin':origin})
        _, body = request('/api/state'); assert json.loads(body)['accounts'] == []
        try:
            request('/api/login', {'password':new_password}, {'Origin':origin})
            raise AssertionError('Reinstallation retained the old active password')
        except urllib.error.HTTPError as exc: assert exc.code == 401
        assert encrypted_recovery(saved_data, new_password, identity) == 'ARCHIVED ENCRYPTED RECOVERY OK'
        assert sentinel.getsockname()[1] == 35123
        print('LINUX INSTALL ACCEPTANCE OK: HTTPS, first-visit setup proof, password/port preservation, CSRF, services, no-op, downgrade refusal, safe uninstall, fresh reinstall and readable encrypted recovery backup')
    finally:
        sentinel.close()


if __name__ == '__main__':
    main()
