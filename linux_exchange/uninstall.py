"""Remove a recognized idle installation while retaining every recovery file."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import time

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from linux_exchange import deploy, install

BACKUPS = Path('/var/backups/xiaojun-exchange')
EXTRAS = (
    Path('/etc/logrotate.d/xiaojun-exchange'),
    Path('/etc/needrestart/conf.d/xiaojun-exchange.conf'),
    Path('/var/lib/xiaojun-exchange-acme'),
    Path('/var/lib/xiaojun-exchange-acme-webroot'),
    Path('/var/log/xiaojun-exchange-acme'),
    Path('/var/log/xiaojun-exchange-nginx'),
)


def plain_path(path):
    """Reject symlinks in ancestors without traversing their targets."""
    path = Path(path)
    if not path.is_absolute() or '..' in path.parts or path == Path(path.anchor):
        raise ValueError('卸载路径不安全，拒绝操作')
    for item in (path, *path.parents):
        if item.is_symlink():
            raise ValueError('卸载路径包含符号链接，拒绝操作')
    return path


def service_state(name):
    properties = 'LoadState,ActiveState,SubState,UnitFileState,FragmentPath,DropInPaths'
    # MainPID belongs to service units; timers schedule services and have no PID.
    if name.endswith('.service'):
        properties += ',MainPID'
    raw = deploy.systemctl('show', name, '--all', '--property=' + properties)
    result = dict(line.split('=', 1) for line in raw.splitlines() if '=' in line)
    expected = set(properties.split(','))
    if set(result) != expected or result['LoadState'] != 'loaded' or result['DropInPaths']:
        raise ValueError(f'无法可靠确认服务配置：{name}')
    if result['FragmentPath'] != str(install.UNITS / name):
        raise ValueError(f'服务来源异常：{name}')
    if result['UnitFileState'] not in {'enabled', 'disabled', 'static'}:
        raise ValueError(f'服务启用状态无法安全恢复：{name}')
    if result['ActiveState'] not in {'active', 'inactive'} or (name.endswith('.service') and not result['MainPID'].isdigit()):
        raise ValueError(f'服务状态不明或尚在切换：{name}')
    return result


def require_stopped(name):
    state = service_state(name)
    if state['ActiveState'] != 'inactive' or state['SubState'] != 'dead' or (name.endswith('.service') and state['MainPID'] != '0'):
        raise ValueError(f'服务尚未完全退出，拒绝移动数据：{name}')


def prepare():
    for path in (install.ROOT, install.CONFIG, install.DATA, install.UNITS, BACKUPS):
        plain_path(path)
    old, version, _ = deploy.installed_release()
    port, origin, _ = deploy.existing_address(argparse.Namespace(host=None, port=None, backend_port=None, tls_cert=None, tls_key=None))
    units = deploy.planned_units(old, old, port)
    if set(install.UNITS.glob('xiaojun-exchange-*')) != set(units):
        raise ValueError('检测到未知的专属服务文件，拒绝卸载')
    states = {path.name: service_state(path.name) for path in units}
    for name in (deploy.WORKER, deploy.WEB, install.NGINX_UNIT):
        if name not in states or states[name]['ActiveState'] != 'active':
            raise ValueError('执行、网页或 HTTPS 服务不正常，拒绝卸载；请先检查原服务')
    for name, state in states.items():
        if name.endswith('.service') and name not in (deploy.WORKER, deploy.WEB, install.NGINX_UNIT):
            if state['ActiveState'] != 'inactive' or state['SubState'] != 'dead' or state['MainPID'] != '0':
                raise ValueError('后台维护或证书任务正在运行，请稍后重试')
    deploy.require_idle()
    sources = [install.ROOT, install.CONFIG, install.DATA, *units]
    for path in EXTRAS:
        plain_path(path)
        if path.exists():
            sources.append(path)
    for path in sources:
        plain_path(path)
        info = path.stat()
        if not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
            raise ValueError('检测到特殊文件，拒绝卸载')
        if any(other != path and path.is_relative_to(other) for other in sources):
            raise ValueError('卸载目录重叠，拒绝操作')
        if path.is_relative_to(BACKUPS) or BACKUPS.is_relative_to(path):
            raise ValueError('备份目录与安装路径重叠，拒绝操作')
    ancestor = BACKUPS
    while not ancestor.exists():
        ancestor = ancestor.parent
    if any(path.stat().st_dev != ancestor.stat().st_dev for path in sources):
        raise ValueError('安装跨越不同文件系统，不能安全原子归档；保留原安装，请人工维护')
    if BACKUPS.exists():
        info = BACKUPS.stat()
        if not BACKUPS.is_dir() or info.st_uid != 0 or info.st_mode & 0o077:
            raise ValueError('私有备份目录权限异常，拒绝操作')
        if any(BACKUPS.glob('*/uninstall-incomplete.json')):
            raise ValueError('存在未完成的卸载记录，保留现场并先人工核对')
    return version, port, origin, sources, states


def uninstall(check=False):
    version, port, origin, sources, states = prepare()
    if check:
        print(f'卸载预检通过：{version}；正式卸载前再次确认交易空闲。加密资料与恢复记录将保留在私有备份。')
        return
    BACKUPS.mkdir(parents=True, mode=0o700, exist_ok=True)
    backup = BACKUPS / f'uninstalled-{time.time_ns()}'
    backup.mkdir(mode=0o700)
    marker = backup / 'uninstall-incomplete.json'
    records = {str(path): f'item-{index}' for index, path in enumerate(sources)}
    with marker.open('x', encoding='utf-8') as stream:
        marker.chmod(0o600)
        json.dump(dict(version=version, paths=records, services=states), stream)
        stream.flush()
        os.fsync(stream.fileno())
    deploy.sync_directory(backup)
    deploy.sync_directory(BACKUPS)
    moved = []
    paused = []
    disabled = []
    worker_stopped = False
    try:
        paused.append(deploy.WEB)
        deploy.systemctl('stop', deploy.WEB)
        require_stopped(deploy.WEB)
        # Once the web entrypoint is closed, no new browser task can race this.
        deploy.require_idle()
        for name, state in states.items():
            if name.endswith('.timer') and state['ActiveState'] == 'active':
                paused.append(name)
                deploy.systemctl('stop', name)
        for name in states:
            if name not in (deploy.WORKER, install.NGINX_UNIT, deploy.WEB):
                require_stopped(name)
        deploy.require_idle()
        worker_stopped = True
        deploy.systemctl('stop', deploy.WORKER)
        paused.append(deploy.WORKER)
        require_stopped(deploy.WORKER)
        paused.append(install.NGINX_UNIT)
        deploy.systemctl('stop', install.NGINX_UNIT)
        for name in states:
            require_stopped(name)
        for name, state in states.items():
            if state['UnitFileState'] == 'enabled':
                disabled.append(name)
                deploy.systemctl('disable', name)
        for path in sources:
            plain_path(path)
            destination = backup / records[str(path)]
            path.rename(destination)
            moved.append((path, destination))
            deploy.sync_directory(path.parent)
            deploy.sync_directory(backup)
        deploy.systemctl('daemon-reload')
        with (backup / 'uninstall-complete.json').open('x', encoding='utf-8') as stream:
            (backup / 'uninstall-complete.json').chmod(0o600)
            stream.write(marker.read_text(encoding='utf-8'))
            stream.flush()
            os.fsync(stream.fileno())
        deploy.sync_directory(backup)
    except BaseException as exc:
        try:
            for original, archived in reversed(moved):
                if original.exists() or original.is_symlink():
                    raise ValueError('原路径已被占用，不能覆盖恢复')
                archived.rename(original)
                deploy.sync_directory(original.parent)
            deploy.systemctl('daemon-reload')
            for name in disabled:
                deploy.systemctl('enable', name)
            for name in (deploy.WORKER, install.NGINX_UNIT, deploy.WEB):
                if name in paused or (name == deploy.WORKER and worker_stopped):
                    deploy.systemctl('start', name)
            for name in paused:
                if name.endswith('.timer'):
                    deploy.systemctl('start', name)
            if worker_stopped:
                deploy.wait_healthy(port, origin)
            (backup / 'uninstall-complete.json').unlink(missing_ok=True)
            marker.rename(backup / 'uninstall-rolled-back.json')
            deploy.sync_directory(backup)
        except BaseException as rollback_error:
            raise ValueError(f'卸载失败且回退未完成；保留私有备份 {backup} 和恢复清单，请人工检查，勿重装或删除数据') from rollback_error
        raise ValueError('卸载未完成，已恢复原安装及数据；请检查服务后再试') from exc
    # Commit only after every archive and the complete manifest is durable. A
    # failed final marker removal leaves a conservative reinstall block; it must
    # never start a rollback after the incomplete marker has disappeared.
    marker.unlink()
    print(f'卸载完成。账号、密钥、配置、交易恢复记录及旧源码保留在私有备份：{backup}\n重新安装时重新选择端口并首次设密，不会自动导入旧账号或恢复任务。恢复旧资料仍需原密码，请保管备份。系统依赖和专用系统用户保留。')


def main(argv=None):
    parser = argparse.ArgumentParser(description='安全卸载并保留私有恢复备份；交易忙碌或状态不明时拒绝')
    parser.add_argument('--check', action='store_true', help='只检查，不停止服务或移动文件')
    args = parser.parse_args(argv)
    try:
        if install.platform.system() != 'Linux' or os.geteuid() != 0:
            raise ValueError('须在 Linux 使用 sudo 运行卸载器')
        with install.deployment_lock():
            with deploy.catch_termination():
                uninstall(args.check)
        return 0
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError, KeyboardInterrupt) as exc:
        print(f'卸载未完成：{exc}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
