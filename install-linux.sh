#!/usr/bin/env bash
set -Eeuo pipefail
umask 022

repo="yushengsheng/xiaojun-bn"
version=""
args=()
password=""
old_password=""
credentials=0
action="auto"
if [[ $# -ge 3 && "$1" != -* && "$2" != -* && ! "$1" =~ ^[0-9]+$ ]]; then
    args+=(--host "$1" --port "$2")
    password="$3"; credentials=1
    shift 3
elif [[ $# -ge 1 && "$1" != -* ]]; then
    args+=(--port "$1")
    shift
fi
while [[ $# -gt 0 ]]; do
    case "$1" in
        --version)
            [[ $# -ge 2 ]] || { printf '%s\n' '--version 缺少 vX.Y.Z 版本号' >&2; exit 1; }
            version="$2"; shift 2 ;;
        --password|--old-password)
            [[ $# -ge 2 ]] || { printf '%s\n' '密码参数缺少值；留空请写两个单引号' >&2; exit 1; }
            if [[ "$1" == --password ]]; then password="$2"; else old_password="$2"; fi
            credentials=1; shift 2 ;;
        --update|--uninstall)
            [[ "$action" == auto ]] || { printf '%s\n' '更新和卸载参数不能重复或混用' >&2; exit 1; }
            action="${1#--}"; shift ;;
        --help|-h)
            printf '%s\n' '首次安装: sudo bash install-linux.sh 面板端口 [--version vX.Y.Z]' \
                '更新: sudo bash install-linux.sh --update [--version vX.Y.Z]' \
                '卸载: sudo bash install-linux.sh --uninstall（保留私有恢复备份）' \
                '自动识别公网 IPv4；首次打开安装完成后的专用链接设置密码。' \
                "兼容旧命令: sudo bash install-linux.sh 公网IP 面板端口 '自定义密码'" \
                '填写新密码时安全提示原密码；留空沿用。首次密码至少8位。' \
                '也支持 --host 地址 --port 端口 --password 密码；--old-password 可用于非交互改密。' \
                '可选 [--check] [--version vX.Y.Z]' \
                '自动识别：未安装则新装；已有新版本且交易空闲则升级；同版本跳过，拒绝降级。' \
                '首次安装可选 --host 地址；端口参数 --port 26483 --backend-port 18880。' \
                '自备证书：--tls-cert 完整证书 --tls-key 私钥；默认自动证书需开放 TCP 80。' \
                '支持 Ubuntu 24.04、Debian 12/13 x86_64 和 systemd；升级保留原地址、证书和数据。'
            exit 0 ;;
        *) args+=("$1"); shift ;;
    esac
done
if [[ "$action" == update ]]; then
    # Bash 3.2 treats an empty array as unset under nounset; preserve zero words.
    for argument in ${args[@]+"${args[@]}"}; do
        [[ "$argument" != --retry-incomplete ]] || { printf '%s\n' '--update 不能与 --retry-incomplete 同用。' >&2; exit 1; }
    done
fi
if [[ "$EUID" -ne 0 ]]; then
    printf '%s\n' '请使用 sudo bash install-linux.sh' >&2; exit 1
fi
if [[ "$(uname -s)" != Linux || "$(uname -m)" != x86_64 || ! -d /run/systemd/system ]]; then
    printf '%s\n' '需要 Linux x86_64 和正在运行的 systemd' >&2; exit 1
fi
source /etc/os-release
case "${ID:-}:${VERSION_ID:-}" in
    ubuntu:24.04|debian:12|debian:13) ;;
    *) printf '%s\n' '仅支持 Ubuntu 24.04、Debian 12/13' >&2; exit 1 ;;
esac
exec 9>/run/xiaojun-exchange-deploy.lock
flock -n 9 || { printf '%s\n' '另一个安装/升级正在进行，请稍后重试' >&2; exit 1; }
existing=0
for path in /opt/xiaojun-exchange /etc/xiaojun-exchange /var/lib/xiaojun-exchange; do
    if [[ -e "$path" || -L "$path" ]]; then existing=1; fi
done
if compgen -G '/etc/systemd/system/xiaojun-exchange-*' >/dev/null; then existing=1; fi
if compgen -G '/var/backups/xiaojun-exchange/*/uninstall-incomplete.json' >/dev/null; then
    printf '%s\n' '存在未完成的卸载恢复记录，请先人工检查私有备份，拒绝继续安装、更新或卸载。' >&2; exit 1
fi
if [[ "$action" == update && "$existing" -eq 0 ]]; then
    printf '%s\n' '尚未安装，不能更新；首次安装请指定面板端口。' >&2; exit 1
fi
if [[ "$action" == uninstall ]]; then
    [[ -z "$version" && "$credentials" -eq 0 && ( ${#args[@]} -eq 0 || ( ${#args[@]} -eq 1 && "${args[0]}" == --check ) ) ]] || {
        printf '%s\n' '卸载只支持 --uninstall [--check]，不能附带安装或密码参数。' >&2; exit 1;
    }
    if [[ "$existing" -eq 0 ]]; then printf '%s\n' '未检测到安装，无需卸载。'; exit 0; fi
    manager=/opt/xiaojun-exchange/current/linux_exchange/uninstall.py
    [[ -f "$manager" ]] || { printf '%s\n' '现有版本不含安全卸载管理器，请先更新；没有删除任何数据。' >&2; exit 1; }
    # Use the locally installed manager; uninstall never downloads dependencies.
    exec python3 "$manager" ${args[@]+"${args[@]}"}
fi
if [[ "$existing" -eq 0 ]]; then
    port_provided=0
    for argument in ${args[@]+"${args[@]}"}; do
        if [[ "$argument" == --port || "$argument" == --port=* ]]; then port_provided=1; fi
    done
    [[ "$port_provided" -eq 1 ]] || { printf '%s\n' '首次安装请指定面板端口，例如：sudo bash install-linux.sh 26483' >&2; exit 1; }
fi
missing=()
command -v python3 >/dev/null || missing+=(python3)
command -v curl >/dev/null || missing+=(curl)
[[ -f /etc/ssl/certs/ca-certificates.crt ]] || missing+=(ca-certificates)
if [[ ${#missing[@]} -gt 0 ]]; then
    if [[ " ${args[*]-} " == *" --check "* ]]; then
        printf '%s\n' '预检需要先安装 python3、curl 和 ca-certificates' >&2; exit 1
    fi
    timeout 300 apt-get -o Acquire::Retries=3 -o Acquire::http::Timeout=30 -o Acquire::https::Timeout=30 update
    DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=l timeout 600 apt-get install -y --no-install-recommends "${missing[@]}"
fi
python3 -c 'import sys; assert sys.version_info >= (3,11), "需要 Python 3.11+"'
stage="$(mktemp -d -t xiaojun-install.XXXXXXXX)"
trap 'rm -rf -- "$stage"' EXIT
download() {
    curl --proto '=https' --proto-redir '=https' --tlsv1.2 --fail --location \
        --connect-timeout 15 --max-time 600 --retry 3 --retry-max-time 900 \
        --max-filesize 268435456 --output "$1" "$2"
}
if [[ -z "$version" ]]; then
    download "$stage/latest.json" "https://api.github.com/repos/$repo/releases/latest"
    version="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["tag_name"])' "$stage/latest.json")"
fi
if [[ ! "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    printf '%s\n' '无法确认正式发行版本号，停止部署' >&2; exit 1
fi
asset="xiaojun-bn-$version-linux-amd64.tar.gz"
url="https://github.com/$repo/releases/download/$version"
printf '检查正式发行版：%s\n' "$version"
download "$stage/$asset" "$url/$asset"
download "$stage/SHA256SUMS" "$url/SHA256SUMS"
python3 - "$stage" "$asset" <<'PY'
from pathlib import Path
import hashlib,shutil,sys,tarfile
stage=Path(sys.argv[1]);asset=sys.argv[2]
rows=[line.split() for line in (stage/'SHA256SUMS').read_text().splitlines()]
matches=[row[0] for row in rows if len(row)==2 and row[1]==asset]
with (stage/asset).open('rb') as stream:digest=hashlib.file_digest(stream,'sha256').hexdigest()
if len(matches)!=1 or digest!=matches[0]:raise SystemExit('发行包 SHA-256 校验失败，停止部署')
with tarfile.open(stage/asset) as archive:
    entries=archive.getmembers()
    if len(entries)>4096 or sum(e.size for e in entries)>768*1024*1024:
        raise SystemExit('发行包超出资源上限')
    names=set()
    for entry in entries:
        path=Path(entry.name)
        if not entry.isfile() or path.is_absolute() or '..' in path.parts or entry.mode & 0o7000 or path.as_posix() in names:
            raise SystemExit('发行包包含不安全路径或重复文件')
        names.add(path.as_posix())
        destination=stage/'source'/path
        destination.parent.mkdir(parents=True,exist_ok=True)
        with archive.extractfile(entry) as source, destination.open('xb') as target:
            shutil.copyfileobj(source,target,1024*1024)
        destination.chmod(0o755 if entry.name.startswith('bin/') else 0o644)
PY
if [[ ! -f "$stage/source/linux_exchange/deploy.py" ]]; then
    printf '%s\n' '此版本尚不支持自动升级；请选择包含 linux_exchange/deploy.py 的新版正式发行包。' >&2
    exit 1
fi
host_provided=0
for argument in ${args[@]+"${args[@]}"}; do
    if [[ "$argument" == --host || "$argument" == --host=* ]]; then host_provided=1; fi
done
if [[ "$existing" -eq 0 && "$host_provided" -eq 0 ]]; then
    detected_host=""
    for endpoint in https://api4.ipify.org https://ipv4.icanhazip.com; do
        if candidate="$(curl --proto '=https' --tlsv1.2 --fail --silent --show-error \
            --connect-timeout 5 --max-time 10 --max-filesize 64 "$endpoint" 2>/dev/null)" && \
            detected_host="$(printf '%s' "$candidate" | python3 -c 'import ipaddress,sys; a=ipaddress.IPv4Address(sys.stdin.read().strip()); assert a.is_global; print(a)' 2>/dev/null)"; then
            break
        fi
        detected_host=""
    done
    [[ -n "$detected_host" ]] || { printf '%s\n' '无法自动识别公网 IPv4；请添加 --host 公网IPv4或域名后重试。' >&2; exit 1; }
    args+=(--host "$detected_host")
fi
if [[ "$credentials" -eq 1 ]]; then
    printf '%s\0%s' "$password" "$old_password" | python3 "$stage/source/linux_exchange/deploy.py" \
        --source "$stage/source" --credentials-stdin ${args[@]+"${args[@]}"}
else
    python3 "$stage/source/linux_exchange/deploy.py" --source "$stage/source" ${args[@]+"${args[@]}"}
fi
# Older supported releases already accept fragment setup tokens, but their
# installer only printed a command to read the token. Keep version pinning usable.
python3 - "$stage/source" <<'PY'
from pathlib import Path
import sys,urllib.parse
sys.path.insert(0,sys.argv[1])
from linux_exchange import install
token=install.DATA/'setup-token'
if not getattr(install,'SELF_SERVICE_SETUP_LINK',False) and token.is_file() and not token.is_symlink():
    values=[line.split('=',1)[1] for line in (install.CONFIG/'server.env').read_text().splitlines() if line.startswith('XIAOJUN_PUBLIC_ORIGIN=')]
    if len(values)==1 and values[0].startswith('https://'):
        print('首次设置密码（请勿分享此链接）：'+values[0]+'/#setup='+urllib.parse.quote(token.read_text().strip(),safe=''))
PY
