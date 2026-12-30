#!/usr/bin/env python3
"""Linux/systemd deployment helper used by the two shell entry points."""
import fcntl
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import platform
import pwd
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request

PACKAGE = Path(__file__).resolve().parent
UNIT = Path('/etc/systemd/system/tibridge-ce.service')
ACCOUNT = 'tibridge-ce'
DB_FIELDS = ('DB_HOST', 'DB_PORT', 'DB_NAME', 'DB_SCHEMA', 'DB_USER', 'DB_PASSWORD', 'DB_SSLMODE')
KEYS = set(DB_FIELDS) | set('INSTALL_DIR DATA_DIR WEB_HOST WEB_PORT INITIAL_ADMIN_USERNAME INITIAL_ADMIN_PASSWORD DB_DRIVER DB_DSN DISABLE_CAPTCHA PROMETHEUS_URL PROMETHEUS_JOB TICDC_PROMETHEUS_URL'.split())


def metadata_dsn(cfg):
    driver = cfg['DB_DRIVER']
    if driver not in ('sqlite', 'mysql', 'pgsql'):
        raise ValueError('DB_DRIVER 可选 sqlite、mysql 或 pgsql')
    if cfg['DB_DSN']:
        if any(cfg[key] for key in DB_FIELDS):
            raise ValueError('旧配置 DB_DSN 与分项连接参数只能填写一组')
        return cfg['DB_DSN']
    if driver == 'sqlite':
        if any(cfg[key] for key in DB_FIELDS):
            raise ValueError('SQLite 使用本地文件；如需连接外部库，请修改 DB_DRIVER')
        return str(Path(cfg['DATA_DIR'])/'metadata.db')

    host, port = cfg['DB_HOST'], cfg['DB_PORT'] or ('3306' if driver == 'mysql' else '5432')
    name, schema = cfg['DB_NAME'], cfg['DB_SCHEMA']
    user, password = cfg['DB_USER'], cfg['DB_PASSWORD']
    if driver == 'mysql' and schema:
        if name and name != schema:
            raise ValueError('MySQL 的 DB_NAME 与 DB_SCHEMA 指向同一个库，请填写相同的库名')
        name = schema
    if not host or not name or not user:
        raise ValueError('外部元数据库必须填写 DB_HOST、DB_NAME 和 DB_USER')
    if not re.fullmatch(r'[0-9]{1,5}', port) or not 1 <= int(port) <= 65535:
        raise ValueError('DB_PORT 必须是 1 到 65535 之间的整数')
    if ':' in host:
        literal = host[1:-1] if host.startswith('[') and host.endswith(']') else host
        try:
            ipaddress.IPv6Address(literal)
        except ValueError:
            raise ValueError('DB_HOST 请单独填写主机名或 IP 地址，端口填在 DB_PORT')
        host = '[' + literal + ']'
    elif not re.fullmatch(r'[\w.-]+', host):
        raise ValueError('DB_HOST 请单独填写主机名或 IP 地址')

    if driver == 'mysql':
        if cfg['DB_SSLMODE']:
            raise ValueError('DB_SSLMODE 适用于 PostgreSQL')
        # The pinned MySQL driver reads credentials and the database name literally.
        if ':' in user or '/' in name or '?' in name:
            raise ValueError('当前 MySQL 驱动不支持用户名含冒号，或库名含 /、?')
        return '{}:{}@tcp({}:{})/{}?charset=utf8mb4&parseTime=true'.format(user, password, host, port, name)

    sslmode = cfg['DB_SSLMODE'] or 'require'
    if sslmode not in ('disable', 'require', 'verify-ca', 'verify-full'):
        raise ValueError('DB_SSLMODE 可选 disable、require、verify-ca 或 verify-full')
    params = {'sslmode': sslmode}
    if schema:
        # search_path accepts a list. Quote the supplied schema as one SQL identifier.
        params['search_path'] = '"' + schema.replace('"', '""') + '"'
    quote = urllib.parse.quote
    return 'postgres://{}:{}@{}:{}/{}?{}'.format(
        quote(user, safe=''), quote(password, safe=''), quote(host, safe='[]:'), port,
        quote(name, safe=''), urllib.parse.urlencode(params))


def config(path):
    cfg = {}
    for line in path.read_text(encoding='utf-8-sig').splitlines():
        if not line.strip() or line.lstrip().startswith('#'):
            continue
        key, sep, value = line.partition('=')
        if not sep or key not in KEYS or key in cfg or '\x00' in value:
            raise ValueError('无效或重复的配置项 ' + key)
        cfg[key] = value
    for key in KEYS:
        cfg.setdefault(key, '')
    cfg['DATA_DIR'] = cfg['DATA_DIR'] or cfg['INSTALL_DIR'] + '/data'
    for key in ('INSTALL_DIR', 'DATA_DIR'):
        value = cfg[key]
        if not re.fullmatch(r'/[A-Za-z0-9_./-]+', value) or str(Path(value).resolve()) != value or value == '/':
            raise ValueError(key + ' 必须是规范绝对路径，只支持字母、数字、下划线、点、斜杠和连字符')
    root, data = Path(cfg['INSTALL_DIR']), Path(cfg['DATA_DIR'])
    if data == root or data in root.parents or (root in data.parents and data != root/'data'):
        raise ValueError('DATA_DIR 必须使用安装目录下的 data 或独立目录')
    ipaddress.ip_address(cfg['WEB_HOST'])
    if cfg['DISABLE_CAPTCHA'] not in ('', 'false', 'true'):
        raise ValueError('DISABLE_CAPTCHA 取值为 true 或 false')
    if not 1 <= int(cfg['WEB_PORT']) <= 65535:
        raise ValueError('WEB_PORT 超出范围')
    cfg['DB_DSN'] = metadata_dsn(cfg)
    return cfg


def unit_text(root):
    return """[Unit]
Description=TiBridge CE
Wants=network-online.target
After=network-online.target

[Service]
Type=simple
User=tibridge-ce
WorkingDirectory={root}
ExecStart=/usr/bin/python3 {root}/current/manage.py run {root}/tibridge.conf
Restart=on-failure
RestartSec=5
KillMode=mixed
TimeoutStopSec=120
UMask=0077

[Install]
WantedBy=multi-user.target
""".format(root=root)


def systemctl(*args):
    subprocess.run(['systemctl'] + list(args), check=True)


def launch(cfg):
    root, data = Path(cfg['INSTALL_DIR']), Path(cfg['DATA_DIR'])
    host = cfg['WEB_HOST']
    addr = ('[' + host + ']' if ':' in host else host) + ':' + cfg['WEB_PORT']
    env = dict(os.environ, DBNGINX_WEB_TICDC_BINARY=str(root/'current/bin/cdc'),
               DBNGINX_WEB_TICDC_DATA_DIR=str(data/'engine'), DBNGINX_WEB_DB_DRIVER=cfg['DB_DRIVER'],
               DBNGINX_WEB_DB_DSN=cfg['DB_DSN'],
               DBNGINX_WEB_INITIAL_ADMIN_USERNAME=cfg['INITIAL_ADMIN_USERNAME'],
               DBNGINX_WEB_INITIAL_ADMIN_PASSWORD=cfg['INITIAL_ADMIN_PASSWORD'],
               DBNGINX_WEB_DISABLE_CAPTCHA=cfg['DISABLE_CAPTCHA'],
               DBNGINX_WEB_PROMETHEUS_URL=cfg['PROMETHEUS_URL'], DBNGINX_WEB_PROMETHEUS_JOB=cfg['PROMETHEUS_JOB'],
               DBNGINX_WEB_TICDC_PROMETHEUS_URL=cfg['TICDC_PROMETHEUS_URL'] or cfg['PROMETHEUS_URL'])
    exe = str(root/'current/bin/tibridge-web')
    os.execve(exe, [exe, '-addr', addr, '-ui-dir', str(root/'current/ui')], env)


def write_file(path, contents, mode, group=0):
    fd, tmp = tempfile.mkstemp(dir=str(path.parent))
    try:
        with os.fdopen(fd, 'wb') as file:
            file.write(contents)
            os.fchown(file.fileno(), 0, group)
            os.fchmod(file.fileno(), mode)
        os.replace(tmp, str(path))
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def use_release(root, target):
    link = root/'.next-release'
    if link.is_symlink():
        link.unlink()
    link.symlink_to(target)
    link.replace(root/'current')


def check_health(cfg):
    host = cfg['WEB_HOST']
    if ipaddress.ip_address(host).is_unspecified:
        host = '::1' if ':' in host else '127.0.0.1'
    url = 'http://{}:{}/api/ready'.format('['+host+']' if ':' in host else host, cfg['WEB_PORT'])
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    # The first SQLite schema migration may need many fsyncs on busy hosts.
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            with client.open(url, timeout=2) as response:
                ready = json.load(response)
            if ready.get('status') == 'ready' and ready.get('ticdc') == 'ready':
                invocation = subprocess.check_output(['systemctl','show',UNIT.name,'-p','InvocationID','--value']).decode().strip()
                logs = subprocess.check_output(['journalctl','--no-pager','-o','cat','_SYSTEMD_INVOCATION_ID='+invocation]).decode(errors='replace')
                if 'using in-memory seed data' in logs or 'metadata database '+cfg['DB_DRIVER']+' unavailable' in logs:
                    raise ValueError('元数据库连接或迁移失败，请检查 journalctl -u '+UNIT.name)
                if 'metadata database status: connected' in logs:
                    return
        except OSError:
            pass
        time.sleep(0.5)
    raise RuntimeError('服务就绪或元数据库检查超时，请检查 journalctl -u '+UNIT.name)


def check_owner(path):
    for parent in (path,) + tuple(path.parents):
        st = parent.stat()
        if st.st_uid != 0 or st.st_mode & 0o022:
            raise ValueError('此路径必须由 root 管理且其他用户不可写: '+str(parent))


def install(cfg, source):
    root, data = Path(cfg['INSTALL_DIR']), Path(cfg['DATA_DIR'])
    arch = {'x86_64':'amd64', 'aarch64':'arm64'}.get(platform.machine())
    if ('ARCH='+str(arch)) not in (PACKAGE/'BUILD').read_text().splitlines():
        raise ValueError('安装包架构与本机不匹配')
    subprocess.run(['sha256sum','--check','--quiet','SHA256SUMS'], cwd=str(PACKAGE), check=True)
    if not shutil.which('ps'):
        raise RuntimeError('需要安装 procps')
    root.mkdir(parents=True, exist_ok=True)
    marker = root/'.tibridge-install'
    if marker.exists():
        if marker.read_text() != str(data):
            raise ValueError('已有安装的数据目录不一致')
    elif any(root.iterdir()):
        raise ValueError('INSTALL_DIR 已被其他文件占用')
    elif data.exists() and any(data.iterdir()):
        raise ValueError('DATA_DIR 非空且不属于本安装')
    # Root executes release files and the service account writes only to data.
    check_owner(root)
    data.parent.mkdir(parents=True, exist_ok=True)
    check_owner(data.parent)
    root.chmod(0o755)
    write_file(marker, str(data).encode(), 0o600)
    try:
        account = pwd.getpwnam(ACCOUNT)
    except KeyError:
        subprocess.run(['useradd','--system','--user-group','--no-create-home','--home-dir',str(data),'--shell','/sbin/nologin',ACCOUNT], check=True)
        account = pwd.getpwnam(ACCOUNT)
    if account.pw_uid == 0:
        raise ValueError('服务账号不能使用 UID 0')
    data.mkdir(parents=True, exist_ok=True)
    os.chown(str(data),account.pw_uid,account.pw_gid)
    data.chmod(0o700)
    releases = root/'releases'
    if releases.is_symlink():
        raise ValueError('版本目录不能是符号链接')
    releases.mkdir(exist_ok=True)
    check_owner(releases)
    # The installer may run under umask 077. Only the service group needs
    # to traverse this directory and read the installed runtime.
    os.chown(str(releases), 0, account.pw_gid)
    releases.chmod(0o750)
    dest = Path(tempfile.mkdtemp(prefix='ce-',dir=str(releases)))
    dest.chmod(0o755)
    old = os.readlink(str(root/'current')) if (root/'current').is_symlink() else None
    saved = root/'tibridge.conf'
    prior = saved.read_bytes() if saved.exists() else None
    had_unit = UNIT.exists()
    try:
        for folder in ('bin','ui','licenses'):
            shutil.copytree(str(PACKAGE/folder),str(dest/folder))
        for name in ('manage.py','BUILD','SHA256SUMS','README.md','install.sh','uninstall.sh'):
            shutil.copyfile(str(PACKAGE/name),str(dest/name))
        for path in (dest/'manage.py', dest/'bin', dest/'ui', *(dest/'bin').rglob('*'), *(dest/'ui').rglob('*')):
            os.chown(str(path), 0, account.pw_gid)
            path.chmod(0o750 if path.is_dir() or path.parent == dest/'bin' else 0o640)
        # Refuse a port conflict before stopping any existing service.
        old_cfg = config(saved) if had_unit and saved.exists() else {}
        if not had_unit or cfg['WEB_PORT'] != old_cfg.get('WEB_PORT'):
            family = socket.AF_INET6 if ':' in cfg['WEB_HOST'] else socket.AF_INET
            with socket.socket(family) as sock:
                sock.bind((cfg['WEB_HOST'],int(cfg['WEB_PORT'])))
        if had_unit:
            systemctl('stop',UNIT.name)
        use_release(root,str(dest))
        write_file(saved, source.read_bytes(), 0o640, account.pw_gid)
        write_file(UNIT,unit_text(root).encode(),0o644)
        systemctl('daemon-reload')
        systemctl('enable','--now',UNIT.name)
        check_health(cfg)
        write_file(root/'uninstall.sh', (PACKAGE/'uninstall.sh').read_bytes(), 0o755)
    except BaseException:
        if (root/'current').resolve() == dest:
            if UNIT.exists():
                systemctl('stop',UNIT.name)
            if old:
                use_release(root,old)
                write_file(saved,prior,0o640,account.pw_gid)
                systemctl('start',UNIT.name)
            else:
                if UNIT.exists():
                    systemctl('disable',UNIT.name)
                    UNIT.unlink()
                    systemctl('daemon-reload')
                (root/'current').unlink()
        shutil.rmtree(str(dest))
        raise
    if old and Path(old).parent == releases:
        shutil.rmtree(old)
    print('TiBridge CE 已启动，自启已启用，安装目录 '+str(root))


def uninstall(cfg):
    root = Path(cfg['INSTALL_DIR'])
    check_owner(root)
    if not (root/'.tibridge-install').is_file():
        raise ValueError('找不到该安装的标记')
    if UNIT.exists():
        systemctl('disable','--now',UNIT.name)
        UNIT.unlink()
        systemctl('daemon-reload')
    link = root/'current'
    if link.is_symlink() and link.resolve().parent == root/'releases':
        dest = link.resolve()
        link.unlink()
        shutil.rmtree(str(dest))
    if (root/'uninstall.sh').exists():
        (root/'uninstall.sh').unlink()
    print('已卸载系统服务和程序，保留配置及数据目录 '+cfg['DATA_DIR'])


def main():
    action, filename = sys.argv[1:]
    source = Path(filename)
    cfg = config(source)
    if action == 'run':
        launch(cfg)
    if os.geteuid() != 0 or action not in ('install','uninstall'):
        raise ValueError('安装和卸载需要 root 权限')
    with open('/run/tibridge-ce-install.lock','a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        root = Path(cfg['INSTALL_DIR'])
        if UNIT.is_symlink() or (UNIT.exists() and UNIT.read_text() != unit_text(root)):
            raise ValueError('同名 systemd 单元已被其他安装使用')
        if not UNIT.exists() and subprocess.check_output(['systemctl','show',UNIT.name,'-p','LoadState']).strip() != b'LoadState=not-found':
            raise ValueError('同名 systemd 单元已存在')
        if action == 'install':
            install(cfg,source)
        else:
            uninstall(cfg)


if __name__ == '__main__':
    try:
        main()
    except (ValueError,OSError,RuntimeError,subprocess.CalledProcessError) as exc:
        sys.exit(str(exc))
