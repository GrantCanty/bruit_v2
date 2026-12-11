"""Bounded collector identity/resource diagnostics; never enumerate environment values."""
import datetime
import hashlib
import ipaddress
from pathlib import Path
import platform
import subprocess
import urllib.request


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def identity(binary, rust_root):
    paths = [rust_root / 'Cargo.toml', rust_root / 'Cargo.lock']
    for crate in sorted((rust_root / 'crates').iterdir()):
        if crate.is_dir():
            paths.append(crate / 'Cargo.toml')
            paths.extend(sorted((crate / 'src').rglob('*.rs')))
    paths.extend([rust_root / 'tools' / name for name in ('capture_l3.py', 'collector_environment.py')])
    sources = {str(path.relative_to(rust_root)): sha256(path)
               for path in paths if path.is_file() and not path.is_symlink()}
    versions = {}
    for tool in ('rustc', 'cargo'):
        try:
            result = subprocess.run([tool, '--version'], stdin=subprocess.DEVNULL,
                                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                    timeout=5, check=False)
            versions[tool] = result.stdout[:256].decode(errors='replace').strip() if result.returncode == 0 else None
        except (OSError, subprocess.TimeoutExpired):
            versions[tool] = None
    return {'binary_sha256': sha256(binary), 'source_files_sha256': sources,
            'versions': versions, 'system': platform.system(), 'kernel': platform.release(),
            'machine': platform.machine(), 'python': platform.python_version(),
            'identity_scope': 'local source files; binary hash does not prove which sources built it'}


def observe_egress():
    """Optional best-effort public trace request; not proof of WebSocket NAT mapping."""
    observation = {'observed_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
                   'scope': 'separate HTTPS request; may differ from WebSocket egress'}
    try:
        with urllib.request.urlopen('https://www.kraken.com/cdn-cgi/trace', timeout=5) as response:
            data = response.read(8193)
        if len(data) > 8192:
            raise ValueError('oversized trace')
        fields = dict(line.split('=', 1) for line in data.decode().splitlines() if '=' in line)
        observation['public_ip'] = str(ipaddress.ip_address(fields['ip']))
        colo = fields.get('colo', '')
        observation['colo'] = colo if len(colo) == 3 and colo.isascii() and colo.isupper() and colo.isalpha() else None
    except (OSError, ValueError, KeyError, UnicodeError):
        observation['unavailable'] = True
    return observation


def bounded_text(path):
    try:
        with path.open('rb') as source:
            data = source.read(65537)
        return data.decode() if len(data) <= 65536 else ''
    except (OSError, UnicodeError):
        return ''


def counters(text, allowed):
    result = {}
    for line in text.splitlines():
        fields = line.replace(':', ' ').split()
        if len(fields) >= 2 and fields[0] in allowed and fields[1].isdigit():
            result[fields[0]] = int(fields[1])
    return result


def process_pressure(pid, proc_root=Path('/proc'), cgroup_root=Path('/sys/fs/cgroup')):
    process = proc_root / str(pid)
    status = counters(bounded_text(process / 'status'), {'VmRSS', 'Threads', 'voluntary_ctxt_switches', 'nonvoluntary_ctxt_switches'})
    result = {'observed_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
              'pid': pid, 'process_status': status,
              'process_io': counters(bounded_text(process / 'io'), {'rchar', 'wchar', 'syscr', 'syscw', 'read_bytes', 'write_bytes', 'cancelled_write_bytes'})}
    for line in bounded_text(process / 'cgroup').splitlines():
        if line.startswith('0::'):
            try:
                group = (cgroup_root / line[3:].lstrip('/')).resolve()
            except (OSError,ValueError,RuntimeError):
                continue
            if group != cgroup_root.resolve() and cgroup_root.resolve() not in group.parents:
                continue
            result['cgroup_v2_scope'] = 'shared process cgroup; not collector-only attribution'
            result['cgroup_cpu'] = counters(bounded_text(group / 'cpu.stat'),
                {'usage_usec', 'user_usec', 'system_usec', 'nr_periods', 'nr_throttled', 'throttled_usec'})
            result['cgroup_memory_events'] = counters(bounded_text(group / 'memory.events'), {'low', 'high', 'max', 'oom', 'oom_kill'})
            memory = bounded_text(group / 'memory.current').strip()
            result['cgroup_memory_current_bytes'] = int(memory) if memory.isdigit() else None
            break
    result['available'] = bool(status)
    return result
