"""shyni API 현황·재시작 (0.9.19).

- 현황: GET /health/ready 조회 (인증 불필요). 수동 새로고침은
  연속 실패 횟수에 셈하지 않는다 — 횟수는 자동 검사만 셈한다.
- 재시작: FF 안의 Docker 소켓으로 shyni 컨테이너 안에서 exec을 실행해
  uvicorn에 SIGTERM을 보낸다. supervisord가 API를 다시 띄운다.
  신호 전에 포트 8000을 쥔 고아 프로세스를 찾아 정리한다 (2026-12-11
  아침 실측: 고아 2개가 새 API의 바인드를 3번 실패시켰다).
- 자동 재시작: 확인 주기(confirm_cycle)에서 방아쇠를 검사한다.
  A health 연속 실패 / B 프로브 큐 정체(완료 0건) / D 시간 초과 급증
  (A·B와 함께일 때만 보조로 기록되고, D만으로는 발동하지 않는다).

연결 방식은 Docker 소켓 하나뿐이다. control 파일·네이티브 방식은
없다. 샤이니는 Docker 이미지로만 배포되고 소스가 공개되지 않아
네이티브 설치 방법이 없다 (2026-12-11 확인). 소켓은 FF 표준이
아니고, 없으면 다시 시작하지 않고 알림만 남긴다.

재시작은 배경 스레드에서만 실행한다. 웹 명령은 신호를 보내고 바로
돌려주고, health 확인까지의 대기는 스레드가 맡는다 — 웹 요청이
몇 분씩 붙잡히면 안 되기 때문이다.
"""
import http.client
import json
import os
import socket
import threading
import time
import urllib.parse
from datetime import datetime, timedelta

import requests

from .setting_io import get_direct, get_int_direct
from .setup import *

logger = P.logger

PREFIX = 'base_shyni_api_'

# 재시작이 진행 중인지 — 수동·자동이 겹치지 않게 잠금 하나로 막는다.
_restart_lock = threading.Lock()
_restart_in_progress = False


def _get(key, default=None):
    v = get_direct(PREFIX + key)
    return default if v is None else v


def _get_int(key, default):
    v = get_int_direct(PREFIX + key)
    return default if v is None else v


def _get_bool(key, default=False):
    v = get_direct(PREFIX + key)
    if v is None:
        return default
    return v == 'True'


def _set(key, value):
    P.ModelSetting.set(PREFIX + key, value)


def _now_text(now=None):
    return (now or datetime.now()).strftime('%Y-%m-%d %H:%M:%S')


# ---------- 현황 ----------

def check_health(timeout=5):
    """GET /health/ready 한 번 조회.

    (ok, data, elapsed_ms, error)를 돌려준다. data는 응답 JSON
    (버전·git_sha·구성 요소 상태 등)이고, 실패하면 빈 dict이다."""
    from .shyni_backend import ShyniBackend
    url, _ = ShyniBackend.get_config()
    if not url:
        return False, {}, 0, 'shyni 주소가 설정되지 않았습니다.'
    t0 = time.time()
    try:
        res = requests.get(f'{url}/health/ready', timeout=timeout)
        ms = int((time.time() - t0) * 1000)
        if res.status_code == 200:
            try:
                data = res.json()
            except Exception:
                data = {}
            if not isinstance(data, dict):
                data = {}
            return True, data, ms, None
        return False, {}, ms, f'응답 코드 {res.status_code}'
    except Exception as e:
        return False, {}, int((time.time() - t0) * 1000), str(e)


def get_status_snapshot():
    """현황 새로고침용 — 화면에 보여 줄 값을 한 번에 모은다.

    수동 새로고침은 연속 실패 횟수에 셈하지 않는다. DB 조회가
    실패하면 해당 항목은 None으로 두고 나머지는 그대로 돌려준다."""
    ok, data, ms, err = check_health(timeout=5)
    sock_path = _get('docker_sock', '/var/run/docker.sock') or ''
    container = (_get('container', '') or '').strip()
    snap = {
        'health_ok': ok,
        'health_ms': ms,
        'health_error': err,
        'health_status': data.get('status') if isinstance(data, dict) else None,
        'version': data.get('version') if isinstance(data, dict) else None,
        'git_sha': data.get('git_sha') if isinstance(data, dict) else None,
        'build_date': data.get('build_date') if isinstance(data, dict) else None,
        'components': {k: (data.get('checks') or {}).get(k, {}).get('status')
                       for k in ('postgres', 'redis', 'meilisearch')}
                       if isinstance(data, dict) else {},
        'fail_count': _get_int('health_fail_count', 0),
        'last_ok': _get('health_last_ok', '') or '',
        'last_restart_time': _get('last_restart_time', '') or '',
        'last_restart_result': _get('last_restart_result', '') or '',
        'last_restart_mode': _get('last_restart_mode', '') or '',
        'socket_path': sock_path,
        'socket_ok': bool(sock_path) and os.path.exists(sock_path),
        'container': container,
        'queued_count': None,
        'queued_oldest_age_min': None,
        'last_finish_time': None,
    }
    try:
        from .model_scan import ModelScanItem
        with F.app.app_context():
            queued = (F.db.session.query(ModelScanItem)
                      .filter(ModelScanItem.shyni_status == 'RUNNING',
                              ModelScanItem.shyni_phase == 'queued')
                      .order_by(ModelScanItem.process_start_time.asc()).all())
            snap['queued_count'] = len(queued)
            if queued and queued[0].process_start_time is not None:
                snap['queued_oldest_age_min'] = int(
                    (datetime.now() - queued[0].process_start_time)
                    .total_seconds() // 60)
            last_finish = (F.db.session.query(ModelScanItem.process_finish_time)
                           .filter(ModelScanItem.shyni_status == 'FINISH',
                                   ModelScanItem.process_finish_time.isnot(None))
                           .order_by(ModelScanItem.process_finish_time.desc())
                           .first())
            if last_finish and last_finish[0] is not None:
                snap['last_finish_time'] = last_finish[0].strftime('%Y-%m-%d %H:%M:%S')
    except Exception as e:
        logger.warning(f'[ShyniAPI] 현황 메이트 수치 조회 실패: {e}')
    return snap


# ---------- Docker 소켓 ----------

class _UnixHTTPConnection(http.client.HTTPConnection):
    """Unix 소켓으로 말하는 HTTP 연결 — requests는 소켓을 못 쓴다."""

    def __init__(self, sock_path, timeout=10):
        super().__init__('localhost', timeout=timeout)
        self._sock_path = sock_path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self._sock_path)


def _docker_request(sock_path, method, path, body=None, timeout=10):
    """Docker API 한 번 호출. (HTTP 상태, JSON dict)를 돌려준다."""
    conn = _UnixHTTPConnection(sock_path, timeout=timeout)
    try:
        headers = {}
        payload = None
        if body is not None:
            payload = json.dumps(body)
            headers['Content-Type'] = 'application/json'
        conn.request(method, path, body=payload, headers=headers)
        res = conn.getresponse()
        raw = res.read()
        try:
            data = json.loads(raw.decode('utf-8')) if raw else {}
        except Exception:
            data = {'_raw': raw.decode('utf-8', 'replace')}
        if not isinstance(data, dict):
            data = {'_raw': str(data)}
        return res.status, data
    finally:
        conn.close()


def _demux_docker_stream(raw):
    """exec attach 스트림 풀기 — 8바이트 머리말(종류 1바이트·길이 4바이트)
    단위로 잘라 stdout·stderr 내용을 이어 붙인다."""
    out = []
    i = 0
    while i + 8 <= len(raw):
        size = int.from_bytes(raw[i + 4:i + 8], 'big')
        chunk = raw[i + 8:i + 8 + size]
        out.append(chunk.decode('utf-8', 'replace'))
        i += 8 + size
    if i < len(raw):
        out.append(raw[i:].decode('utf-8', 'replace'))
    return ''.join(out)


def docker_ping(sock_path):
    """소켓이 닿는지 — GET /version이 200이면 닿은 것이다."""
    try:
        status, _ = _docker_request(sock_path, 'GET', '/version', timeout=5)
        return status == 200
    except Exception:
        return False


def docker_exec(sock_path, container, cmd, timeout=30):
    """컨테이너 안에서 명령 한 번 실행. (종료 코드, 출력)을 돌려준다.

    cmd는 argv 목록이다. 컨테이너 안에 ps·pgrep이 없어서, 프로세스
    찾기는 python 스크립트로 /proc을 직접 읽는 방식을 쓴다."""
    name = urllib.parse.quote(container, safe='')
    status, data = _docker_request(
        sock_path, 'POST', f'/containers/{name}/exec',
        {'Cmd': cmd, 'AttachStdout': True, 'AttachStderr': True},
        timeout=timeout)
    if status not in (201, 200):
        raise Exception(f"exec 생성 실패 (HTTP {status}): {data}")
    exec_id = data.get('Id')
    if not exec_id:
        raise Exception('exec id를 받지 못했습니다.')
    conn = _UnixHTTPConnection(sock_path, timeout=timeout)
    try:
        conn.request('POST', f'/exec/{exec_id}/start',
                     body=json.dumps({'Detach': False, 'Tty': False}),
                     headers={'Content-Type': 'application/json'})
        res = conn.getresponse()
        out = _demux_docker_stream(res.read())
    finally:
        conn.close()
    status, data = _docker_request(sock_path, 'GET', f'/exec/{exec_id}/json',
                                   timeout=timeout)
    exit_code = (data or {}).get('ExitCode')
    return exit_code, out


# 컨테이너 안에서 도는 정리 스크립트 — uvicorn을 찾아 SIGTERM을 보내고,
# 그 전에 포트 8000을 쥔 고아(uvicorn이 아닌 holder)를 SIGKILL로
# 정리한다. /proc/net/tcp의 :1F40(8000번, LISTEN)과 /proc/*/fd의
# socket inode를 대조한다. 결과는 JSON 한 줄로 찍는다.
_KILL_SCRIPT = r'''
import json, os, signal
found = []
holders = []
try:
    lines = open('/proc/net/tcp').read().splitlines()[1:]
except Exception:
    lines = []
inodes = set()
for line in lines:
    parts = line.split()
    if len(parts) > 9 and parts[1].endswith(':1F40') and parts[3] == '0A':
        inodes.add(parts[9])
for pid in [p for p in os.listdir('/proc') if p.isdigit()]:
    if int(pid) == os.getpid():
        continue
    try:
        with open('/proc/%s/cmdline' % pid, 'rb') as f:
            cmd = f.read().replace(b'\x00', b' ').decode('utf-8', 'replace')
    except Exception:
        continue
    # uvicorn 판정은 argv 토큰으로 한다 — 이 스크립트 자체의 명령줄에도
    # 'uvicorn'·'app.main'·'8000' 글자가 들어 있어, 부분 문자열만 보면
    # 자기 자신을 찾아 신호를 보내는 함정이 된다.
    tokens = cmd.split()
    if (any(t == 'uvicorn' or t.endswith('/uvicorn') for t in tokens)
            and ('app.main' in cmd or '8000' in cmd)):
        found.append(int(pid))
    try:
        fds = os.listdir('/proc/%s/fd' % pid)
    except Exception:
        continue
    for fd in fds:
        try:
            target = os.readlink('/proc/%s/fd/%s' % (pid, fd))
        except Exception:
            continue
        if target.startswith('socket:[') and target[8:-1] in inodes:
            holders.append(int(pid))
            break
orphans = sorted(set(holders) - set(found) - {1})
killed = []
for pid in orphans:
    try:
        os.kill(pid, signal.SIGKILL)
        killed.append(pid)
    except Exception:
        pass
signaled = []
for pid in sorted(set(found)):
    try:
        os.kill(pid, signal.SIGTERM)
        signaled.append(pid)
    except Exception:
        pass
print(json.dumps({'uvicorn': sorted(set(found)), 'port_holders': sorted(set(holders)), 'orphans_killed': killed, 'signaled': signaled}))
'''


def _signal_uvicorn(sock_path, container):
    """uvicorn에 SIGTERM을 보낸다. (신호를 받은 PID 목록, 정리한 고아 목록).

    python3이 없으면 python으로 다시 시도한다."""
    last_err = None
    for interp in ('python3', 'python'):
        try:
            code, out = docker_exec(sock_path, container,
                                    [interp, '-c', _KILL_SCRIPT], timeout=30)
        except Exception as e:
            last_err = e
            continue
        if code == 127 or 'not found' in (out or '').lower():
            last_err = Exception(f'{interp} 실행 실패: {out.strip()[:200]}')
            continue
        try:
            res = json.loads((out or '').strip().splitlines()[-1])
        except Exception:
            raise Exception(f'정리 스크립트 결과를 읽지 못했습니다: {out[:200]}')
        return res.get('signaled') or [], res.get('orphans_killed') or []
    raise Exception(f'컨테이너 안에서 python을 실행하지 못했습니다: {last_err}')


def _wait_health_restarted(timeout_sec=180):
    """재시작이 끝났는지 기다린다.

    먼저 API가 멈추는 것을 확인하고(최대 30초), 그다음 다시
    응답하는 것을 기다린다(나머지 시간). 바로 200이 돌아와도
    옛 워커가 아직 살아 있는 것일 수 있어, 멈춤 확인을 먼저 한다."""
    deadline = time.time() + timeout_sec
    down_deadline = min(time.time() + 30, deadline)
    while time.time() < down_deadline:
        ok, _, _, _ = check_health(timeout=5)
        if not ok:
            break
        time.sleep(2)
    else:
        return False, '신호를 보냈는데 API가 멈추지 않았습니다.'
    while time.time() < deadline:
        ok, _, _, _ = check_health(timeout=5)
        if ok:
            return True, None
        time.sleep(5)
    return False, '재시작 후 health 확인이 안 됩니다.'


# ---------- 재시작 실행 ----------

def _restart_api_inner(mode, reason=''):
    """재시작 본체 — 배경 스레드에서만 부른다. 결과를 상태 키에 남긴다."""
    container = (_get('container', '') or '').strip()
    sock_path = _get('docker_sock', '/var/run/docker.sock') or ''
    tag = f'[{mode}]'
    try:
        if not container:
            raise Exception('shyni 컨테이너 이름이 비어 있습니다. '
                            '설정에서 컨테이너 이름을 적어 주세요.')
        if not sock_path or not os.path.exists(sock_path):
            raise Exception('Docker 소켓이 없습니다. 설정에서 소켓 경로를 '
                            '확인해 주세요.')
        if not docker_ping(sock_path):
            raise Exception('Docker 소켓에 닿지 않습니다.')
        signaled, orphans = _signal_uvicorn(sock_path, container)
        if orphans:
            logger.info(f'[ShyniAPI] {tag} 포트 8000 고아 정리: {orphans}')
        if not signaled:
            raise Exception('API 워커(uvicorn)를 컨테이너 안에서 찾지 '
                            '못했습니다.')
        logger.info(f'[ShyniAPI] {tag} API 워커에 종료 신호를 보냈습니다: '
                    f'{signaled} ({reason})')
        ok, err = _wait_health_restarted()
        if not ok:
            raise Exception(err)
        _set('last_restart_result', '성공')
        logger.info(f'[ShyniAPI] {tag} API 재시작 성공 ({reason})')
        return True, 'API를 다시 시작했습니다.'
    except Exception as e:
        _set('last_restart_result', f'실패: {e}')
        logger.error(f'[ShyniAPI] {tag} API 재시작 실패: {e} ({reason})')
        return False, str(e)


def request_restart(mode, reason=''):
    """재시작을 배경 스레드로 시작한다. 웹 명령·자동 검사에서 쓴다.

    (받은 여부, 메시지)를 돌려준다. 컨테이너 이름·소켓은 스레드를
    띄우기 전에 검사해, 안 되는 경우를 바로 알린다. 이미 진행 중이면
    받지 않는다. 스레드가 끝나면 마지막 재시작 결과가 상태 키에 남는다."""
    global _restart_in_progress
    container = (_get('container', '') or '').strip()
    if not container:
        return False, 'shyni 컨테이너 이름이 비어 있습니다. 설정에서 컨테이너 이름을 적어 주세요.'
    sock_path = _get('docker_sock', '/var/run/docker.sock') or ''
    if not sock_path or not os.path.exists(sock_path):
        return False, ('Docker 소켓이 없습니다. FF 컨테이너에 소켓이 '
                       '마운트돼 있지 않습니다. compose에 '
                       '/var/run/docker.sock:/var/run/docker.sock:ro 한 줄을 '
                       '추가하고 FF 컨테이너를 다시 만들어 주세요.')
    with _restart_lock:
        if _restart_in_progress:
            return False, '이미 API 재시작이 진행 중입니다.'
        _restart_in_progress = True
    _set('last_restart_time', _now_text())
    _set('last_restart_result', '진행 중')
    _set('last_restart_mode', mode)

    def _run():
        try:
            _restart_api_inner(mode, reason)
        except Exception as e:
            logger.error(f'[ShyniAPI] 재시작 스레드 오류: {e}')
        finally:
            global _restart_in_progress
            with _restart_lock:
                _restart_in_progress = False

    threading.Thread(target=_run, daemon=True).start()
    return True, 'API 재시작 신호를 보냈습니다. 현황에서 결과를 확인해 주세요.'


# ---------- 자동 재시작 ----------

def _check_stall_b(now):
    """B: 프로브 큐 정체 — 가장 오래 대기 중인 항목이 기준 시간 이상이고,
    그 사이 완료가 0건이면 (True, 설명), 아니면 (False, '').

    대기 중은 shyni job 상태 accepted·started_at 없음으로, 폴링이
    shyni_phase를 'queued'로 적어 둔 항목으로 본다 (조립 대기는 제외)."""
    hours = _get_int('auto_b_stall_hours', 4)
    try:
        from .model_scan import ModelScanItem
        with F.app.app_context():
            oldest = (F.db.session.query(ModelScanItem)
                      .filter(ModelScanItem.shyni_status == 'RUNNING',
                              ModelScanItem.shyni_phase == 'queued')
                      .order_by(ModelScanItem.process_start_time.asc())
                      .first())
            if oldest is None or oldest.process_start_time is None:
                return False, ''
            age_h = (now - oldest.process_start_time).total_seconds() / 3600.0
            if age_h < max(hours, 1):
                return False, ''
            done = (F.db.session.query(ModelScanItem)
                    .filter(ModelScanItem.shyni_status == 'FINISH',
                            ModelScanItem.process_finish_time
                            >= oldest.process_start_time)
                    .count())
            if done > 0:
                return False, ''
            return True, (f'가장 오래 대기한 항목 {oldest.id}번 '
                          f'{age_h:.1f}시간째, 그 사이 완료 0건')
    except Exception as e:
        logger.warning(f'[ShyniAPI] B 정체 검사 실패: {e}')
        return False, ''


def _count_recent_timeouts(now):
    """D: 최근 1시간 ANALYZE_TIMEOUT 건수."""
    try:
        from .model_scan import ModelScanItem
        with F.app.app_context():
            since = now - timedelta(hours=1)
            return (F.db.session.query(ModelScanItem)
                    .filter(ModelScanItem.shyni_status == 'ANALYZE_TIMEOUT',
                            ModelScanItem.process_finish_time >= since)
                    .count())
    except Exception as e:
        logger.warning(f'[ShyniAPI] D 시간 초과 집계 실패: {e}')
        return 0


def _vfs_refresh_running():
    """VFS 새로고침이 진행 중인지 — 주기·휴지통 진행 목록에
    vfs_job(비동기)이나 vfs_pid(동기)가 있으면 진행 중이다."""
    try:
        from .task_periodic import get_currents
        for cur in get_currents():
            if cur.get('vfs_job') or cur.get('vfs_pid'):
                return True
    except Exception:
        pass
    try:
        from .task_trash import get_trash_currents
        for cur in get_trash_currents():
            if cur.get('vfs_job') or cur.get('vfs_pid'):
                return True
    except Exception:
        pass
    return False


def _guards_pass(now):
    """자동 재시작 가드 — (통과 여부, 막힌 이유)."""
    # 쿨다운: 마지막 재시작(수동·자동 모두) 뒤 설정 분이 지나야 한다.
    last = _get('last_restart_time', '') or ''
    if last:
        try:
            last_dt = datetime.strptime(last, '%Y-%m-%d %H:%M:%S')
            cd = max(_get_int('auto_cooldown_min', 60), 1)
            if (now - last_dt).total_seconds() < cd * 60:
                return False, f'쿨다운 중입니다 (마지막 재시작 {last}).'
        except Exception:
            pass
    # 하루 상한 — 날짜가 바뀌면 오늘 횟수를 0으로 되돌린다.
    today = now.strftime('%Y-%m-%d')
    if _get('auto_count_day', '') != today:
        _set('auto_count_day', today)
        _set('auto_count', '0')
        count = 0
    else:
        count = _get_int('auto_count', 0)
    if count >= max(_get_int('auto_daily_max', 2), 1):
        return False, f'하루 상한에 닿았습니다 (오늘 {count}회).'
    # 주기 스캔 실행 중이면 발동하지 않는다.
    try:
        from .task_periodic import get_currents
        if get_currents():
            return False, '주기적 스캔이 실행 중입니다.'
    except Exception as e:
        logger.warning(f'[ShyniAPI] 주기 스캔 진행 확인 실패: {e}')
    # VFS 새로고침 진행 중이면 발동하지 않는다.
    if _vfs_refresh_running():
        return False, 'VFS 새로고침이 진행 중입니다.'
    return True, ''


def check_auto_restart():
    """자동 재시작 검사 한 번 — 확인 주기(confirm_cycle)에서 부른다.

    예외를 밖으로 내지 않는다. health 조회는 자동 검사만 연속 실패
    횟수에 셈한다 (수동 새로고침은 셈하지 않는다)."""
    try:
        if not _get_bool('auto_restart_use'):
            return
        now = datetime.now()
        ok, _, _, _ = check_health(timeout=5)
        if ok:
            _set('health_fail_count', '0')
            _set('health_last_ok', _now_text(now))
            fail_count = 0
        else:
            fail_count = _get_int('health_fail_count', 0) + 1
            _set('health_fail_count', str(fail_count))
        reasons = []
        a_need = max(_get_int('auto_a_fail_count', 5), 1)
        if fail_count >= a_need:
            reasons.append(f'API 응답 없음(연속 실패 {fail_count}회)')
        b, b_detail = _check_stall_b(now)
        if b:
            reasons.append(f'프로브 큐 정체({b_detail})')
        d_count = _count_recent_timeouts(now)
        d_need = max(_get_int('auto_d_timeout_per_hour', 3), 1)
        d = d_count >= d_need
        if d and (fail_count >= a_need or b):
            reasons.append(f'분석 시간 초과 급증(1시간 {d_count}건)')
        if not reasons:
            return
        # D만으로는 발동하지 않는다 — reasons에 A나 B가 없으면 여기까지
        # 오지 않는다 (D는 A·B와 함께일 때만 reasons에 더한다).
        ok_guard, why = _guards_pass(now)
        if not ok_guard:
            logger.info(f'[ShyniAPI] 자동 재시작 방아쇠({"; ".join(reasons)}) — '
                        f'발동하지 않음: {why}')
            return
        today = now.strftime('%Y-%m-%d')
        if _get('auto_count_day', '') != today:
            _set('auto_count_day', today)
            count = 0
        else:
            count = _get_int('auto_count', 0)
        _set('auto_count', str(count + 1))
        logger.warning(f"[ShyniAPI] 자동 재시작 발동: {'; '.join(reasons)}")
        accepted, msg = request_restart('auto', '; '.join(reasons))
        if not accepted:
            logger.warning(f'[ShyniAPI] 자동 재시작 시작 실패: {msg}')
    except Exception as e:
        logger.error(f'[ShyniAPI] 자동 재시작 검사 실패: {e}')
