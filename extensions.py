import os
import json
import time
import base64
import shutil
import signal
import subprocess
import urllib
import pathlib
import sqlite3
import datetime
import functools
import traceback

from typing import Any, Optional, Union, Callable
from threading import Thread

import flask
import requests
from sqlalchemy.orm import object_session

from support import SupportSubprocess
from support import AlchemyEncoder
from plugin.create_plugin import PluginBase
from plugin.logic_module_base import PluginModuleBase, PluginPageBase

from .setup import F, P
from .setting_io import get_int_direct, get_list_direct


# rclone rc async job 대기 기한 (초). 대시보드·휴지통의 스캔 대기 기한(6시간)과
# 맞춘다. 이 시간을 넘기면 실패로 빠져나와 호출자가 빈 결과를 받는다.
RC_ASYNC_JOB_TIMEOUT_SEC = 6 * 3600




def get_rc_servers() -> list[dict]:
    '''
    로컬경로|리모트경로|ADDR#VFS|USER|PASS
    '''
    servers = []
    for user_rule in get_list_direct('scan_vfs_change_rule', comment=None):
        tmps = user_rule.split('|')
        if len(tmps) < 3:
            P.logger.warning(f'vfs/refresh 규칙을 확인하세요: {user_rule}')
            continue
        addr, _, vfs = tmps[2].partition('#')
        if vfs and ':' not in vfs:
            vfs = vfs if vfs.endswith(':') else f'{vfs}:'
        auth, _, addr = addr.rpartition('@')
        username, _, password = auth.partition(':')
        servers.append({
            'local': pathlib.Path(tmps[0]).as_posix(),
            'remote': pathlib.Path(tmps[1]).as_posix() if tmps[1] else '',
            'address': addr,
            'user': tmps[3] if len(tmps) > 4 else username,
            'pass': tmps[4] if len(tmps) > 4 else password,
            'vfs': vfs,
        })
    return servers




def rc_command(function: Callable) -> Callable:
    @functools.wraps(function)
    def wrapper(*args: tuple, **kwds: dict) -> dict:
        data = function(*args, **kwds)
        command = '/'.join(function.__name__.split('__'))
        server = data.get('server')
        rclone = F.PluginManager.get_plugin_instance('rclone')
        cmd = [
            rclone.ModelSetting.get('rclone_path'),
            '--timeout=0',
            'rc',
            command,
            f'--url={server["address"]}'
        ]
        if server['user']:
            cmd.extend([f"--user={server['user']}", f"--pass={server['pass']}"])
        if data.get('args'):
            cmd.extend(data.get('args'))
        if data.get('async'):
            cmd.append('_async=true')
        #P.logger.debug(f'RC command: {cmd}')
        # rclone rc 자체는 --timeout=0(무제한)이라, RC 서버가 응답하지 않으면
        # 동기 호출이 영원히 멈출 수 있다 — 실행 쪽에 상한을 둔다.
        # 상한은 스캔 설정의 VFS 새로고침 제한 시간(base_timeout_vfs_rc, 기본 600초).
        # 시간 초과 시 결과는 빈 dict로 처리돼 다음 주기에 다시 시도한다.
        rc_timeout = 600
        try:
            _v = get_int_direct('base_timeout_vfs_rc')
            if _v and _v > 0:
                rc_timeout = _v
        except Exception:
            pass
        result = SupportSubprocess.execute_command_return(cmd, timeout=rc_timeout)
        try:
            '''
            {'error': '', ...}
            {'result': {'/path/to': 'Invalid...'}}
            {'result': {'/path/to': 'OK'}}
            {'forgotten': ['/path/to']}
            {'jobid': 12345}
            '''
            rc_result = json.loads(result['log'])
            if data.get('async'):
                job_id = rc_result["jobid"]
                job_status = job__status(server, int(job_id))
                P.logger.debug(f"RC job status: {job_status}")
                counter = 1
                deadline = time.time() + RC_ASYNC_JOB_TIMEOUT_SEC
                while not job_status['finished']:
                    # --rc-job-expire-duration=60s --rc-job-expire-interval=10s
                    # 작업 상태 확인: 10~60초
                    time.sleep(min(counter**2, 30))
                    job_status = job__status(server, int(job_id))
                    counter = counter + 1
                    P.logger.debug(f'Waiting for the RC job: {job_id}')
                    if time.time() > deadline:
                        raise Exception(f'RC async job 대기 시간 초과 '
                                        f'({RC_ASYNC_JOB_TIMEOUT_SEC // 3600}시간): '
                                        f'jobid={job_id}')
                P.logger.debug(f"RC job status: {job_status}")
                if job_status.get('error'):
                    P.logger.error(job_status)
                    raise Exception(job_status.get('error'))
                return job_status.get('output')
            else:
                if rc_result.get('error'):
                    P.logger.error(rc_result)
                    raise Exception(rc_result.get('error'))
                #P.logger.debug(f'RC result: {rc_result}')
                return rc_result
        except Exception:
            P.logger.error(traceback.format_exc())
            P.logger.error(f'result={result}')
            P.logger.error(f'cmd={cmd}')
            if (rclone_path := shutil.which(rclone.ModelSetting.get("rclone_path"))) is None:
                P.logger.error(f'rclone을 찾을 수 없습니다: {rclone_path=}')
            else:
                P.logger.error(f'{rclone_path=}')
            return {}
    return wrapper


@rc_command
def job__status(server: dict, job_id: int) -> dict:
    return {
        'server': server,
        'args': [f"jobid={job_id}"],
    }


@rc_command
def vfs__refresh(server: dict, remote_path: str = None, recursive: bool = False, async_: bool = False) -> dict:
    data = {
        'server': server,
        'async': async_,
        'args': ['--fast-list'],
    }
    if remote_path:
        data['args'].append(f'dir={remote_path}')
    if recursive:
        data['args'].append('recursive=true')
    if server['vfs']:
        data['args'].append(f'fs={server["vfs"]}')
    return data


@rc_command
def vfs__forget(server: dict, remote_path: str, is_file: bool = False) -> dict:
    data = {
        'server': server,
        'args': [f'file={remote_path}'] if is_file else [f'dir={remote_path}'],
    }
    if server['vfs']:
        data['args'].append(f'fs={server["vfs"]}')
    return data


def _rc_cli_base(server: dict) -> list:
    """rclone rc CLI 공통 앞부분 — 실행 파일·--timeout=0·rc·--url·인증."""
    rclone = F.PluginManager.get_plugin_instance('rclone')
    cmd = [
        rclone.ModelSetting.get('rclone_path'),
        '--timeout=0',
        'rc',
    ]
    cmd.append(f'--url={server["address"]}')
    if server.get('user'):
        cmd.extend([f"--user={server['user']}", f"--pass={server['pass']}"])
    return cmd


def rc_call(server: dict, command: str, args: list = None,
            async_: bool = False, timeout: int = 60) -> Optional[dict]:
    """rclone rc CLI 1회 호출 — 응답 dict를 돌려준다.
    응답의 error 키는 그대로 담아 돌려주므로, 호출자가 'job not found'
    같은 서버 쪽 오류와 전송 실패를 구분할 수 있다. 실행 자체가
    실패하거나(타임아웃·실행 오류) 응답을 읽을 수 없으면 None.
    명령 이름은 'job/status'처럼 슬래시 형태 그대로 쓴다."""
    try:
        cmd = _rc_cli_base(server)
        cmd.insert(3, command)
        if args:
            cmd.extend(args)
        if async_:
            cmd.append('_async=true')
        proc = subprocess.run(cmd, capture_output=True, text=True,
                              timeout=timeout)
        for text in (proc.stdout, proc.stderr):
            if text and text.strip():
                try:
                    ret = json.loads(text)
                except Exception:
                    continue
                if isinstance(ret, dict):
                    return ret
        P.logger.warning(f'[RC] {command} 응답을 읽을 수 없습니다: '
                         f'{(proc.stdout or proc.stderr or "")[:200]}')
        return None
    except Exception as e:
        P.logger.warning(f'[RC] {command} 호출 실패: {type(e).__name__}: {e}')
        return None


def rc_server_by_addr(addr: str) -> Optional[dict]:
    """규칙에서 뽑은 RC 주소와 같은 서버 정보를 돌려준다 (없으면 None)."""
    for server in get_rc_servers():
        if server.get('address') == addr:
            return server
    return None


def rc_job_status(server: dict, job_id: int):
    """rclone job 1회 조회 (CLI) — 결과 dict / 'not_found' / None(조회 실패).
    조회 실패 원인은 로그에 남긴다."""
    ret = rc_call(server, 'job/status', [f'jobid={job_id}'], timeout=60)
    if ret is None:
        return None
    if ret.get('error'):
        if 'not found' in str(ret['error']):
            return 'not_found'
        P.logger.warning(f'[RC] job/status 오류 (job {job_id}): {ret["error"]}')
        return None
    return ret


def rc_job_stop(server: dict, job_id: int) -> bool:
    """rclone job 중단 요청 (CLI) — 요청이 받아들여지면 True."""
    ret = rc_call(server, 'job/stop', [f'jobid={job_id}'], timeout=60)
    return isinstance(ret, dict) and not ret.get('error')


def _refresh_args(server: dict, remote_path: str) -> list:
    args = [f'dir={remote_path}', 'recursive=true']
    if server.get('vfs'):
        args.append(f'fs={server["vfs"]}')
    return args


def vfs_refresh_async_start(server: dict, remote_path: str) -> Optional[int]:
    """비동기 VFS 새로고침을 걸고 rclone job id를 돌려준다. 실패하면 None."""
    ret = rc_call(server, 'vfs/refresh', _refresh_args(server, remote_path),
                  async_=True, timeout=120)
    if isinstance(ret, dict):
        if ret.get('jobid') is not None:
            try:
                return int(ret['jobid'])
            except Exception:
                return None
        if ret.get('error'):
            P.logger.error(f'[RC] vfs/refresh 시작 실패: {ret["error"]}')
    return None


def vfs_refresh_sync_spawn(server: dict, remote_path: str):
    """동기 VFS 새로고침 프로세스를 띄우고 Popen을 돌려준다. 실패하면 None.
    새로고침이 끝날 때까지 이 프로세스가 살아 있다 — 기다리는 쪽이
    poll()로 확인하고, 취소하면 sync_pid_kill로 멈춘다."""
    try:
        cmd = _rc_cli_base(server)
        cmd.insert(3, 'vfs/refresh')
        cmd.extend(_refresh_args(server, remote_path))
        return subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL)
    except Exception as e:
        P.logger.error(f'[RC] 동기 vfs/refresh 시작 실패: {type(e).__name__}: {e}')
        return None


def sync_pid_state(pid, remote_path: str = None) -> str:
    """동기 새로고침 프로세스의 생존 상태 — 'running' | 'gone'.
    PID가 재사용된 경우를 걸러내기 위해 명령줄에 vfs/refresh와
    대상 경로가 들어 있는지도 함께 본다."""
    if not pid:
        return 'gone'
    try:
        with open(f'/proc/{int(pid)}/cmdline', 'rb') as f:
            cmdline = f.read().replace(b'\0', b' ').decode('utf-8', 'ignore')
    except Exception:
        return 'gone'
    if 'vfs/refresh' not in cmdline:
        return 'gone'
    if remote_path and f'dir={remote_path}' not in cmdline:
        return 'gone'
    return 'running'


def sync_pid_kill(pid) -> None:
    """동기 새로고침 프로세스를 멈춘다 — SIGTERM 후에도 살아 있으면 SIGKILL."""
    if not pid:
        return
    try:
        os.kill(int(pid), signal.SIGTERM)
    except Exception:
        return
    for _ in range(10):
        time.sleep(0.5)
        if sync_pid_state(pid) == 'gone':
            return
    try:
        os.kill(int(pid), signal.SIGKILL)
    except Exception:
        pass


def with_servers(function: Callable) -> Callable:
    @functools.wraps(function)
    def wrapper(target: str, *args: tuple, **kwds: dict) -> dict:
        if not kwds.get('server'):
            target_path = pathlib.Path(pathlib.Path(target).as_posix())
            for server in get_rc_servers():
                local_path = pathlib.Path(pathlib.Path(server['local']).as_posix())
                if target_path.is_relative_to(local_path):
                    kwds['server'] = server
                    return function(target, *args, **kwds)
            raise Exception(f'대상에 적합한 RC 서버를 찾을 수 없습니다: {target}')
        return function(target, *args, **kwds)
    return wrapper


@with_servers
def vfs_forget(target: str, server: dict = None) -> None:
    is_file = pathlib.Path(target).is_file()
    remote_path = update_path(target, {server['local']: server['remote']})
    P.logger.info(vfs__forget(server, remote_path, is_file))


@with_servers
def vfs_refresh_fire(target: str, server: dict = None) -> Optional[int]:
    """수신 스캔용 VFS 새로고침 — 걸기만 하고 기다리지 않는다 (2026-12-01).

    vfs_refresh()와 달리 부모 경로를 하나씩 동기 새로고침하지도, 대상
    job의 완료를 폴링하지도 않는다. rclone job id만 받고 바로 돌아오며,
    파일이 마운트에 보일 때까지의 대기는 shyni의 wait가 맡는다.
    파일 대상이면 부모 폴더를 새로고침한다. 실패하면 None."""
    path = pathlib.Path(target)
    if path.is_file():
        path = path.parent
    remote_path = update_path(path.as_posix(),
                              {server['local']: server['remote']})
    return vfs_refresh_async_start(server, remote_path)


@with_servers
def vfs_refresh(target: str, recursive: bool = False, async_: bool = False, server: dict = None) -> dict:
    remote_path = pathlib.Path(update_path(target, {server['local']: server['remote']}))
    for parent in remote_path.parents:
        if parent == parent.parent:
            result = vfs__refresh(server) or {}
        else:
            result = vfs__refresh(server, parent.as_posix()) or {}
        P.logger.info(f'RC result: {result}')
        if ((result.get('result') or {}).get(parent.as_posix()) or '').lower() == 'ok':
            break
        if (result.get('result') or {}).get('error'):
            return result
    else:
        P.logger.warning(f'It has hit the root path: "{remote_path.as_posix()}"')
    if not pathlib.Path(target).is_file():
        result = vfs__refresh(server, remote_path.as_posix(), recursive, async_)
        P.logger.info(f'RC result: {result}')
    return result


def update_path(target: str, mappings: dict) -> str:
    target = pathlib.Path(target).as_posix()
    for k, v in mappings.items():
        target = target.replace(k, v)
    if not target:
        target = '/'
    return target










































def get_readable_time(_time: float) -> str:
    return datetime.datetime.fromtimestamp(_time, datetime.timezone.utc).strftime('%b %d %H:%M')


def get_dir(target_path: str) -> list[dict[str, str]]:
    target_path = pathlib.Path(target_path)
    with os.scandir(target_path) as scandirs:
        target_list = []
        for entry in scandirs:
            try:
                target_list.append(pack_dir(entry))
            except Exception as e:
                P.logger.warning(e)
        target_list = sorted(target_list, key=lambda entry: (entry.get('is_file'), entry.get('name')))
        parent_pack = pack_dir(target_path.parent)
        parent_pack['name'] = '..'
        target_list.insert(0, parent_pack)
        return target_list


def pack_dir(entry: os.DirEntry | pathlib.Path) -> dict:
    stats: os.stat_result = entry.stat(follow_symlinks=True)
    return {
        'name': entry.name,
        'path': pathlib.Path(entry.path).as_posix() if isinstance(entry, os.DirEntry) else str(pathlib.Path(entry).as_posix()),
        'is_file': entry.is_file(),
        'size': format_file_size(stats.st_size),
        'ctime': get_readable_time(stats.st_ctime),
        'mtime': get_readable_time(stats.st_mtime),
    }


def format_file_size(size: int, decimals: int = 1, binary_system: bool = True) -> str:
    units = ['B', 'K', 'M', 'G', 'T', 'P', 'E', 'Z']
    largest_unit = 'Y'
    if binary_system:
        step = 1024
    else:
        step = 1000
    for unit in units:
        if size < step:
            return f'{size:.{decimals}f}{unit}'
        size /= step
    return f'{size:.{decimals}f}{largest_unit}'


def default_route_socketio_page(page):
    module = page.parent
    page.socketio_list = page.socketio_list or []

    @F.socketio.on('connect', namespace=f'/{P.package_name}/{module.name}/{page.name}')
    @F.login_required
    def connect():
        P.logger.debug(f'socket_connect : {P.package_name}/{module.name}/{page.name}')
        page.socketio_list.append(flask.request.sid)
        socketio_callback('start', '')
        page.socketio_connect()

    @F.socketio.on('disconnect', namespace=f'/{P.package_name}/{module.name}/{page.name}')
    def disconnect():
        P.logger.debug(f'socket_disconnect : {P.package_name}/{module.name}/{page.name}')
        page.socketio_list.remove(flask.request.sid)
        page.socketio_disconnect()

    def socketio_callback(cmd, data, encoding=True):
        if page.socketio_list:
            if encoding:
                data = json.dumps(data, cls=AlchemyEncoder)
                data = json.loads(data)
            F.socketio.emit(cmd, data, namespace=f'/{P.package_name}/{module.name}/{page.name}')

    page.socketio_callback = socketio_callback


def celery_is_available() -> bool:
    try:
        return True if F.celery.control.inspect().stats() else False
    except Exception:
        return False


def start_task(task: dict) -> tuple[bool, str]:
    '''
    task: dict
        command: str  (refresh_scan | refresh | scan | forget)
        path: str
        recursive: bool
        async: bool
    '''
    try:
        match task['command']:
            case 'refresh_scan':
                vfs_refresh(task['path'], task['recursive'], task['async'])
                from .model_scan import ModelScanItem
                ModelScanItem(task['path'], mode='ADD').save()
            case 'refresh':
                vfs_refresh(task['path'], task['recursive'], task['async'])
            case 'scan':
                from .model_scan import ModelScanItem
                ModelScanItem(task['path'], mode='ADD').save()
            case 'forget':
                vfs_forget(task['path'])
        msg = f'작업이 끝났습니다: command={task["command"]} path={task["path"]}'
        P.logger.info(msg)
        return True, msg
    except Exception as e:
        P.logger.error(traceback.format_exc())
        return False, f'작업 도중에 오류가 발생했습니다: {repr(e)}'







class ThreadHasReturn(Thread):

    def __init__(self, group=None, target: Callable = None, name: str = None, args: tuple | list = (),
                 kwargs: dict = None, daemon: bool = None, callback: Callable = None) -> None:
        Thread.__init__(self, group, target, name, args, kwargs, daemon=daemon)
        self._return = None
        self.callback = callback

    def run(self) -> None:
        if self._target:
            self._return = self._target(*self._args, **self._kwargs)
        if self.callback:
            self.callback(self.get_return())

    def join(self, *args) -> dict:
        Thread.join(self, *args)
        return self.get_return()

    def get_return(self) -> dict:
        return self._return


class Base:

    _DB_VERSIONS = ['1']

    def __init__(self, *args, **kwds) -> None:
        super().__init__(*args, **kwds)

    def set_recent_menu(self, req: flask.Request) -> None:
        current_menu = '|'.join(req.path[1:].split('/')[1:])
        if not current_menu == P.ModelSetting.get('recent_menu_plugin'):
            P.ModelSetting.set('recent_menu_plugin', current_menu)

    def get_template_args(self) -> dict:
        args = {
            'package_name': P.package_name,
            'module_name': self.name if isinstance(self, PluginModuleBase) else self.parent.name,
            'page_name': self.name if isinstance(self, PluginPageBase) else None,
        }
        for conf in self.db_default.keys():
            args[conf] = P.ModelSetting.get(conf)
        return args

    def prerender(self, sub: str, req: flask.Request) -> None:
        self.set_recent_menu(req)

    def run_async(self, func: Callable, args: tuple = (), kwargs: dict = {}, **opts) -> None:
        if celery_is_available():
            P.logger.debug(f'Run by celery: {func.__name__}()')
            result = func.apply_async(args=args, kwargs=kwargs, **opts)
            Thread(target=result.get, kwargs={'on_message': self.socketio_emit_by_celery, 'propagate': False}, daemon=True).start()
        else:
            P.logger.debug(f'Run by Thread: {func.__name__}()')
            th = ThreadHasReturn(target=func, args=args, kwargs=kwargs, daemon=True, callback=self.socketio_emit)
            th.start()

    def process_command(self, command: str, arg1: str, arg2: str, arg3: str, request: flask.Request) -> flask.Response:
        '''override'''
        try:
            data = getattr(self, f'command_{command}', self.command_default)(self.parse_command(request))
        except Exception as e:
            P.logger.error(traceback.format_exc())
            data = self.returns('warning', str(e))
        finally:
            return flask.jsonify(data)

    def parse_command(self, request: flask.Request) -> dict[str, Any]:
        query = urllib.parse.parse_qs(request.form.get('arg1') or '', keep_blank_values=True)
        return {
            'command': request.form.get('command'),
            'query': query,
        }

    def command_default(self, request: flask.Request) -> dict:
        data = self.returns('danger', title='SHYNI MATE')
        data['msg'] = '아직 구현되지 않았습니다.'
        return data

    def returns(self, success: str, msg: str = None, title: str = None, modal: str = None, json: dict = None, reload: bool = False, data: dict = None) -> dict:
        return {'ret': success, 'msg': msg, 'title': title, 'modal': modal, 'json': json, 'reload': reload, 'data': data}

    def _migration(self, version_key: str, table: str, migrate_func: Callable) -> None:
        version = P.ModelSetting.get(version_key) or self._DB_VERSIONS[0]
        P.logger.debug(f'{table} 현재 DB 버전: {version}')
        migrated = False
        with F.app.app_context():
            db_file = F.app.config['SQLALCHEMY_BINDS'][P.package_name].replace('sqlite:///', '').split('?')[0]
            try:
                with sqlite3.connect(db_file) as conn:
                    conn.row_factory = sqlite3.Row
                    cs = conn.cursor()
                    # DB 볼륨 정리
                    cs.execute('VACUUM;')
                    for ver in self._DB_VERSIONS[(self._DB_VERSIONS.index(version)):]:
                        migrate_func(ver, table, cs)
                        version = ver
                    F.db.session.flush()
                P.logger.debug(f'{table} 최종 DB 버전: {version}')
                migrated = True
            except Exception:
                P.logger.error(traceback.format_exc())
                P.logger.error('마이그레이션 실패')
        # 저장은 컨텍스트 밖에서 — ModelSetting.set도 새 컨텍스트를
        # 만들어서, 안에서 부르면 중첩돼 연결 풀을 압박한다 (0.9.11)
        if migrated:
            P.ModelSetting.set(version_key, version)

    def socketio_emit(self, result: tuple[bool, str]) -> None:
        raise Exception('이 메소드를 구현하세요.')

    def socketio_emit_by_celery(self, result: dict) -> None:
        raise Exception('이 메소드를 구현하세요.')




class ExtPageBase(Base, PluginPageBase):

    def __init__(self, plugin: PluginBase, parent: PluginModuleBase, name: str = None, scheduler_desc: str = None) -> None:
        super().__init__(plugin, parent, name, scheduler_desc)
        default_route_socketio_page(self)
        self.db_default = {}

    def process_menu(self, req: flask.Request) -> flask.Response:
        '''override'''
        self.prerender(self.name, req)
        try:
            return flask.render_template(f'{P.package_name}_{self.parent.name}_{self.name}.html', args=self.get_template_args())
        except Exception:
            P.logger.error(traceback.format_exc())
            return flask.render_template('sample.html', title=f"process_menu() - {P.package_name}/{self.parent.name}/{self.name}")

    def socketio_connect(self) -> None:
        pass

    def socketio_disconnect(self) -> None:
        pass

    def socketio_emit(self, result: tuple[bool, str]) -> None:
        '''override'''
        # {P.package_name}/{module.name}/{page.name}
        F.socketio.emit('result', {'status': 'success' if result[0] else 'warning', 'result': result[1]}, namespace=f'/{P.package_name}/{self.parent.name}/{self.name}')

    def socketio_emit_by_celery(self, result: dict) -> None:
        '''override'''
        # celery status: SUCCESS, STARTED, REVOKED, RETRY, RECEIVED, PENDING, FAILURE
        #{'status': 'SUCCESS', 'result': (True, '작업을 완료했습니다.'), 'traceback': None, 'children': [(('cf6280f8-917e-4a21-b89e-cf890a4c991c', None), None)], 'date_done': '2024-08-13T08:42:04.600936', 'task_id': '492119df-94e7-4aae-9e4a-ab6b3e080b1c'}
        self.socketio_emit(result['result'])


class BrowserPage(ExtPageBase):

    def __init__(self, plugin: PluginBase, parent: PluginModuleBase) -> None:
        super().__init__(plugin, parent, name='browser')
        default_route_socketio_page(self)
        self.db_default = {
            'scan_browser_working_directory': '/',
        }

    def command_default(self, commands: dict[str, Any]) -> tuple[bool, str]:
        '''override'''
        if commands['command'] in ['refresh_scan', 'refresh', 'scan', 'forget']:
            task = {
                'command': commands['command'],
                'path': commands['query'].get('path')[0],
            }
            if 'refresh' in commands['command']:
                task['recursive'] = commands['query'].get('recursive')[0].lower() == 'true'
                task['async'] = commands['query'].get('async')[0].lower() == 'true'
            self.run_async(start_task, (task,))
            return self.returns('success', '실행했습니다.')
        else:
            data = self.returns('danger', title='Browser')
            data['msg'] = '아직 구현되지 않았습니다.'
            return data

    def command_list(self, commands: dict[str, Any]) -> dict:
        path = commands['query'].get('path', ['/'])[0]
        try:
            dir_list = json.dumps(get_dir(path))
        except Exception as e:
            P.logger.error(traceback.format_exc())
            return self.returns('warning', str(e))
        P.ModelSetting.set('scan_browser_working_directory', path)
        if dir_list:
            return self.returns('success', data=dir_list)
        else:
            return self.returns('warning', '폴더 목록을 생성할 수 없습니다.')




def save_with_retry(item, attempts=6):
    """ModelBase.save()와 같은 의미로 저장하되, SQLite 'database is locked'면
    롤백 후 간격을 두고 재시도한다.

    프레임워크 기본 save()는 예외를 로그만 남기고 삼켜서, 등록이 몰리는 순간
    잠금에 걸린 항목이 조용히 사라진 일이 있었다 (2026-11-10 FP 등록 5건 유실).
    성공하면 item, 끝내 실패하면 기존처럼 오류 로그를 남기고 None을 돌려준다.

    다른 앱 컨텍스트의 세션에 붙은 항목은 add()가 충돌하므로 merge()로
    상태를 현재 세션에 합친다 — Flask-SQLAlchemy 3.x는 세션을 앱 컨텍스트
    단위로 나눈다. z34(2026-11-12) 이후 poll_running이 finalize를 그 자리에서
    부르면서 이 경우가 생겼다 ("already attached to session" 오류).
    새로 만드는 항목(세션 없음)은 기존대로 add()를 써야 id가 채워진다 —
    merge()는 원본에 id를 채우지 않아 뒤의 저장이 중복 행을 만든다."""
    # 실패한 commit 뒤에는 인스턴스 속성이 만료돼 있어 item.id를 그냥 읽으면
    # DetachedInstanceError가 난다 — dict에서 직접 읽어 그 함정을 피한다.
    item_id = item.__dict__.get('id')
    delays = (1, 2, 3, 5, 8)
    last_exc = None
    last_tb = None
    for attempt in range(attempts):
        try:
            with F.app.app_context():
                try:
                    attached = object_session(item)
                    if attached is not None and attached is not F.db.session:
                        F.db.session.merge(item)
                    else:
                        F.db.session.add(item)
                    F.db.session.commit()
                    return item
                except Exception:
                    try:
                        F.db.session.rollback()
                    except Exception:
                        pass
                    raise
        except Exception as e:
            last_exc = e
            last_tb = traceback.format_exc()
            if 'database is locked' not in str(e) or attempt >= attempts - 1:
                break
            delay = delays[min(attempt, len(delays) - 1)]
            P.logger.info(f'[DB] 잠금으로 저장 재시도 ({attempt + 1}/{attempts - 1}): '
                        f'{type(item).__name__} id={item_id} — {delay}초 후')
            time.sleep(delay)
    P.logger.error(f'Exception:{last_exc}')
    if last_tb:
        P.logger.error(last_tb)
    return None


_WAL_LISTENER_DONE = False


def ensure_wal():
    """mate DB를 WAL 모드로 바꾼다 — 플러그인 로드 때 한 번.

    기본 저널 모드(rollback)에서는 쓰기 트랜잭션이 DB 전체를 독점
    잠금이라, 스캔·휴지통 스캔이 몰리는 동안 웹의 설정 읽기(SELECT)까지
    'database is locked'로 실패하고 페이지가 버벅거린다 (2026-11-15
    다른 서버에서 webhook_use 읽기 실패·웹 지연 실측). WAL에서는 읽기가
    쓰기를 기다리지 않아 이 문제가 사라진다.
    journal_mode는 DB 파일에 영구 저장되므로 한 번 바꾸면 유지된다.
    busy_timeout·synchronous는 연결마다 설정해야 해서 connect 리스너로
    건다. journal_mode 전환은 트랜잭션 안에서는 안 되므로 원시 연결로
    실행한다. 실패해도 플러그인 로드를 막지 않는다.
    """
    global _WAL_LISTENER_DONE
    try:
        from sqlalchemy import event
        with F.app.app_context():
            engine = (F.db.engines[P.package_name]
                      if hasattr(F.db, 'engines')
                      else F.db.get_engine(F.app, bind=P.package_name))
            if not _WAL_LISTENER_DONE:
                def _set_pragmas(dbapi_conn, _rec):
                    cur = dbapi_conn.cursor()
                    try:
                        cur.execute('PRAGMA busy_timeout=30000')
                        cur.execute('PRAGMA synchronous=NORMAL')
                    finally:
                        cur.close()
                event.listen(engine, 'connect', _set_pragmas)
                _WAL_LISTENER_DONE = True
            raw = engine.raw_connection()
            try:
                cur = raw.cursor()
                try:
                    cur.execute('PRAGMA journal_mode=WAL')
                    mode = cur.fetchone()[0]
                finally:
                    cur.close()
                raw.commit()
            finally:
                raw.close()
            P.logger.info(f'[Base] mate DB 저널 모드: {mode}')
    except Exception as e:
        P.logger.warning(f'[Base] WAL 모드 설정 실패 (무시): {e}')
