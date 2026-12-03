# -*- coding: utf-8 -*-
"""휴지통 조회 계산을 Celery 워커가 전담한다.

조회 한 번에 릴레이 DB에서 파일 전체와 항목 계층을 읽어 작품 단위로 묶는
계산이 수 초에서 수십 초까지 걸려, 웹 프로세스에서 직접 하면 화면이 멈춘
느낌을 준다. 현황 통계(task_status)와 같은 방식이다: 웹은 ModelSetting에
'조회 요청'만 남기고 진행률을 폴링하고, 워커가 계산해 캐시에 저장하면
웹은 캐시를 검색·정렬·페이지 단위로 잘라 돌려준다.

상태 공유 키:
- trash_view_state : {'lib', 'busy', 'progress', 'requested_at', 'started_at',
                      'finished_at', 'error', 'cancel', 'cancelled'}
  (cancel: 조회 중 취소 요청, cancelled: 취소로 끝난 계산)
- trash_view_cache : {'libs': {라이브러리키: {'at', 'data'}}} — 라이브러리별
  캐시를 전부 보관한다 (캐시 1개는 수 KB 수준이라 전부 둬도 부담이 없고,
  그래야 어느 라이브러리를 골라도 캐시로 바로 보여 줄 수 있다).
"""
import json
import time
from datetime import datetime

from .setup import *
from . import db_support

logger = P.logger
from .setting_io import get_direct

STATE_KEY = 'trash_view_state'
BULK_KEY = 'trash_bulk_state'
CACHE_KEY = 'trash_view_cache'
REQUEST_EXPIRE = 15 * 60
# 계산 중(busy)인 채로 이 시간이 지나면 중단된 것으로 본다 — 계산 도중
# ff가 재시작되면 busy가 남아 이후 조회가 전부 막히는 것을 막는다.
BUSY_EXPIRE = 10 * 60


_state_memo = {}
_state_memo_at = 0.0


def read_state():
    # 짧은 메모 (2026-12-02 풀 고갈 대책) — 실행 중 잦은 상태 확인이
    # 매번 연결 풀을 거치지 않게 한다. 감시 주기(10초)보다 짧게 잡아,
    # 웹이 남긴 실행 요청은 다음 주기 확인 때 반드시 새로 읽는다.
    global _state_memo, _state_memo_at
    if _state_memo and time.time() - _state_memo_at < 2.0:
        return dict(_state_memo)
    try:
        raw = get_direct(STATE_KEY)
        if raw:
            state = json.loads(raw)
            if isinstance(state, dict):
                _state_memo = state
                _state_memo_at = time.time()
                return dict(state)
    except Exception:
        pass
    return dict(_state_memo)


def write_state(**kwargs):
    global _state_memo, _state_memo_at
    state = dict(_state_memo) if _state_memo else read_state()
    state.update(kwargs)
    try:
        P.ModelSetting.set(STATE_KEY, json.dumps(state))
        _state_memo = state
        _state_memo_at = time.time()
    except Exception as e:
        logger.warning(f'[Trash] 조회 상태 저장 실패: {e}')
    return state


def read_cache():
    try:
        raw = get_direct(CACHE_KEY)
        if raw:
            cache = json.loads(raw)
            if isinstance(cache, dict):
                return cache
    except Exception:
        pass
    return None





def _cache_libs():
    """캐시를 {라이브러리키: {'at', 'data'}} 형태로 정규화해 돌려준다.

    구 형식({'lib', 'at', 'data'})도 읽어 새 형식으로 취급한다.
    """
    cache = read_cache() or {}
    libs = cache.get('libs')
    if isinstance(libs, dict):
        return libs
    if cache.get('lib') is not None and isinstance(cache.get('data'), dict):
        return {str(cache['lib']): {'at': cache.get('at') or 0,
                                     'data': cache['data']}}
    return {}


def write_cache(lib_id, data):
    """조회 결과 캐시를 저장한다 — 성공 여부를 돌려준다 (실패하면
    compute_view가 완료 표시 대신 오류 상태를 남긴다)."""
    libs = _cache_libs()
    libs[str(lib_id)] = {'at': time.time(), 'data': data}
    try:
        P.ModelSetting.set(CACHE_KEY, json.dumps({'libs': libs},
                                                 ensure_ascii=False))
        return True
    except Exception as e:
        logger.warning(f'[Trash] 휴지통 조회 캐시 저장 실패: {e}')
        return False


def cached_data(lib_id):
    entry = _cache_libs().get(str(lib_id))
    if isinstance(entry, dict):
        return entry.get('data')
    return None


def cache_libs():
    return list(_cache_libs().keys())


def cache_times():
    """라이브러리별 캐시 저장 시각 {키: epoch} — '캐시 데이터 기준' 표시용."""
    return {k: (v.get('at') or 0) for k, v in _cache_libs().items()}


def cache_summaries():
    """라이브러리별 상세 요약 {키: {files, groups, missing, trashed,
    main_label}} — 전체 현황 행의 상세 내역 표시용. 조회한 적 없는
    라이브러리는 들어 있지 않다."""
    out = {}
    for k, v in _cache_libs().items():
        data = (v or {}).get('data') or {}
        s = data.get('summary') or {}
        out[k] = {'files': s.get('files'), 'groups': s.get('groups'),
                  'missing': s.get('missing'), 'trashed': s.get('trashed'),
                  'main_label': data.get('main_label')}
    return out


def files_for(lib_id, root_id):
    data = cached_data(lib_id)
    if not data:
        return None
    return (data.get('files') or {}).get(str(root_id))


def clear_cache(lib_id=None):
    if lib_id is None:
        try:
            P.ModelSetting.set(CACHE_KEY, '')
        except Exception as e:
            logger.warning(f'[Trash] 휴지통 조회 캐시 지우기 실패: {e}')
        return
    libs = _cache_libs()
    if str(lib_id) in libs:
        del libs[str(lib_id)]
        try:
            P.ModelSetting.set(CACHE_KEY, json.dumps({'libs': libs},
                                                     ensure_ascii=False))
        except Exception as e:
            logger.warning(f'[Trash] 휴지통 조회 캐시 지우기 실패: {e}')


def request_view(lib_id, force=False):
    """웹이 조회를 요청한다 — 실제 계산은 워커가 수행한다.

    이미 계산 중이면 그 상태를 그대로 돌려주고, 같은 라이브러리의 요청이
    접수만 된 채 15분이 지나면 워커 무응답으로 보고 다시 요청할 수 있게 한다.
    다른 라이브러리의 요청이 대기 중이면 덮어쓰지 않고 거부한다.
    단, 캐시가 있는데 force('최신으로 조회')가 아니면 계산을 시작하지
    않는다 — 캐시 확인보다 조회가 먼저 눌린 경우의 방어로, 화면은 캐시를
    보여 준다. force일 때만 끝난 계산이 있어도 다시 계산한다.
    """
    if not force and cached_data(lib_id):
        return {'lib': lib_id, 'from_cache': True}
    state = read_state()
    if state.get('busy'):
        return state
    now = time.time()
    requested_at = state.get('requested_at') or 0
    finished_at = state.get('finished_at') or 0
    pending = requested_at > finished_at and now - requested_at < REQUEST_EXPIRE
    if pending:
        if str(state.get('lib')) == str(lib_id):
            # 이미 접수된 같은 라이브러리 요청 — 디스패치가 유실됐을
            # 경우에 대비해 한 번 더 건다 (디스패치 쪽에서 중복을 가린다)
            _dispatch_async(dispatch_view)
            return state
        # 다른 라이브러리의 조회가 대기 중이면 덮어쓰지 않고 거부한다 —
        # 덮어쓰면 그 라이브러리는 계산되지 않은 채 화면만 오래 기다리게 된다.
        # 화면은 다음 폴링 때 다시 요청하므로, 끝난 뒤 자동으로 이어진다
        return {'ret': 'fail',
                'msg': '다른 라이브러리의 조회가 대기 중입니다. 끝난 뒤에 다시 시도해 주세요.',
                'lib': state.get('lib'), 'requested_at': requested_at}
    # 새 요청을 받으면 이전 계산의 started_at을 지운다 — 공유 상태라
    # 낡은 값이 남아 있으면 완료 표시의 소요시간이 터무니없이 커진다
    # (01:36 계산 값이 03:19 완료에 붙어 102분으로 나온 전례, 2026-11-18).
    # 워커가 계산을 시작하면 compute_view가 새 started_at을 찍는다.
    state = write_state(lib=lib_id, requested_at=now, progress=0, error=None,
                        cancel=False, cancelled=False, started_at=None)
    _dispatch_async(dispatch_view)
    return state


def read_bulk():
    try:
        raw = get_direct(BULK_KEY)
        if raw:
            data = json.loads(raw)
            if isinstance(data, dict):
                return data
    except Exception:
        pass
    return {}


def write_bulk(**kwargs):
    bulk = read_bulk()
    bulk.update(kwargs)
    try:
        P.ModelSetting.set(BULK_KEY, json.dumps(bulk))
    except Exception as e:
        logger.warning(f'[Trash] 전체 조회 상태 저장 실패: {e}')
    return bulk


def request_bulk(lib_ids):
    """전체 조회를 접수한다 — 실제 계산은 워커가 라이브러리 단위로 수행한다."""
    if read_bulk().get('active'):
        return {'ret': 'fail', 'msg': '이미 전체 조회가 진행 중입니다.'}
    libs = []
    for x in lib_ids or []:
        try:
            libs.append(int(x))
        except Exception:
            pass
    if not libs:
        return {'ret': 'fail', 'msg': '조회할 라이브러리가 없습니다.'}
    write_bulk(active=True, cancel=False, cancelled=False, libs=libs, done=0,
               errors=0, total=len(libs), current=None,
               started_at=time.time(), updated_at=time.time(), finished_at=None)
    _dispatch_async(dispatch_bulk)
    return {'ret': 'success', 'total': len(libs)}


def cancel_bulk():
    """진행 중인 라이브러리까지만 마치고 멈추도록 취소 표시만 남긴다."""
    if read_bulk().get('active'):
        write_bulk(cancel=True)
    return {'ret': 'success'}


class _Cancelled(Exception):
    """조회 취소 — 진행률 콜백이 계산을 멈출 때 쓴다."""


def cancel_query():
    """한 라이브러리 조회 취소 — 계산 중이면 진행률 콜백이 멈추게 하고,
    접수만 된 상태면 워커가 시작할 때 계산하지 않고 중단 상태로 끝낸다.
    취소해도 기존 캐시는 건드리지 않는다 (화면은 기존 데이터를 쓴다)."""
    state = read_state()
    busy = state.get('busy')
    pending = (state.get('requested_at') or 0) > (state.get('finished_at') or 0)
    if busy or pending:
        write_state(cancel=True)
    return {'ret': 'success'}


def page_from_cache(data, page=1, per_page=30, search='', order='old'):
    """계산이 끝난 캐시에서 검색·정렬·페이지를 처리해 돌려준다 (웹에서 실행)."""
    rows = list(data.get('groups') or [])
    if search:
        needle = search.lower()
        rows = [g for g in rows
                if needle in (g['parent_title'] + ' ' + g['title']).lower()
                or needle in g['folder'].lower()]
    if order == 'new':
        rows.sort(key=lambda g: g.get('_last') or 0, reverse=True)
    elif order == 'files':
        rows.sort(key=lambda g: (-g['file_count'], g['title']))
    elif order == 'name':
        rows.sort(key=lambda g: (g['parent_title'], g['title']))
    else:
        rows.sort(key=lambda g: g.get('_first') or 0)
    filtered = len(rows)
    pages = max(1, (filtered + per_page - 1) // per_page)
    page = max(1, min(page, pages))
    chunk = [{k: v for k, v in g.items() if not k.startswith('_')}
             for g in rows[(page - 1) * per_page: page * per_page]]
    return {'lib_type': data.get('lib_type'),
            'main_label': data.get('main_label'),
            'retention_days': data.get('retention_days'),
            'source': data.get('source'),
            'summary': data.get('summary'),
            'total_groups': filtered, 'page': page, 'pages': pages,
            'groups': chunk}


def _parse_api_dt(value):
    """API의 ISO 시각 문자열을 datetime으로 바꾼다. 실패하면 None."""
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    try:
        text = str(value).strip()
        if text.endswith('Z'):
            text = text[:-1] + '+00:00'
        return datetime.fromisoformat(text)
    except Exception:
        return None


def trash_compute_via_api(library_id, progress_cb=None):
    """휴지통 조회 계산 (관리자 API 버전) — Relay 없이 동작한다.
    db_support.trash_compute와 같은 구조를 돌려준다.

    그룹핑: 파일이 속한 항목을 media_info API로 한 번씩 조회해
    parent_id로 작품(main) 단위를 찾는다. 트랙은 부모 앨범 id로,
    책은 부모 시리즈 id로 묶인다 (CD1/CD2도 같은 앨범으로 묶임).
    에피소드는 부모 시즌 id로 묶인다.
    """
    import os
    from datetime import datetime, timezone
    from . import shyni_admin

    # 1. 휴지통 목록 (API)
    api_items = shyni_admin.api_trash_list(library_id)
    if api_items is None:
        raise Exception('휴지통 목록을 관리자 API로 읽지 못했습니다.')
    if progress_cb:
        progress_cb(15)

    # 2. 라이브러리 종류 (compat 섹션 목록 — Relay와 무관)
    lib_type = 'music'
    try:
        from .mod_status import ModuleStatus
        sections, _err = ModuleStatus._sections()
        for s in sections or []:
            if int(s.get('key') or 0) == int(library_id):
                lib_type = s.get('type') or 'music'
                break
    except Exception:
        pass
    info = db_support.TYPE_INFO.get(lib_type) or db_support.TYPE_INFO['music']
    main_type = info['main']

    # 3. 보관 기간 (라이브러리 상세 API, 실패하면 7일)
    days = 7
    try:
        detail = shyni_admin.api_library_detail(library_id)
        if detail and detail.get('trash_retention_days'):
            days = int(detail['trash_retention_days'])
    except Exception:
        pass

    # 4. 항목 정보 조회 (중복 제거 — 파일마다가 아니라 항목마다 한 번)
    item_info = {}  # metadata_item_id -> media_info 응답의 item dict
    distinct_ids = {it.get('metadata_item_id') for it in api_items
                    if it.get('metadata_item_id')}
    for idx, item_id in enumerate(sorted(distinct_ids)):
        if progress_cb and idx % 20 == 0:
            progress_cb(15 + int(30 * idx / max(1, len(distinct_ids))))
        try:
            res = shyni_admin.api_item_info(library_id, item_id)
            if res and res.get('item'):
                item_info[int(item_id)] = res['item']
        except Exception:
            pass

    def _group_key_and_titles(item_id, api_title, api_type):
        """항목의 그룹 키(root_id)와 표시 제목·부모 제목을 정한다.
        (root_id, title, parent_title, year)를 돌려준다."""
        row = item_info.get(int(item_id)) if item_id else None
        if row is None:
            # 조회 실패 — API 응답의 제목을 그대로 쓴다
            return item_id, api_title or '', '', None
        itype = int(row.get('metadata_type') or api_type or 0)
        title = row.get('title') or api_title or ''
        year = row.get('year')
        parent_title = row.get('parent_title') or ''
        grand_title = row.get('grandparent_title') or ''
        parent_id = row.get('parent_id')
        if itype == main_type:
            # 이미 작품 단위 — 자기 id가 그룹 키
            return int(item_id), title, parent_title, year
        if parent_id:
            # 하위 항목 — 부모 id가 그룹 키. 표시 제목은 종류별로 정한다.
            if lib_type == 'tv':
                # 에피소드 → 쇼(조부모)를 제목으로, 시즌(부모)을 부모 제목으로
                return int(parent_id), grand_title or parent_title, parent_title, year
            # 음악 트랙 → 앨범(부모)을 제목으로, 아티스트(조부모)를 부모 제목으로.
            # 도서 책 → 시리즈(부모)를 제목으로.
            return int(parent_id), parent_title or title, grand_title, year
        return int(item_id), title, parent_title, year

    now = datetime.now(timezone.utc)
    groups = {}
    files = {}
    total = len(api_items)
    n_missing = 0
    n_trashed = 0
    for idx, p in enumerate(api_items):
        if progress_cb and idx % 200 == 0:
            progress_cb(45 + int(50 * idx / max(1, total)))
        item_id = p.get('metadata_item_id')
        rid, gtitle, gparent, gyear = _group_key_and_titles(
            item_id, p.get('title') or '', p.get('metadata_type'))
        g = groups.get(rid)
        if g is None:
            g = {'root_id': rid, 'title': gtitle, 'year': gyear,
                 'parent_title': gparent, 'file_count': 0,
                 'first_dt': None, 'last_dt': None,
                 'reasons': set(), 'statuses': set(),
                 'folder': '', 'subs': [], 'paths': []}
            groups[rid] = g
            files[rid] = []
        g['file_count'] += 1
        da = _parse_api_dt(p.get('deleted_at'))
        if da is not None:
            if da.tzinfo is None:
                da = da.replace(tzinfo=timezone.utc)
            if g['first_dt'] is None or da < g['first_dt']:
                g['first_dt'] = da
            if g['last_dt'] is None or da > g['last_dt']:
                g['last_dt'] = da
        reason = p.get('deleted_reason') or ''
        if reason:
            g['reasons'].add(reason)
        st = p.get('status') or ''
        if st:
            g['statuses'].add(st)
            if st == 'missing':
                n_missing += 1
            elif st == 'trashed':
                n_trashed += 1
        path = p.get('file_path') or ''
        if path:
            g['paths'].append(path)
        files[rid].append({'id': p.get('part_id'),
                           'name': os.path.basename(path),
                           'path': path,
                           'item_title': p.get('title') or '',
                           'deleted_at': db_support._fmt_dt(da),
                           'reason': reason})
    out_groups = []
    out_files = {}
    for rid, g in groups.items():
        last = g['last_dt']
        g['folder'], g['subs'] = db_support._trash_common_folder(g['paths'])
        out_groups.append({
            'root_id': rid, 'title': g['title'], 'year': g['year'],
            'parent_title': g['parent_title'],
            'file_count': g['file_count'],
            'first_deleted': db_support._fmt_dt(g['first_dt']),
            'last_deleted': db_support._fmt_dt(last),
            'days_ago': (now - last).days if last else None,
            'first_days_ago': ((now - g['first_dt']).days
                               if g['first_dt'] else None),
            'reasons': sorted(g['reasons']),
            'statuses': sorted(g['statuses']),
            'folder': g['folder'],
            'subs': g['subs'],
            '_first': g['first_dt'].timestamp() if g['first_dt'] else None,
            '_last': last.timestamp() if last else None,
        })
        fl = files[rid]
        fl.sort(key=lambda x: x['path'])
        out_files[str(rid)] = fl
    if progress_cb:
        progress_cb(98)
    return {'lib_type': lib_type, 'main_label': info['main_label'],
            'retention_days': days,
            'summary': {'files': total, 'groups': len(groups),
                        'missing': n_missing, 'trashed': n_trashed},
            'groups': out_groups, 'files': out_files}


def compute_view(lib_id):
    """휴지통 조회 계산 본체 — 워커에서만 실행한다."""
    if not lib_id:
        write_state(finished_at=time.time())
        return
    if read_state().get('cancel'):
        # 접수만 된 채 취소된 경우 — 계산하지 않고 중단 상태로 끝낸다
        write_state(busy=False, progress=0, finished_at=time.time(),
                    cancel=False, cancelled=True, error=None)
        logger.info(f'[Trash] 휴지통 조회 취소됨(시작 전): 라이브러리 {lib_id}')
        return
    t0 = time.time()
    write_state(busy=True, progress=2, started_at=t0, error=None,
                cancelled=False)
    try:
        def cb(pct):
            if read_state().get('cancel'):
                raise _Cancelled()
            write_state(progress=max(2, min(98, int(pct))))
        # Relay DB 우선, 실패하면 관리자 API로 폴백 (0.9.10 — 종전에는
        # API가 우선이라 조회 때마다 shyni가 휴지통 목록 전체를 HTTP로
        # 넘겨 읽었다. 개수 통계와 같은 순서로 맞춘 것이다)
        data = None
        relay_error = None
        try:
            data = db_support.trash_compute(lib_id, progress_cb=cb)
        except _Cancelled:
            raise
        except Exception as e:
            relay_error = e
            logger.info(f'[Trash] 휴지통 조회 Relay 실패, API로 폴백: {e}')
        if data is None:
            data = trash_compute_via_api(lib_id, progress_cb=cb)
        # 데이터 출처를 기록한다 — API로 조회한 결과에서는 개별 선택
        # 실행을 막는다 (사용자 지시, 2026-11-17)
        data['source'] = 'api' if relay_error is not None else 'relay'
        if not write_cache(lib_id, data):
            # 캐시를 저장하지 못했으면 완료 표시를 남기지 않고 오류로 끝낸다.
            # finished_at은 함께 찍는다 — 화면이 오류를 보려면 끝난 시각이
            # 필요하고, 안 찍으면 요청이 남은 것으로 보여 디스패치가 같은
            # 계산을 계속 다시 돌린다
            write_state(busy=False, progress=0, finished_at=time.time(),
                        error='조회 결과를 저장하지 못했습니다. 다시 조회해 주세요.')
            logger.warning(f'[Trash] 휴지통 조회 캐시 저장 실패로 오류 처리: 라이브러리 {lib_id}')
            return
        # 현황·건강도의 휴지통 개수 캐시에도 이 라이브러리 개수를 바로 반영한다
        try:
            from .task_status import set_trash_count
            set_trash_count(lib_id, (data.get('summary') or {}).get('files') or 0)
        except Exception as e:
            logger.warning(f'[Trash] 휴지통 개수 반영 실패: {e}')
        write_state(busy=False, progress=100, finished_at=time.time())
        logger.info(f"[Trash] 휴지통 조회 계산 완료 (워커): 라이브러리 {lib_id}, "
                    f"파일 {data['summary']['files']}개 · "
                    f"{round(time.time() - t0, 2)}초")
    except _Cancelled:
        # 취소됨 — 캐시는 건드리지 않고(기존 데이터 유지) 중단 상태로 끝낸다.
        # 진행 중이던 단계의 DB 읽기는 콜백까지 마치고 멈춘다.
        write_state(busy=False, progress=0, finished_at=time.time(),
                    cancel=False, cancelled=True, error=None)
        logger.info(f'[Trash] 휴지통 조회 취소됨: 라이브러리 {lib_id}')
    except Exception as e:
        logger.warning(f'[Trash] 휴지통 조회 계산 실패(워커): {e}')
        write_state(busy=False, progress=0, finished_at=time.time(),
                    error=str(e))


def _dispatch_async(task):
    """Celery 작업을 큐에 넣는다 — 실패해도 요청 기록은 남아 있어,
    다음 요청이나 시작 점검이 이어서 처리한다."""
    try:
        task.apply_async()
    except Exception as e:
        logger.warning(f'[Trash] 작업 디스패치 실패(요청은 남겨 둠): {e}')


@F.celery.task
def dispatch_view():
    """단일 조회 디스패치 — 요청이 남아 있으면 계산한다.

    종전 감시 루프가 하던 일(요청 확인·busy 만료 복구)을 요청 시점에
    하는 것으로, 요청이 없으면 아무것도 하지 않는다. 전체 조회가
    진행 중이면 끝난 뒤에 계산한다 (상태·캐시를 함께 쓰기 때문).
    전체 조회가 죽은 채 남았으면(갱신 시각 만료 + 계산 없음) 정리하고
    진행한다."""
    try:
        while True:
            bulk = read_bulk()
            if not bulk.get('active'):
                break
            last = bulk.get('updated_at') or bulk.get('started_at') or 0
            if last and time.time() - last > BUSY_EXPIRE \
                    and not read_state().get('busy'):
                logger.warning('[Trash] 중단된 전체 조회 감지 — 정리하고 단일 조회를 진행합니다')
                write_bulk(active=False, cancelled=True,
                           finished_at=time.time(), current=None)
                break
            time.sleep(5)
        state = read_state()
        if state.get('busy'):
            started_at = state.get('started_at') or 0
            if started_at and time.time() - started_at > BUSY_EXPIRE:
                logger.warning('[Trash] 중단된 휴지통 조회 계산 감지 — busy를 풀고 다시 계산합니다')
                state = write_state(busy=False, progress=0)
            else:
                return
        state = read_state()
        if (state.get('requested_at') or 0) > (state.get('finished_at') or 0):
            compute_view(state.get('lib'))
    except Exception as e:
        logger.error(f'[Trash] 휴지통 조회 디스패치 오류: {e}')


@F.celery.task
def dispatch_bulk():
    """전체 조회 디스패치 — 라이브러리를 한 작업 안에서 순서대로 계산한다.

    종전에는 감시 루프가 10초마다 한 라이브러리씩 넘겼는데, 그 순서를
    작업 안으로 옮긴 것이다. 단일 조회가 실행 중이면 그 계산이 끝난
    뒤에 이어 하고, 취소 표시가 있으면 진행 중이던 라이브러리까지만
    마치고 멈춘다."""
    try:
        while True:
            bulk = read_bulk()
            if not bulk.get('active'):
                return
            if bulk.get('cancel'):
                write_bulk(active=False, cancelled=True,
                           finished_at=time.time(), current=None)
                logger.info('[Trash] 전체 조회 취소됨')
                return
            state = read_state()
            if state.get('busy'):
                started_at = state.get('started_at') or 0
                if started_at and time.time() - started_at > BUSY_EXPIRE:
                    logger.warning('[Trash] 중단된 휴지통 조회 계산 감지 — busy를 풀고 다시 계산합니다')
                    write_state(busy=False, progress=0)
                    continue
                time.sleep(5)
                continue
            libs = bulk.get('libs') or []
            done = bulk.get('done') or 0
            if done >= len(libs):
                write_bulk(active=False, finished_at=time.time(), current=None)
                logger.info(f'[Trash] 전체 조회 완료: {len(libs)}개 라이브러리')
                return
            write_bulk(current=libs[done], updated_at=time.time())
            compute_view(libs[done])
            errors = bulk.get('errors') or 0
            if read_state().get('error'):
                errors += 1
            write_bulk(done=done + 1, errors=errors, current=None,
                       updated_at=time.time())
    except Exception as e:
        logger.error(f'[Trash] 전체 조회 디스패치 오류: {e}')


class TaskTrashView:
    @F.celery.task
    def start():
        # 감시 스레드는 0.9.10에서 걷어냈다 — 요청 시점 디스패치로 돈다.
        # 시작 때는 이전 실행이 남긴 요청·전체 조회가 있으면 이어지게
        # 디스패치만 건다.
        _dispatch_async(dispatch_view)
        if read_bulk().get('active'):
            _dispatch_async(dispatch_bulk)
        logger.info('SHYNI TRASH VIEW 조회 워커 대기 (디스패치 방식)')
