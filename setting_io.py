"""설정 저장소 접근 캐시 — 연결 풀 압박을 줄이기 위한 얇은 층.

배경 (2026-12-02 실측): 프레임워크 ModelSetting.get/set은 호출 때마다
연결 풀에서 연결을 빌리고, 이 플러그인의 배경 작업 여럿이 몇 초 간격으로
상태를 읽고 쓰다 보니 느린 디스크와 겹쳐 풀이 말라 작업 시작 자체가
실패하는 일이 반복됐다. 자주 읽는 설정값은 프로세스 안에서 잠깐
기억해 재사용하고, 같은 값의 반복 쓰기는 DB 쓰기를 생략한다.

주의: 캐시는 프로세스 단위다. 다른 프로세스가 쓴 값은 ttl이 지나야
보인다 — 설정 화면에서 바꾼 값이 배경 작업에 최대 ttl만큼 늦게
반영될 수 있어, ttl은 짧게(기본 5초) 유지한다. 상태 키처럼 다른
프로세스와 주고받는 값에는 get을 쓰지 말고 각 모듈의 상태 도우미를
쓸 것 (그쪽은 주기마다 DB에서 새로 읽는다).
"""
import threading
import time

from .setup import *

logger = P.logger

_cache = {}
_lock = threading.Lock()


def get_direct(key):
    """app_context 중첩 없이 설정값을 읽는다.

    프레임워크 ModelSetting.get은 읽을 때마다 새 app_context를 여는데,
    이미 컨텍스트 안에서 부르면 중첩되고 빌린 연결이 풀로 돌아가지
    않는 것이 실측됐다 (2026-11-17 실드 — 워커 핸들 누적, 재부팅
    10분 만에 풀 고갈). 컨텍스트가 있으면 현재 세션으로 직접 조회하고,
    없을 때만 프레임워크 방식을 쓴다. 도중에 실패해도 프레임워크
    방식으로 떨어지니 읽는 값은 같다 (0.9.11에서 실드 수정 반영).
    """
    try:
        import flask
        if flask.has_app_context():
            ret = F.db.session.query(P.ModelSetting).filter_by(key=key).first()
            return ret.value.strip() if ret is not None else None
    except Exception:
        pass
    return P.ModelSetting.get(key)


def get_list_direct(key, delimeter='\n', comment='#'):
    """get_direct의 목록 버전 — 프레임워크 get_list와 같은 파싱을 한다.

    값이 없으면 프레임워크는 None을 돌려주지만, 여기서는 빈 목록을
    돌려준다 (부르는 쪽이 그대로 순회할 수 있게).
    """
    try:
        import flask
        if flask.has_app_context():
            value = get_direct(key)
            if value is None:
                return []
            value = value.replace('\\n', delimeter)
            if comment is None:
                values = [x.strip() for x in value.split(delimeter)]
            else:
                values = [x.split(comment)[0].strip() for x in value.split(delimeter)]
            return P.ModelSetting.get_list_except_empty(values)
    except Exception:
        pass
    return P.ModelSetting.get_list(key, delimeter=delimeter, comment=comment)


def get_int_direct(key):
    """get_direct의 정수 버전 — 프레임워크 get_int와 같은 의미.

    값이 없거나 숫자로 못 바꾸면 None을 돌려준다."""
    v = get_direct(key)
    if v is None:
        return None
    try:
        return int(v)
    except Exception:
        return None


def get_bool_direct(key):
    """get_direct의 불리언 버전 — 프레임워크 get_bool와 같은 의미."""
    return get_direct(key) == 'True'


def get_cached(key, ttl=5.0):
    """설정값을 읽되, ttl 안에서는 프로세스 캐시를 재사용한다."""
    now = time.time()
    with _lock:
        ent = _cache.get(key)
        if ent is not None and now - ent[1] < ttl:
            return ent[0]
    value = get_direct(key)
    with _lock:
        _cache[key] = (value, now)
    return value


def set_cached(key, value):
    """설정값을 쓰되, 캐시와 같은 값이면 DB 쓰기를 생략한다.

    쓰기에 성공하면 캐시를 새 값으로 맞춘다. 다른 프로세스가 그 사이
    값을 바꿨을 수 있어, 생략 판정은 '이 프로세스가 마지막으로 알던
    값과 같은가'로만 한다 — 상태 키처럼 경합이 있는 키에는 쓰지 말 것.
    """
    with _lock:
        ent = _cache.get(key)
        if ent is not None and ent[0] == value:
            return False
    P.ModelSetting.set(key, value)
    with _lock:
        _cache[key] = (value, time.time())
    return True


def forget(key):
    with _lock:
        _cache.pop(key, None)
