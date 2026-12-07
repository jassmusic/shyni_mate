import errno
import json
import os
import time
from datetime import timedelta

import requests

from .setup import *

logger = P.logger

from .setting_io import get_int_direct


class ShyniBackend:

    @staticmethod
    def enabled():
        # shyni_mate는 shyni 전용 — 항상 활성
        return True

    @staticmethod
    def get_config():
        # 연결 정보는 기본 설정(base_shyni_*)에서 읽는다.
        # 토큰은 암호화 저장 대상이라 읽을 때 복호화한다 (secret_store).
        from . import secret_store
        from .setting_io import get_cached
        # 읽기는 setting_io 경유 — 프레임워크 get을 그대로 부르면 확인
        # 주기마다 app_context가 중첩돼 연결 풀이 마른다 (0.9.11)
        url = (get_cached('base_shyni_url') or '').strip().rstrip('/')
        token = (secret_store.decrypt_value(
            get_cached('base_shyni_token')) or '').strip()
        return url, token

    @staticmethod
    def map_path(local_path):
        """shyni_mate가 보는 경로 → 샤이니 서버가 보는 경로 (scan_shyni_path_rule: 'src|dst' 줄단위)."""
        if not local_path:
            return None
        from .setting_io import get_list_direct
        rules = get_list_direct('scan_shyni_path_rule')
        for rule in rules:
            tmps = rule.split('|')
            if len(tmps) != 2:
                continue
            src, dst = tmps[0].strip(), tmps[1].strip()
            if src and local_path.startswith(src):
                return (dst + local_path[len(src):]).replace('\\', '/')
        return local_path.replace('\\', '/')

    @staticmethod
    def _gds_metadata(db_item):
        """수신 원문은 GDS_TOOL JSON에 그대로 보존된다. 마운트 파일은 읽지 않는다."""
        try:
            if (db_item.callback or '') != 'gds_tool' or not db_item.callback_id:
                return {}
            gds = F.PluginManager.get_plugin_instance('gds_tool')
            model = gds.get_module('fp').web_list_model
            fp_item = model.get_by_id(db_item.callback_id.rsplit('_', 1)[-1])
            if fp_item is None or not fp_item.data:
                return {}
            md = (fp_item.data.get('msg') or {}).get('data') or {}
            return md if isinstance(md, dict) else {}
        except Exception as e:
            logger.warning(f'[Shyni] GDS 수신 자료 조회 실패(무시): {type(e).__name__}')
            return {}

    @staticmethod
    def probe_group(db_item):
        """FP 수신 원문에 담긴 probe 그룹 정보({id, index, parts, files})를 돌려준다.

        파일이 많은 앨범은 probe가 여러 항목으로 쪼개져 들어오며, 데이터마다 같은
        그룹 id가 붙는다. 게이트 예외(이어지는 ffprobe 데이터 판정)에 쓰인다. 없으면 None."""
        try:
            probe = ShyniBackend._gds_metadata(db_item).get('scan_probe')
            if isinstance(probe, dict):
                group = probe.get('group')
                if isinstance(group, dict) and group.get('id'):
                    return group
        except Exception:
            pass
        return None

    @staticmethod
    def gather_probe_payload(db_item, shyni_path):
        """폴더별 압축 자료는 해제/경로 재작성 없이 샤이니가 검증하도록 전달한다.

        토큰은 폴더 안 파일명만 식별한다. 실제 범위는 변환된 스캔 path이며,
        여기서 파일 크기 확인이나 ffprobe를 실행하지 않는다.
        """
        md = ShyniBackend._gds_metadata(db_item)
        probe = md.get('scan_probe')
        if (isinstance(probe, dict) and probe.get('v') == 1
                and probe.get('codec') == 'zlib-json'
                and isinstance(probe.get('data'), str)
                and 0 < len(probe['data']) <= 65536):
            return {'scan_probe': probe}
        files = ShyniBackend.gather_ffprobe(db_item, shyni_path, metadata=md)
        return {'files': files} if files else {}

    @staticmethod
    def gather_ffprobe(db_item, shyni_path, metadata=None):
        """기존 파일 한 개짜리 ffprobe_data/ffprobe 메시지와의 호환 경로."""
        try:
            md = metadata if metadata is not None else ShyniBackend._gds_metadata(db_item)
            ffprobe = md.get('ffprobe_data') or md.get('ffprobe')
            if not ffprobe:
                return None
            size = md.get('size') or md.get('file_size') or 0
            if not size:
                try:
                    size = os.path.getsize(db_item.target)
                except Exception:
                    size = 0
            return [{'path': shyni_path, 'size': size, 'ffprobe': ffprobe}]
        except Exception as e:
            logger.error(f'[Shyni] ffprobe 자료 조회 실패(무시): {e}')
            return None

    @staticmethod
    def timeout_sec(kind):
        """통신 시간 제한(초) — query(조회) 15 · send(전송) 30 · poll(작업 확인) 15.

        코드 고정값이다 (0.9.10 — 종전에는 고급 설정 base_timeout_*으로
        뺐지만 실제로 조정한 경우가 거의 없어 고정값으로 되돌렸다).
        메타 조회는 이 값이 아니라 스캔 설정의 scan_probe_timeout_sec
        (반영 여부 확인 제한 시간)를 쓴다."""
        return {'query': 15, 'send': 30, 'poll': 15}.get(kind, 15)

    @staticmethod
    def _section_by_path(url, headers, shyni_path):
        res = requests.get(f'{url}/compat/section_by_path', params={'path': shyni_path},
                           headers=headers, timeout=ShyniBackend.timeout_sec('query'))
        if res.status_code == 404:
            return None
        res.raise_for_status()
        return res.json()

    @staticmethod
    def _section_title(url, headers, section_id):
        try:
            res = requests.get(f'{url}/library/sections',
                               headers={**headers, 'Accept': 'application/json'}, timeout=ShyniBackend.timeout_sec('query'))
            res.raise_for_status()
            dirs = (res.json().get('MediaContainer') or {}).get('Directory') or []
            for d in dirs:
                if str(d.get('key')) == str(section_id):
                    return d.get('title')
        except Exception:
            pass
        return None

    @staticmethod
    def _record_section(db_item, url, headers, section):
        """전송 시점에 확정된 샤이니 라이브러리 번호·이름을 항목에 기록한다.
        목록의 스캔종료 표시는 이 기록을 기준으로 보여 준다."""
        try:
            section_id = section.get('section_id')
            if section_id is None:
                return
            db_item.section_id = str(section_id)
            if section.get('section_type'):
                db_item.section_type = section['section_type']
            if not db_item.meta_info:
                title = ShyniBackend._section_title(url, headers, section_id)
                if title:
                    db_item.meta_info = [{'name': title, 'summary': ''}]
        except Exception as e:
            logger.warning(f'[Shyni] 섹션 기록 실패(무시): {e}')

    @staticmethod
    def _next_attempt(db_item):
        """shyni 전송 시도 번호를 올려서 돌려준다 — 멱등 키 재료 전용.

        filecheck_count는 파일체크 횟수(항목당 1 고정)라, 키 재료로 쓰면 재시도·
        리셋 후 재전송의 키가 최초 전송과 겹쳐 shyni가 중복 요청으로 걸러낼 수
        있다. 전송할 때만 오르는 별도 번호를 써서 다시 보내는 전송은 항상 새 키를
        갖게 한다. 리셋·재시도에서도 이 번호는 되돌리지 않는다.
        저장은 호출자(filecheck 주기의 finally save, 폴링의 session commit)가 한다."""
        attempt = (getattr(db_item, 'send_attempt', None) or 0) + 1
        db_item.send_attempt = attempt
        return attempt

    @staticmethod
    def _send_error_reason(step, e):
        """전송 단계 예외를 목록 표시용 짧은 사유로 바꾼다 (어느 단계에서 무슨 일인지)."""
        if isinstance(e, requests.Timeout):
            kind = '시간 초과'
        elif isinstance(e, requests.ConnectionError):
            kind = '연결 실패'
        elif isinstance(e, requests.HTTPError):
            code = None
            try:
                code = e.response.status_code if e.response is not None else None
            except Exception:
                code = None
            kind = f'오류 응답 ({code})' if code else '오류 응답'
        else:
            kind = '오류'
        return f'{step} {kind}'

    @staticmethod
    def _note_send_error(db_item, step, e, tag):
        """전송 단계 오류를 기록한다 — 시간 초과·연결 실패 같은 일시적 오류는 실패로
        확정하지 않고 항목을 준비 상태로 남겨 다음 주기에 다시 보내고, 연속 5회
        실패하면 그때 실패로 확정하고 사유를 남긴다 (2026-11-11 사용자 승인안).
        라이브러리를 못 찾는 경우처럼 다시 보내도 같은 결과인 판정은 이 경로를
        타지 않고 호출자가 바로 확정한다."""
        reason = ShyniBackend._send_error_reason(step, e)
        count = (getattr(db_item, 'send_error_count', None) or 0) + 1
        db_item.send_error_count = count
        if count >= 5:
            db_item.shyni_status = 'ERROR'
            db_item.fail_reason = reason
            logger.error(f'[Shyni] {tag} 실패 {count}회 연속 — 실패 확정: item={db_item.id} {reason} ({e})')
        else:
            logger.warning(f'[Shyni] {tag} 실패 — 다음 주기에 다시 시도 ({count}/5): item={db_item.id} {reason} ({e})')

    @staticmethod
    def request_scan(db_item):
        """ADD/REMOVE 공통 — 대상 경로가 속한 샤이니 Section을 찾아 부분 스캔 요청.

        FF 호스트의 파일 존재 여부와 무관하게 즉시 보낸다 — 파일이 아직 마운트에 안
        보이는 경우의 refresh·대기는 샤이니 서버가 자체 수행한다(mode=add + wait).
        db_item의 shyni_status/shyni_job_id만 갱신하고 저장은 호출자(finally save)가 한다."""
        step = '라이브러리 조회'
        try:
            if not ShyniBackend.enabled():
                return
            if db_item.shyni_status:  # READY 재진입 등으로 중복 요청 방지
                return
            url, token = ShyniBackend.get_config()
            if not url or not token:
                db_item.shyni_status = 'SKIP'
                logger.warning(f'[Shyni] 설정 미완료로 건너뜀: item={db_item.id} mode={db_item.mode}')
                return
            headers = {'X-Plex-Token': token}

            if db_item.mode == 'REMOVE_FOLDER':
                scan_mode, target = 'remove', db_item.target
            elif db_item.mode == 'REMOVE_FILE':
                scan_mode = 'remove'
                target = db_item.target.rsplit('/', 1)[0] if db_item.target.startswith('/') \
                    else db_item.target.rsplit('\\', 1)[0]
            else:
                scan_mode, target = 'add', db_item.target
            shyni_path = ShyniBackend.map_path(target)

            section = ShyniBackend._section_by_path(url, headers, shyni_path)
            if section is None:
                db_item.shyni_status = 'NOT_FIND_LIBRARY'
                logger.warning(f'[Shyni] 라이브러리를 찾지 못함: item={db_item.id} mode={db_item.mode} path={shyni_path}')
                return
            section_id = section['section_id']
            ShyniBackend._record_section(db_item, url, headers, section)

            step = '스캔 전송'
            body = {
                'path': shyni_path,
                'mode': scan_mode,
                'wait': max(get_int_direct('scan_max_wait_time') or 5, 1) * 60,
            }
            if scan_mode == 'add':
                body.update(ShyniBackend.gather_probe_payload(db_item, shyni_path))
                # 전송 전 반영 여부 확인은 하지 않는다 — 리셋 항목도 바로 보낸다.
                # metadata_by_path 사전 확인이 전송 주기를 붙잡은 전례가 있어
                # (2026-12-01 NAS 485번) 전송 경로의 조회는 section_by_path로
                # 통일하고, 반영 여부는 확정 단계에서 판정한다.
            res = requests.post(
                f'{url}/library/sections/{section_id}/refresh', json=body,
                headers={**headers, 'Accept': 'application/json',
                         'Idempotency-Key': f'sm-scan-{db_item.id}-{db_item.mode}-{ShyniBackend._next_attempt(db_item)}'},
                timeout=ShyniBackend.timeout_sec('send'),
            )
            res.raise_for_status()
            db_item.process_start_time = datetime.now()
            job_id = res.headers.get('X-Job-Id') or (res.json() or {}).get('job_id')
            db_item.shyni_job_id = str(job_id) if job_id else None
            db_item.shyni_status = 'RUNNING' if job_id else 'REQUESTED'
            db_item.send_error_count = 0
            db_item.fail_reason = None
            logger.info(f'[Shyni] scan 요청: item={db_item.id} mode={db_item.mode} '
                        f'section={section_id} job={job_id} '
                        f'ffprobe={"files" in body or "scan_probe" in body}')
        except Exception as e:
            ShyniBackend._note_send_error(db_item, step, e, 'scan 요청')

    # 대상별 실행이 끝났다고 볼 수 있는 상태(F-4 부분 성공 판정용)
    TERMINAL_OK = ('FINISH', 'REQUESTED')
    TERMINAL_FAIL = ('FAILED', 'ERROR', 'NOT_FIND_LIBRARY', 'NOT_FIND_IN_LIBRARY', 'SKIP',
                     'ANALYZE_TIMEOUT')

    # 일시 실패로 보고 자동 재전송하는 결과 — 경로·섹션을 못 찾는 경우
    # (NOT_FIND_*)와 의도된 건너뜀(SKIP)은 다시 보내도 결과가 같아 제외한다.
    RETRYABLE_FAIL = ('FAILED', 'ERROR', 'ANALYZE_TIMEOUT')
    # 자동 재전송 상한 — 다 쓰면 실패로 확정한다 (무한 재전송 방지).
    # 2026-12-01 밤 실측: 분석 시간 초과로 실패한 86건을 사람이 전부
    # 리셋해야 했고, 리셋 후에는 대부분 1~3분 만에 완료됐다 — 그 리셋을
    # 스스로 하게 하는 장치다.
    AUTO_RETRY_MAX = 2
    # 옛 job 거르기 — 확인 단계에서 job이 실패로 답했을 때, 그 job이 이번
    # 전송보다 먼저 시작된 것이면 이 항목의 결과가 아니므로 받지 않고
    # 다시 보낸다. 옛 job에 걸린 횟수가 이 상한을 넘으면 평소 실패로
    # 처리한다 (샤이니가 같은 옛 job만 계속 돌려주는 경우의 무한 반복 방지).
    STALE_RETRY_MAX = 2
    # 시작 시각 비교의 여유(초) — 전송 직후 시작된 정상 job이 걸리지 않게 둔다.
    STALE_MARGIN_SEC = 60
    # 영상 파일 확장자 — 쇼 파일의 메타를 에피소드로 보여 줄지 판정한다.
    VIDEO_EXTS = {'.mp4', '.mkv', '.avi', '.ts', '.m2ts', '.mov', '.m4v'}

    @staticmethod
    def _metadata_info_for(db_item, metadata_id):
        """앨범 정보 조회 — 관리자 API 우선, Relay 폴백. 없으면 None."""
        if not metadata_id:
            return None
        section = ShyniBackend._section_of(db_item)
        if section:
            try:
                from .shyni_admin import api_metadata_info
                info = api_metadata_info(section, metadata_id)
                if info:
                    return info
            except Exception:
                pass
        try:
            from . import db_support
            if db_support.db_ready():
                return db_support.metadata_info(metadata_id)
        except Exception:
            pass
        return None

    @staticmethod
    def _display_kind(db_item, fallback_kind):
        """목록 표시용 종류 — 라이브러리 종류로 영화/쇼/도서/앨범을 가린다.
        가수는 그대로 둔다. 종류를 알 수 없으면 받은 값을 그대로 쓴다."""
        if fallback_kind == 'artist':
            return 'artist'
        try:
            section = ShyniBackend._section_of(db_item)
            if not section:
                return fallback_kind
            from . import db_support
            lib_type, _label = db_support.library_main_label(section)
            return {'music': 'album', 'movie': 'movie',
                    'tv': 'show', 'show': 'show',
                    'book': 'book'}.get(lib_type, fallback_kind)
        except Exception:
            return fallback_kind

    @staticmethod
    def _apply_album_info(db_item, metadata_id):
        """앨범 정보를 읽어 meta_info에 넣어 둔다 (목록 표시용).
        종류 표시는 라이브러리 종류를 따른다 — 영화는 영화, 쇼는 쇼,
        도서는 도서, 음악만 앨범이다. 가수(유형 8)는 그대로 가수이다."""
        try:
            if not metadata_id:
                return
            info = ShyniBackend._metadata_info_for(db_item, metadata_id)
            if not info or not info.get('title'):
                return
            meta = [dict(m) for m in (db_item.meta_info or [{'name': '', 'summary': ''}])]
            meta[0]['info_kind'] = ShyniBackend._display_kind(
                db_item, info.get('kind') or 'album')
            meta[0]['album_title'] = info['title']
            meta[0]['album_year'] = info.get('year')
            if info.get('summary'):
                meta[0]['summary'] = info['summary']
            if info.get('thumb_url'):
                meta[0]['thumb_url'] = info['thumb_url']
            if info.get('kind') == 'artist':
                meta[0]['album_count'] = info.get('album_count')
                meta[0]['track_count'] = info.get('track_count')
            db_item.meta_info = meta
            logger.info(f"[Shyni] 앨범 정보 반영: item={db_item.id} title={info['title']}")
        except Exception as e:
            logger.warning(f'[Shyni] 앨범 정보 반영 실패(무시): item={db_item.id} {e}')

    @staticmethod
    def _apply_episode_info(db_item):
        """영상 파일이면 파일에 연결된 에피소드 정보를 메타에 덮어쓴다.
        에피소드(유형 4)가 아니면(영화·음악·도서) 그대로 둔다.
        제목·소개는 실측한 그대로 쓰고, 없는 쪽은 episode_meta_missing에
        기록해 목록에서 '에피소드 메타 정보(제목/내용)가 없습니다'로 보여 준다.
        프로그램 정보로 채우지 않는다."""
        try:
            target = ShyniBackend.map_path(db_item.target)
            if not target or os.path.splitext(target)[1].lower() not in ShyniBackend.VIDEO_EXTS:
                return
            section = ShyniBackend._section_of(db_item)
            if not section:
                return
            from . import db_support
            if not db_support.db_ready():
                return
            ep = db_support.episode_info_by_path(section, target)
            if ep is None and target != db_item.target:
                ep = db_support.episode_info_by_path(section, db_item.target)
            if ep is None:
                return
            title = (ep.get('title') or '').strip()
            summary = (ep.get('summary') or '').strip()
            meta = [dict(m) for m in (db_item.meta_info or [{'name': '', 'summary': ''}])]
            meta[0]['info_kind'] = 'episode'
            meta[0]['album_title'] = title
            meta[0]['album_year'] = None
            meta[0]['summary'] = summary
            if ep.get('thumb_url'):
                meta[0]['thumb_url'] = ep['thumb_url']
            if not title and not summary:
                meta[0]['episode_meta_missing'] = 'both'
            elif not title:
                meta[0]['episode_meta_missing'] = 'title'
            elif not summary:
                meta[0]['episode_meta_missing'] = 'summary'
            else:
                meta[0].pop('episode_meta_missing', None)
            db_item.meta_info = meta
            logger.info(f"[Shyni] 에피소드 정보 반영: item={db_item.id} title={title!r} missing={meta[0].get('episode_meta_missing') or 'none'}")
        except Exception as e:
            logger.warning(f'[Shyni] 에피소드 정보 반영 실패(무시): item={db_item.id} {e}')

    @staticmethod
    def _mark_meta_checked(db_item, reason):
        """메타 정보 확인 결과를 meta_info[0]에 기록한다 — 목록의 '메타 정보 없음'
        표시와 기존 항목 갱신(백필)이 이미 확인한 항목을 다시 보지 않기 위한 표시.
        reason='subfolder'면 하위 폴더(CD1 등) 대상이라 못 불러온 것으로 구분한다."""
        meta = [dict(m) if isinstance(m, dict) else m for m in (db_item.meta_info or [])]
        if not meta or not isinstance(meta[0], dict):
            meta = [{'name': '', 'summary': ''}]
        meta[0]['meta_checked'] = True
        if reason:
            meta[0]['no_meta_reason'] = reason
        else:
            meta[0].pop('no_meta_reason', None)
        db_item.meta_info = meta

    @staticmethod
    def _mark_meta_failed(db_item):
        """메타 정보 조회가 실패했을 때 기록한다 — 확인 완료(meta_checked)는
        찍지 않아 백필이 다음 주기에 다시 조회하고, 목록에는 '메타 정보 없음'이
        아니라 불러오지 못한 것으로 표시된다."""
        meta = [dict(m) if isinstance(m, dict) else m for m in (db_item.meta_info or [])]
        if not meta or not isinstance(meta[0], dict):
            meta = [{'name': '', 'summary': ''}]
        meta[0].pop('meta_checked', None)
        meta[0]['no_meta_reason'] = 'failed'
        db_item.meta_info = meta

    @staticmethod
    def _section_of(db_item):
        """항목이 속한 섹션(라이브러리) 번호. metadata_by_path에 section을
        함께 넘기면 shyni가 (library_id, file_path) 인덱스로 바로 찾아,
        넘기지 않았을 때의 media_parts 전체 스캔(수십 초)이 사라진다.
        섹션을 모르는 항목은 None을 돌려줘 기존 방식대로 조회한다."""
        for attr in ('section_id', 'target_section_id'):
            v = getattr(db_item, attr, None)
            if v:
                try:
                    return int(v)
                except Exception:
                    pass
        return None

    @staticmethod
    def _by_path_params(path, section):
        params = {'path': path}
        if section:
            params['section'] = section
        return params

    @staticmethod
    def _parent_album_resolves(url, headers, path, timeout, section=None):
        """대상 폴더의 상위 폴더(최대 2단계)에서 앨범(metadata_type=9)이 조회되면 True.
        대상이 CD1 같은 앨범 아래 하위 폴더라, 포함 폴더 경로로는 앨범을 못 찾는
        경우를 구분한다. 상위에서 아티스트 폴더 등이 조회되는 것만으로는 하위 폴더로
        보지 않는다 (앨범 폴더 자체를 못 찾는 경우와 구분)."""
        cur = (path or '').rstrip('/')
        for _ in range(2):
            if '/' not in cur:
                return False
            cur = cur.rsplit('/', 1)[0]
            if not cur:
                return False
            try:
                res = requests.get(f'{url}/compat/metadata_by_path',
                                   params=ShyniBackend._by_path_params(cur, section),
                                   headers=headers,
                                   timeout=min(timeout, 20))
            except Exception:
                return False
            if res.status_code != 200:
                continue
            try:
                return (res.json() or {}).get('metadata_type') == 9
            except Exception:
                return False
        return False

    @staticmethod
    def _enrich_by_path(db_item, timeout_cap=None):
        """ADD 완료 후 경로로 메타데이터를 찾아 앨범 정보를 채운다.
        포함 폴더로 조회가 안 되면 상위 폴더를 확인해 하위 폴더(CD1 등) 대상인지
        구분해 기록한다 — 목록에 '메타 정보 없음'의 이유가 표시된다.
        timeout_cap을 주면 조회 제한을 그 값으로 줄인다 — 공유 루프(백필) 안에서
        부를 때 한 항목의 느린 조회가 뒤 항목을 붙잡지 않게 하기 위해서다."""
        try:
            url, token = ShyniBackend.get_config()
            if not url or not token:
                return
            headers = {'X-Plex-Token': token, 'Accept': 'application/json'}
            timeout = max(get_int_direct('scan_probe_timeout_sec') or 60, 10)
            if timeout_cap:
                timeout = min(timeout, timeout_cap)
            path = ShyniBackend._refresh_path(db_item.target)
            section = ShyniBackend._section_of(db_item)
            res = requests.get(f'{url}/compat/metadata_by_path',
                               params=ShyniBackend._by_path_params(path, section),
                               headers=headers, timeout=timeout)
            if res.status_code == 200:
                data = res.json() or {}
                if data.get('metadata_type') == 8:
                    # 아티스트 같은 상위 폴더 — 보여 줄 앨범이 하나가 아니라
                    # 앨범 정보 없음으로 종결한다 (이유 'parent')
                    ShyniBackend._mark_meta_checked(db_item, 'parent')
                    return
                ShyniBackend._apply_album_info(db_item, data.get('metadata_id'))
                # 쇼는 프로그램이 아니라 해당 회차 정보를 보여 준다 —
                # 에피소드 행이 있으면 제목·소개를 실측한 그대로 덮어쓰고
                # 없는 쪽은 '에피소드 메타 정보가 없습니다'로 표시한다.
                # 에피소드 행 자체가 없으면 영화·음악·도서 파일이므로 그대로 둔다.
                ShyniBackend._apply_episode_info(db_item)
                meta0 = (db_item.meta_info or [{}])[0]
                if isinstance(meta0, dict) and meta0.get('album_title'):
                    ShyniBackend._mark_meta_checked(db_item, None)
                else:
                    # 조회는 됐지만 정보를 못 채웠다 — 실패로 기록하고
                    # 종결하지 않아 백필이 다시 조회하게 한다
                    ShyniBackend._mark_meta_failed(db_item)
                return
            reason = 'subfolder' if ShyniBackend._parent_album_resolves(
                url, headers, path, timeout, section) else None
            ShyniBackend._mark_meta_checked(db_item, reason)
        except Exception as e:
            logger.warning(f'[Shyni] 앨범 정보 조회 실패(무시): item={db_item.id} {e}')
            try:
                ShyniBackend._mark_meta_failed(db_item)
            except Exception:
                pass

    # ── 마운트 보류 (2단계) ──
    # 마운트가 죽으면(ENOTCONN) 전송을 멈추고 큐를 보존한다. 판정은 os.stat 한 번이다:
    # 죽은 FUSE 마운트 안의 어떤 경로든 stat이 ENOTCONN(107)을 내고, 마운트가 살아
    # 있는데 경로만 없으면 FileNotFoundError가 나므로 둘을 구분할 수 있다.
    MOUNT_HOLD_KEY = 'scan_mount_hold'
    # 보류 사용 여부 설정 키 — 기본 설정 '마운트 이상 시 스캔 보류' 항목.
    MOUNT_HOLD_USE_KEY = 'base_mount_hold_use'
    _MOUNT_PROBE_TTL = 120
    _mount_probe_cache = {'at': 0, 'dead': False}

    @staticmethod
    def mount_hold_use():
        """마운트 보류 사용 여부 — 기본 설정 항목을 읽는다.
        키가 없으면 켬으로 취급한다 (0.9.12 동작이 기본값).
        get_bool_direct는 없는 키를 False로 돌려주므로 여기서는
        get_direct로 직접 읽어 None을 구분한다."""
        try:
            from .setting_io import get_direct
            val = get_direct(ShyniBackend.MOUNT_HOLD_USE_KEY)
            return True if val is None else (val == 'True')
        except Exception:
            return True

    @staticmethod
    def mount_hold_skip(path):
        """마운트 보류로 건너뛸지 — 설정이 켜져 있고 마운트가 죽어 있으면 True.
        스캔 목록 전송·주기적 스캔·휴지통 스캔이 같은 판정을 쓴다."""
        if not ShyniBackend.mount_hold_use():
            return False
        return ShyniBackend.mount_dead(path)

    @staticmethod
    def mount_dead(path):
        """경로가 속한 마운트가 죽었는지 — True면 전송·스캔을 멈춘다.
        파일 경로면 부모 폴더로 본다. stat 실패 중 ENOTCONN만 죽은 것으로 보고,
        그 외(파일 없음·권한 등)는 마운트가 살아 있는 것으로 본다."""
        p = (path or '').rstrip('/')
        if not p:
            return False
        if os.path.splitext(p)[1].lower() in ('.mp3', '.flac', '.m4a', '.aac', '.ogg', '.wav',
                                               '.opus', '.wma', '.mp4', '.mkv', '.avi', '.ts',
                                               '.m2ts', '.mov', '.m4v', '.zip', '.cbz', '.epub',
                                               '.pdf', '.txt', '.yaml', '.yml', '.nfo'):
            p = p.rsplit('/', 1)[0] or '/'
        try:
            os.stat(p)
            dead = False
        except OSError as e:
            dead = (e.errno == errno.ENOTCONN)
        except Exception:
            dead = False
        ShyniBackend._mount_probe_cache = {'at': time.time(), 'dead': dead}
        return dead

    @staticmethod
    def mount_dead_cached():
        """최근 120초 안의 마운트 확인 결과 — 없으면 None. 확정 주기가 항목마다
        stat을 다시 부르지 않게 캐시를 쓴다."""
        ent = ShyniBackend._mount_probe_cache
        if time.time() - ent['at'] > ShyniBackend._MOUNT_PROBE_TTL:
            return None
        return ent['dead']

    @staticmethod
    def mount_hold_state():
        """보류 상태 — {'since': 'YYYY-MM-DD HH:MM:SS', 'path': ...} 또는 None.
        설정 키에 남겨 재시작해도 유지되고 현황 화면에서 읽는다."""
        try:
            from .setting_io import get_cached
            raw = get_cached(ShyniBackend.MOUNT_HOLD_KEY)
            if not raw:
                return None
            val = json.loads(raw)
            return val if isinstance(val, dict) else None
        except Exception:
            return None

    @staticmethod
    def set_mount_hold(dead, path):
        """보류 상태를 전환 시에만 기록한다. 쓰는 곳은 전송 주기 한 곳뿐이다."""
        try:
            from .setting_io import set_cached
            if dead:
                if ShyniBackend.mount_hold_state() is not None:
                    return
                val = json.dumps({'since': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                                  'path': path or ''}, ensure_ascii=False)
            else:
                val = ''
            if set_cached(ShyniBackend.MOUNT_HOLD_KEY, val):
                logger.warning(f"[Shyni] 마운트 보류 {'시작' if dead else '해제'}: {path or ''}")
        except Exception as e:
            logger.warning(f'[Shyni] 마운트 보류 상태 저장 실패: {e}')

    @staticmethod
    def _mount_hold_requeue(db_item, st):
        """마운트 때문에 실패한 항목을 재전송 횟수 미소모로 되돌린다.
        마운트가 죽어 있으면 경로 실패를 믿을 수 없다 — shyni가 못 본 것은
        경로 문제가 아니라 마운트 문제다. NOT_FIND_IN_LIBRARY도 같은 이유로
        되돌린다 (섹션 자체가 없는 NOT_FIND_LIBRARY는 제외).
        확인 결과는 전송 주기가 남긴 최근 120초 캐시만 쓴다 — 여기서
        stat을 다시 부르면 확정 주기가 항목마다 마운트를 건드린다."""
        if not ShyniBackend.mount_hold_use():
            return False
        if st not in ShyniBackend.RETRYABLE_FAIL and st != 'NOT_FIND_IN_LIBRARY':
            return False
        if ShyniBackend.mount_dead_cached() is not True:
            return False
        return ShyniBackend._auto_retry(
            db_item, st, charge=False,
            force=(st == 'NOT_FIND_IN_LIBRARY'))

    @staticmethod
    def finalize(db_item):
        """샤이니 결과가 확정되면 항목을 FINISH 처리한다.
        set_status가 FINISH_*에서 GDS callback을 1회 발사하는 기존 경로를 그대로 탄다."""
        st = db_item.shyni_status
        if st in ShyniBackend.TERMINAL_OK:
            logger.info(f'[Shyni] 처리 완료: item={db_item.id} mode={db_item.mode} '
                        f'job={db_item.shyni_job_id} 소요={db_item.process_duration or "-"}')
            db_item.set_status('FINISH_SHYNI', save=True)
            # 앨범 정보는 저장한 뒤에 바로 채운다 (0.9.10) — 0.9.9u에서
            # 확정 시 조회를 뺀 건 metadata_by_path가 느릴 때 조회가
            # 확정 저장까지 묶었기 때문인데(NAS400, 2026-12-01), 이제
            # 저장이 먼저 끝나 있어 조회가 매달려도 확정은 남는다.
            # 조회는 20초로 상한하고, 실패해 확인 표시가 안 남으면
            # backfill_meta_notes가 다음 주기에 종결 확인한다.
            if db_item.mode == 'ADD':
                before = db_item.meta_info
                ShyniBackend._enrich_by_path(db_item, timeout_cap=20)
                if db_item.meta_info is not before:
                    db_item.save()
        elif st in ShyniBackend.TERMINAL_FAIL:
            if ShyniBackend._mount_hold_requeue(db_item, st):
                return
            if ShyniBackend._auto_retry(db_item, st):
                return
            logger.warning(f'[Shyni] 처리 실패: item={db_item.id} mode={db_item.mode} 결과={st}')
            db_item.set_status('FINISH_SHYNI_FAILED', save=True)
        # RUNNING/None → READY 유지, 다음 filecheck 주기에 재판정

    @staticmethod
    def _auto_retry(db_item, st, charge=True, force=False, stale=False):
        """일시 실패면 항목을 초기 상태로 되돌려 스스로 다시 전송하게 한다.

        필드 정리는 수동 리셋(mod_scan의 reset_items)과 같은 집합이다 —
        자동 재전송 횟수(auto_retry_count)만 되돌리지 않고 1 올린다.
        상한을 다 썼거나 일시 실패가 아니면 False를 돌려주고, 호출부가
        실패로 확정한다.
        charge=False면 횟수를 올리지 않는다 — 마운트 문제로 생긴 실패(_mount_hold_requeue)
        는 재전송 횟수를 쓰지 않는다. force=True는 NOT_FIND_IN_LIBRARY처럼
        평소에는 재전송하지 않는 결과도 마운트 문제일 때 되돌리게 한다."""
        if st not in ShyniBackend.RETRYABLE_FAIL and not force:
            return False
        count = getattr(db_item, 'auto_retry_count', None) or 0
        if charge and count >= ShyniBackend.AUTO_RETRY_MAX:
            return False
        if charge:
            db_item.auto_retry_count = count + 1
        db_item.shyni_status = None
        db_item.in_library = None
        db_item.shyni_job_id = None
        db_item.shyni_started_at = None
        db_item.shyni_phase = None
        db_item.probe_received = None
        db_item.probe_expected = None
        db_item.section_id = None
        db_item.section_type = None
        db_item.meta_info = None
        db_item.vfs_done = None
        db_item.vfs_done_time = None
        db_item.filecheck_time = None
        db_item.filecheck_count = 0
        db_item.process_start_time = None
        db_item.process_finish_time = None
        db_item.process_duration = None
        db_item.completed_time = None
        db_item.flag_filecheck = False
        db_item.flag_last_filecheck = False
        db_item.flag_db_include = False
        db_item.flag_cancel = False
        db_item.flag_finish = False
        db_item.scan_folder = None
        db_item.held = False
        db_item.fail_reason = None
        db_item.send_error_count = 0
        db_item.shyni_late_result = None
        db_item.shyni_late_finished_at = None
        db_item.shyni_late_checked_at = None
        db_item.reset_done = True
        db_item.reset_time = datetime.now()
        db_item.set_status('READY', save=True)
        if stale:
            logger.warning(f'[Shyni] 옛 job 결과({st})로 자동 재대기: item={db_item.id} '
                           f'mode={db_item.mode} 재전송 횟수 미소모')
        elif charge:
            logger.warning(f'[Shyni] 일시 실패({st})로 자동 재전송 대기: item={db_item.id} '
                           f'mode={db_item.mode} 재시도 {count + 1}/{ShyniBackend.AUTO_RETRY_MAX}')
        else:
            logger.warning(f'[Shyni] 마운트 이상({st})으로 자동 재대기: item={db_item.id} '
                           f'mode={db_item.mode} 재전송 횟수 미소모')
        return True

    @staticmethod
    def _requeue_if_stale(item, started):
        """이번 전송보다 먼저 시작된 옛 job의 실패는 받지 않고 다시 보낼 수 있게 되돌린다.

        같은 경로에 걸려 있던 옛 job이 샤이니에서 돌아오는 경우가 있다
        (2026-12-05 실측: 주기적 스캔이 만든 폴더 job에 항목이 연결돼
        사고 당시의 실패가 그대로 확정됐다). job 시작 시각이 이번 전송
        시각보다 여유(STALE_MARGIN_SEC) 이상 이르면 옛 job으로 판정한다.
        재대기는 자동 재전송 횟수를 쓰지 않되, 옛 job에 걸린 횟수
        (stale_retry_count)가 상한을 넘으면 False를 돌려줘 평소 실패로
        처리하게 한다."""
        if not started or not item.process_start_time:
            return False
        if started >= item.process_start_time - timedelta(seconds=ShyniBackend.STALE_MARGIN_SEC):
            return False
        count = getattr(item, 'stale_retry_count', None) or 0
        if count >= ShyniBackend.STALE_RETRY_MAX:
            logger.warning(f'[Shyni] 옛 job 실패 반복 — 평소 실패로 처리: item={item.id} '
                           f'job={item.shyni_job_id}')
            return False
        item.stale_retry_count = count + 1
        logger.warning(f'[Shyni] 옛 job({item.shyni_job_id})의 실패는 받지 않음: item={item.id} '
                       f'job 시작 {started} < 전송 {item.process_start_time} '
                       f'({count + 1}/{ShyniBackend.STALE_RETRY_MAX})')
        return ShyniBackend._auto_retry(item, 'FAILED', charge=False, force=True, stale=True)

    @staticmethod
    def _adopted_scan_running(item, stats, job):
        """already_running 영수증이 가리키는 먼저 돌던 스캔이 아직 도는지.

        섹션 스캔 상태를 그때그때 확인하는 것이 정본이다. 확인할 수
        없으면 job에 동봉된 스냅샷을 보되, job이 끝난 지 10분이 지난
        스냅샷은 그사이 스캔이 끝났을 수 있어 근거로 쓰지 않는다."""
        live = None
        try:
            from .shyni_admin import api_scan_status
            live = api_scan_status(item.section_id)
        except Exception:
            live = None
        if live is not None:
            return live.get('status') == 'scanning'
        snap = stats.get('scan_status') or {}
        if snap.get('status') != 'scanning':
            return False
        finished = job.get('finished_at')
        if finished:
            try:
                fin = datetime.fromisoformat(str(finished).replace('Z', '+00:00'))
                if fin.tzinfo is not None:
                    fin = fin.astimezone().replace(tzinfo=None)
                if datetime.now() - fin > timedelta(minutes=10):
                    return False
            except Exception:
                pass
        return True

    @staticmethod
    def _requeue_if_adopted_ended(item):
        """먼저 돌던 스캔이 끝나 이어받을 job이 없을 때 다시 대기열로.

        영수증 job의 completed는 실제 결과가 아니므로 받지 않는다.
        재대기는 자동 재전송 횟수를 쓰지 않되, 옛 job 거르기와 같은
        상한(stale_retry_count)으로 반복을 막는다 — 상한을 넘으면
        False를 돌려줘 호출부가 실패로 확정하게 한다."""
        count = getattr(item, 'stale_retry_count', None) or 0
        if count >= ShyniBackend.STALE_RETRY_MAX:
            logger.warning(f'[Shyni] already_running 재대기 상한 초과: item={item.id} '
                           f'job={item.shyni_job_id}')
            return False
        item.stale_retry_count = count + 1
        logger.warning(f'[Shyni] 먼저 돌던 스캔이 끝나 재대기: item={item.id} '
                       f'({count + 1}/{ShyniBackend.STALE_RETRY_MAX})')
        return ShyniBackend._auto_retry(item, 'FAILED', charge=False, force=True, stale=True)

    @staticmethod
    def _refresh_path(target):
        # 경로 변환 후 파일명만 벗긴다. 점이 들어간 폴더를 파일로 오인하지 않는다.
        target = ShyniBackend.map_path(target).rstrip('/')
        file_exts = {'.yaml', '.yml', '.nfo', '.mp4', '.mkv', '.avi', '.ts', '.m2ts',
                     '.mov', '.m4v', '.mp3', '.flac', '.m4a', '.aac', '.ogg', '.wav',
                     '.opus', '.wma', '.zip', '.cbz', '.epub', '.pdf', '.txt'}
        if os.path.splitext(target)[1].lower() in file_exts:
            return target.rsplit('/', 1)[0]
        return target

    @staticmethod
    def load_meta_many(item_ids):
        """선택 항목들의 메타 정보를 순서대로 하나씩 불러온다."""
        logger.info(f'[Shyni] 메타 불러오기(선택) 시작: {len(item_ids)}개')
        for iid in item_ids:
            ShyniBackend.load_meta_now(iid)
        logger.info(f'[Shyni] 메타 불러오기(선택) 종료: {len(item_ids)}개')

    @staticmethod
    def meta_refresh_many(item_ids):
        """선택 항목들의 메타 새로고침을 순서대로 하나씩 수행한다."""
        logger.info(f'[Shyni] 메타 새로고침(선택) 시작: {len(item_ids)}개')
        for iid in item_ids:
            ShyniBackend.meta_refresh_now(iid)
        logger.info(f'[Shyni] 메타 새로고침(선택) 종료: {len(item_ids)}개')

    @staticmethod
    def load_meta_now(item_id):
        """목록의 '라이브러리 메타 불러오기' 버튼용: 새로고침 없이 현재 라이브러리 정보를 읽어 채운다."""
        try:
            from .model_scan import ModelScanItem
            db_item = ModelScanItem.get_by_id(item_id)
            if db_item is None:
                return
            ShyniBackend._enrich_by_path(db_item)
            db_item.save()
            meta = (db_item.meta_info or [{}])[0]
            logger.info(f"[Shyni] 메타 불러오기(수동): item={item_id} "
                        f"title={meta.get('album_title')} thumb={'있음' if meta.get('thumb_url') else '없음'}")
        except Exception as e:
            logger.warning(f'[Shyni] 메타 불러오기(수동) 실패: item={item_id} {e}')

    @staticmethod
    def meta_refresh_now(item_id):
        """목록의 '메타 새로고침' 버튼용: 새로고침을 걸고, DB에 반영되면 앨범 정보를 다시 채운다."""
        try:
            from .model_scan import ModelScanItem
            from . import db_support
            db_item = ModelScanItem.get_by_id(item_id)
            if db_item is None:
                return
            url, token = ShyniBackend.get_config()
            if not url or not token:
                logger.warning(f'[Shyni] 메타 새로고침(수동): 연결 설정이 없어 중단: item={item_id}')
                return
            headers = {'X-Plex-Token': token, 'Accept': 'application/json'}
            timeout = max(get_int_direct('scan_probe_timeout_sec') or 60, 10)
            res = requests.get(f'{url}/compat/metadata_by_path',
                               params=ShyniBackend._by_path_params(
                                   ShyniBackend._refresh_path(db_item.target),
                                   ShyniBackend._section_of(db_item)),
                               headers=headers, timeout=timeout)
            if res.status_code == 404:
                logger.info(f'[Shyni] 메타 새로고침(수동): 라이브러리에서 찾지 못함: item={item_id}')
                return
            res.raise_for_status()
            meta_id = res.json()['metadata_id']
            old = ShyniBackend._metadata_info_for(db_item, meta_id)
            res = requests.put(f'{url}/library/metadata/{meta_id}/refresh',
                               headers={**headers,
                                        'Idempotency-Key': f'sm-manual-refresh-{item_id}-{int(time.time())}'},
                               timeout=ShyniBackend.timeout_sec('send'))
            res.raise_for_status()
            job_id = res.headers.get('X-Job-Id') or (res.json() or {}).get('job_id')
            logger.info(f'[Shyni] 메타 새로고침(수동) 요청: item={item_id} meta={meta_id} job={job_id}')
            # 샤이니가 새로고침을 DB에 반영할 때까지 기다렸다가 최신 정보로 채운다
            changed = False
            if old is not None:
                keys = ('title', 'year', 'summary', 'thumb_url')
                before = tuple(old.get(k) for k in keys)
                deadline = time.time() + 180
                while time.time() < deadline:
                    time.sleep(10)
                    try:
                        now = ShyniBackend._metadata_info_for(db_item, meta_id)
                    except Exception:
                        now = None
                    if now and tuple(now.get(k) for k in keys) != before:
                        changed = True
                        break
            else:
                time.sleep(20)
            ShyniBackend._apply_album_info(db_item, meta_id)
            ShyniBackend._apply_episode_info(db_item)
            db_item.save()
            logger.info(f'[Shyni] 메타 새로고침(수동) 정보 반영: item={item_id} 변경 확인={changed}')
        except Exception as e:
            logger.warning(f'[Shyni] 메타 새로고침(수동) 실패: item={item_id} {e}')

    @staticmethod
    def _refresh_metadata(url, headers, db_item, shyni_path):
        """찾은 항목만 refresh. 404는 호출자가 등록 대기/부분 스캔으로 처리한다."""
        # 폴링 루프 안에서 도는 확인 조회라 20초에서 끊고 다음 항목으로
        # 넘어간다 — 느린 조회 하나가 폴링 전체를 붙잡지 않게 (원칙).
        res = requests.get(f'{url}/compat/metadata_by_path',
                           params=ShyniBackend._by_path_params(
                               shyni_path, ShyniBackend._section_of(db_item)),
                           headers=headers,
                           timeout=min(max(get_int_direct('scan_probe_timeout_sec') or 60, 10), 20))
        if res.status_code == 404:
            return False
        res.raise_for_status()
        # 리셋된 항목이나 아직 확인되지 않은 새 항목이 여기서 찾아지면 이미 라이브러리에 있던 항목이다
        if getattr(db_item, 'reset_done', None) or getattr(db_item, 'in_library', None) is None:
            db_item.in_library = True
        meta_id = res.json()['metadata_id']
        ShyniBackend._apply_album_info(db_item, meta_id)
        ShyniBackend._apply_episode_info(db_item)
        # 등록 대기 폴링이 다시 부르는 경우는 job_id(등록 회차 식별값)를 그대로 써서
        # 같은 새로고침 재전송이 중복으로 걸리지 않게 하고, 새 전송일 때만 시도 번호를 올린다.
        attempt = db_item.shyni_job_id or ShyniBackend._next_attempt(db_item)
        res = requests.put(f'{url}/library/metadata/{meta_id}/refresh',
                           headers={**headers, 'Accept': 'application/json',
                                    'Idempotency-Key': f'sm-refresh-{db_item.id}-{attempt}'}, timeout=ShyniBackend.timeout_sec('send'))
        res.raise_for_status()
        db_item.process_start_time = datetime.now()
        job_id = res.headers.get('X-Job-Id') or (res.json() or {}).get('job_id')
        db_item.shyni_job_id = str(job_id) if job_id else None
        db_item.shyni_status = 'RUNNING' if job_id else 'FINISH'
        logger.info(f'[Shyni] refresh 요청: item={db_item.id} meta={meta_id} job={job_id}')
        return True

    @staticmethod
    def _scan_before_refresh(url, headers, db_item, shyni_path):
        """YAML이 영상보다 먼저 도착한 경우: 폴더 등록 → metadata refresh 순서 보장.

        기존 job 필드에 단계와 만료 시각을 보존해 재시작 후에도 이어서 처리한다.
        scan 성공만으로 FINISH로 표시하지 않고 반드시 metadata refresh를 수행한다.
        """
        section = ShyniBackend._section_by_path(url, headers, shyni_path)
        if section is None:
            db_item.shyni_status = 'NOT_FIND_LIBRARY'
            logger.warning(f'[Shyni] refresh 등록: 라이브러리를 찾지 못함: item={db_item.id} path={shyni_path}')
            return
        section_id = section['section_id']
        ShyniBackend._record_section(db_item, url, headers, section)
        wait = max(get_int_direct('scan_max_wait_time') or 5, 1) * 60
        attempt = ShyniBackend._next_attempt(db_item)
        body = {'path': shyni_path, 'mode': 'add', 'wait': wait}
        body.update(ShyniBackend.gather_probe_payload(db_item, shyni_path))
        res = requests.post(f'{url}/library/sections/{section_id}/refresh',
                            params={'force': 1},
                            json=body,
                            headers={**headers, 'Accept': 'application/json',
                                     'Idempotency-Key': f'sm-refresh-scan-{db_item.id}-{attempt}'},
                            timeout=ShyniBackend.timeout_sec('send'))
        res.raise_for_status()
        db_item.process_start_time = datetime.now()
        job_id = res.headers.get('X-Job-Id') or (res.json() or {}).get('job_id')
        db_item.shyni_job_id = f'refresh-scan:{job_id or 0}:{int(time.time()) + wait}'
        db_item.shyni_status = 'RUNNING'
        logger.info(f'[Shyni] refresh 대상 등록 대기: item={db_item.id} '
                    f'section={section_id} scan_job={job_id} wait={wait}s')

    @staticmethod
    def request_refresh(db_item):
        """REFRESH 모드 — 경로의 샤이니 metadata를 찾아 재동기화 요청."""
        step = '항목 조회'
        try:
            if not ShyniBackend.enabled():
                return
            if db_item.shyni_status:
                return
            url, token = ShyniBackend.get_config()
            if not url or not token:
                db_item.shyni_status = 'SKIP'
                logger.warning(f'[Shyni] 설정 미완료로 건너뜀: item={db_item.id} mode={db_item.mode}')
                return
            headers = {'X-Plex-Token': token}
            shyni_path = ShyniBackend._refresh_path(db_item.target)
            if not ShyniBackend._refresh_metadata(url, headers, db_item, shyni_path):
                step = '등록 전송'
                ShyniBackend._scan_before_refresh(url, headers, db_item, shyni_path)
            db_item.send_error_count = 0
            db_item.fail_reason = None
        except Exception as e:
            ShyniBackend._note_send_error(db_item, step, e, 'refresh 요청')

    @staticmethod
    def _poll_item(url, headers, item):
        job_id = str(item.shyni_job_id or '')
        waiting_refresh = job_id.startswith('refresh-scan:')
        deadline = None
        if waiting_refresh:
            _, job_id, deadline = job_id.split(':', 2)
            deadline = int(deadline)
        if job_id and job_id != '0':
            res = requests.get(f'{url}/compat/jobs/{job_id}', headers=headers, timeout=ShyniBackend.timeout_sec('poll'))
            if res.status_code == 404:
                item.shyni_status = 'ERROR'
                item.fail_reason = 'job 조회 실패 (job 기록 없음)'
                return
            res.raise_for_status()
            job = res.json()
            # job 시작 시각 기록 — analyze 정체 판정(게이트 제외)의 기준이 된다.
            # compat 응답의 started_at은 UTC 오프셋을 포함한 ISO 문자열이라
            # mate가 쓰는 로컬 naive 시각으로 바꿔 저장한다.
            started = None
            raw_started = job.get('started_at')
            if raw_started:
                try:
                    started = datetime.fromisoformat(str(raw_started).replace('Z', '+00:00'))
                    if started.tzinfo is not None:
                        started = started.astimezone().replace(tzinfo=None)
                    if item.shyni_started_at != started:
                        item.shyni_started_at = started
                except Exception:
                    pass
            # 진행 단계 기록 — 단, stats.phase는 조립 당시 값으로 고정돼 스캔이 시작된
            # 뒤에도 probe_assembling으로 남는다 (실측). 실제 대기와 스캔 중의 구분은
            # job 상태(accepted=미시작, running=스캔 중)로만 가능하므로 함께 본다.
            stats = job.get('stats') or {}
            if job['status'] == 'accepted' and stats.get('phase') == 'probe_assembling':
                item.shyni_phase = 'probe_assembling'
                item.probe_received = stats.get('manifest_files')
                item.probe_expected = stats.get('expected_files')
            elif job['status'] == 'accepted':
                item.shyni_phase = 'queued'
            else:
                item.shyni_phase = None
                item.probe_received = None
                item.probe_expected = None
            if job['status'] == 'failed':
                # 옛 job 거르기 — 이번 전송보다 먼저 시작된 job의 실패는
                # 이 항목의 결과가 아니므로 받지 않고 다시 보낸다.
                if ShyniBackend._requeue_if_stale(item, started):
                    return
                item.shyni_status = 'FAILED'
                item.shyni_phase = None
                if item.process_finish_time is None:
                    item.process_finish_time = datetime.now()
                logger.warning(f"[Shyni] job 실패: item={item.id} error={job.get('error')}")
                return
            if job['status'] != 'completed':
                return
        elif not waiting_refresh:
            item.shyni_status = 'ERROR'
            return
        if not waiting_refresh:
            stats = job.get('stats') or {}
            if stats.get('status') == 'already_running':
                # 이 job은 실제 스캔이 아니라 '먼저 돌고 있는 스캔이 있다'는
                # 영수증이다 — completed로 찍혀 있어도 스캔 결과는 아직 없다.
                # 먼저 돌던 스캔이 끝나기 전에는 완료로 확정하지 않는다
                # (2026-12-05 실측: Mariah Carey 항목이 등록 0건인 채
                # 1초 만에 완료로 닫혔다).
                if ShyniBackend._adopted_scan_running(item, stats, job):
                    item.shyni_phase = 'adopted'
                    return
                # 먼저 돌던 스캔이 끝났는데 이어받을 job이 없으면, 결과를
                # 실제 job으로 판정받도록 다시 대기열에 넣는다.
                if ShyniBackend._requeue_if_adopted_ended(item):
                    return
                item.shyni_status = 'FAILED'
                item.fail_reason = '먼저 돌던 스캔과 겹쳐 결과를 확인하지 못했습니다'
                item.shyni_phase = None
                if item.process_finish_time is None:
                    item.process_finish_time = datetime.now()
                logger.warning(f'[Shyni] already_running 반복으로 실패 처리: item={item.id} '
                               f'job={item.shyni_job_id}')
                return
            item.shyni_status = 'FINISH'
            # 완료 판정: 스캔은 됐지만 신규 등록이 없었으면 '이미 반영됨'으로 구분한다
            # (plex_mate의 FINISH_ADD_ALREADY_IN_DB에 해당 — 상태값은 FINISH_SHYNI 그대로).
            if stats.get('total') is not None:
                item.in_library = (stats.get('new') == 0 and stats.get('total') > 0)
            item.shyni_phase = None
            item.probe_received = None
            item.probe_expected = None
            if item.process_finish_time is None:
                item.process_finish_time = datetime.now()
                if item.process_start_time is not None:
                    item.process_duration = int(
                        (item.process_finish_time - item.process_start_time).total_seconds())
            return
        # 다른 ADD 스캔과 겹쳐 already_running으로 끝난 경우에도 다음 주기에 재조회한다.
        # 대기 중 scan을 반복 발사하거나 섹션 전체를 refresh하지 않는다.
        if ShyniBackend._refresh_metadata(
                url, headers, item, ShyniBackend._refresh_path(item.target)):
            return
        if time.time() >= deadline:
            item.shyni_status = 'NOT_FIND_IN_LIBRARY'
            logger.warning(f'[Shyni] refresh 대상 등록 대기 만료: item={item.id}')

    @staticmethod
    def _fail_if_analyze_timeout(item, fail_min=None, now=None):
        """analyze 후 대기 시간(scan_analyze_fail_min)을 넘긴 실행 중 항목을 실패로 확정한다.

        판정 기준은 '분석중' 분류와 같은 계열이다: 실제로 스캔이 시작된 항목
        (shyni_phase가 probe_assembling/queued가 아닌 RUNNING)만 대상으로,
        job 시작(shyni_started_at, 없으면 전송 시각 process_start_time) 후
        설정 분 이상 지났으면 shyni_status를 'ANALYZE_TIMEOUT'으로 바꾼다.
        - probe 조립 대기(probe_assembling)는 shyni가 30분에 마감해 별도 실패로
          끝나므로 대상이 아니다.
        - REFRESH 등록 대기(refresh-scan:)는 analyze 후의 대기가 아니라 제외한다
          (게이트·분석중 판정과 같은 논리).
        표시만 바꾸고 확정을 다음 주기에 미루면, 그 사이 목록에서는 실패로
        보이는데 필터·개수에서는 준비로 잡히는 어긋남이 생긴다 (2026-11-12
        실측). 호출부(poll_running)가 반환값을 보고 그 자리에서 finalize로
        확정까지 끝낸다. shyni job이 나중에 끝나도 폴링 대상에서 빠진 뒤라
        실패로 남는다 (복구는 리셋).
        설정이 0이면 이 기능을 끈다. 실패로 바꾸면 True를 돌려준다."""
        if fail_min is None:
            fail_min = get_int_direct('scan_analyze_fail_min')
            # 0은 '기능 끔'이라 의미가 있어 or 기본값이 아니라
            # None일 때만 기본값(60분)으로 채운다
            if fail_min is None:
                fail_min = 60
        if fail_min <= 0:
            return False
        if item.shyni_status != 'RUNNING':
            return False
        if str(item.shyni_job_id or '').startswith('refresh-scan:'):
            return False
        if item.shyni_phase in ('probe_assembling', 'queued', 'adopted'):
            return False
        started = item.shyni_started_at or item.process_start_time
        if started is None:
            return False
        if now is None:
            now = datetime.now()
        if started > now - timedelta(minutes=fail_min):
            return False
        item.shyni_status = 'ANALYZE_TIMEOUT'
        item.shyni_phase = None
        item.probe_received = None
        item.probe_expected = None
        if item.process_finish_time is None:
            item.process_finish_time = now
            if item.process_start_time is not None:
                item.process_duration = int(
                    (item.process_finish_time - item.process_start_time).total_seconds())
        logger.warning(f'[Shyni] analyze 후 대기 시간({fail_min}분) 초과로 실패 처리: '
                       f'item={item.id} job={item.shyni_job_id} '
                       f'경과={str(now - started).split(".")[0]}')
        return True

    # 직전 폴링 주기에서 연결 장애(회로 차단)가 있었는지 — 복구 후 첫 주기의
    # 실패 확정 유예 판정에 쓴다. 프로세스가 재시작되면 초기화되는데, 그 경우에도
    # 폴링이 job 시작 시각을 먼저 다시 읽어 오므로 판정 기준은 자연히 맞춰진다.
    _poll_outage = False

    @staticmethod
    def poll_running():
        """filecheck 주기마다 호출 — RUNNING 항목의 job 상태를 확인해 확정한다.

        shyni가 재시작 중이면 항목마다 연결 대기가 쌓여 주기 전체가 수십 분으로
        늘어질 수 있어, 연결 오류가 연속 3회 나면 이번 주기 폴링을 즉시 중단하고
        다음 주기에 재개한다(회로 차단). 장애 뒤 복구된 첫 주기에는 analyze 시간
        초과 실패 확정을 한 주기 미룬다 — 재시작으로 재개된 job의 시작 시각이
        폴링으로 다시 맞춰진 뒤부터 판정하기 위해서다 (2026-11-11)."""
        try:
            if not ShyniBackend.enabled():
                return
            from .model_scan import ModelScanItem
            with F.app.app_context():
                items = F.db.session.query(ModelScanItem).filter(
                    ModelScanItem.shyni_status == 'RUNNING').all()
                if not items:
                    return
                url, token = ShyniBackend.get_config()
                if not url or not token:
                    return
                headers = {'X-Plex-Token': token}
                grace = ShyniBackend._poll_outage
                if grace:
                    logger.info('[Shyni] 연결 복구 후 첫 폴링 — 이번 주기는 analyze 시간 초과 실패 확정을 미룹니다')
                conn_errors = 0
                tripped = False
                for item in items:
                    try:
                        ShyniBackend._poll_item(url, headers, item)
                        conn_errors = 0
                    except (requests.ConnectionError, requests.Timeout) as e:
                        conn_errors += 1
                        logger.error(f'[Shyni] job 폴링 실패: item={item.id} {e}')
                        if conn_errors >= 3:
                            tripped = True
                            logger.warning('[Shyni] 연결 오류 연속 3회 — 이번 주기 폴링을 중단합니다 '
                                           '(shyni 재시작 중으로 추정, 다음 주기에 재개)')
                            break
                        continue
                    except Exception as e:
                        logger.error(f'[Shyni] job 폴링 실패: item={item.id} {e}')
                        continue
                    # 종료가 확인된 항목은 그 자리에서 확정까지 끝낸다 — 확정을
                    # 다음 filecheck 주기로 미루면, 그 사이 목록 표시(종료)와
                    # 필터·개수(준비)가 어긋나는 구간이 생긴다 (2026-11-12 실측:
                    # 완료 1545·1546, 시간 초과 1507).
                    # 확정은 항목별로 격리한다 — 한 항목의 확정이 예외로
                    # 터져도 나머지 항목의 폴링·확정이 같이 멈추지 않게.
                    try:
                        if item.shyni_status in (ShyniBackend.TERMINAL_OK
                                                 + ShyniBackend.TERMINAL_FAIL):
                            ShyniBackend.finalize(item)
                            continue
                        # 폴링으로 job이 끝나지 않은 채 남아 있으면 시간 초과 판정
                        if not grace and ShyniBackend._fail_if_analyze_timeout(item):
                            ShyniBackend.finalize(item)
                    except Exception as e:
                        logger.error(f'[Shyni] job 확정 실패: item={item.id} {e}')
                ShyniBackend._poll_outage = tripped
                F.db.session.commit()
        except Exception as e:
            logger.error(f'[Shyni] poll_running 오류: {e}')

    @staticmethod
    def finalize_waiting():
        """종료 상태가 찍혔는데 아직 확정되지 않은 항목을 확정한다.

        웹훅이 shyni_status를 종료 상태로 바꿔 둔 항목은 poll_running의
        조회 대상(RUNNING)이 아니라, 종전에는 전송 루프가 READY를 돌며
        finalize로 마감했다. 전송·확인을 나눈 뒤로는 확인 주기가 맡는다."""
        try:
            if not ShyniBackend.enabled():
                return
            from .model_scan import ModelScanItem
            with F.app.app_context():
                items = F.db.session.query(ModelScanItem).filter(
                    ModelScanItem.status == 'READY',
                    ModelScanItem.shyni_status.in_(
                        ShyniBackend.TERMINAL_OK
                        + ShyniBackend.TERMINAL_FAIL)).all()
                for item in items:
                    try:
                        ShyniBackend.finalize(item)
                    except Exception as e:
                        logger.error(f'[Shyni] finalize_waiting 확정 실패: item={item.id} {e}')
                F.db.session.commit()
        except Exception as e:
            logger.error(f'[Shyni] finalize_waiting 오류: {e}')

    @staticmethod
    def backfill_meta_notes(limit=3):
        """확정 때 앨범 정보를 못 채운 항목을 종결 확인한다.

        0.9.10부터 확정(finalize)이 저장 직후 바로 채우므로, 여기 오는
        항목은 그 조회가 실패해 확인 표시(meta_checked)가 안 남은
        경우뿐이다. 파일체크 주기마다 조금씩 나눠 한 번 더 조회하고,
        그래도 안 되면 확인한 것으로 표시해 다시 보지 않는다.
        단, 조회 실패('failed')로 기록된 항목은 종결하지 않는다 —
        실패는 서버가 느린 동안의 일시적인 결과일 수 있어, 다음 주기에
        다시 조회해 회복되면 그때 앨범 정보를 채운다."""
        try:
            if not ShyniBackend.enabled():
                return
            from sqlalchemy import func, or_
            from .model_scan import ModelScanItem
            with F.app.app_context():
                # 처리 대상(앨범 정보가 없고 아직 확인하지 않은 항목)만
                # 최대 50개까지 조회한다 — 완료 항목 전체를 매 주기 전부
                # 읽으면 테이블이 커질수록 낭비가 커진다. JSON 필터는
                # SQLite·MySQL 모두 json_extract로 동작한다.
                pairs = (F.db.session.query(ModelScanItem.id, ModelScanItem.meta_info)
                         .filter(ModelScanItem.status == 'FINISH_SHYNI',
                                 ModelScanItem.mode == 'ADD',
                                 or_(func.json_extract(ModelScanItem.meta_info, '$[0].album_title').is_(None),
                                     func.json_extract(ModelScanItem.meta_info, '$[0].album_title') == ''),
                                 func.json_extract(ModelScanItem.meta_info, '$[0].meta_checked').is_(None))
                         .order_by(ModelScanItem.id.asc()).limit(50).all())
                target_ids = []
                for iid, minfo in pairs:
                    first = {}
                    if isinstance(minfo, list) and minfo and isinstance(minfo[0], dict):
                        first = minfo[0]
                    if first.get('album_title') or first.get('meta_checked'):
                        continue
                    target_ids.append(iid)
                    if len(target_ids) >= limit:
                        break
                if not target_ids:
                    return
                done = 0
                for iid in target_ids:
                    item = F.db.session.query(ModelScanItem).get(iid)
                    if item is None:
                        continue
                    ShyniBackend._enrich_by_path(item, timeout_cap=20)
                    # 표시가 안 남은 항목은 이번 확인으로 종결한다 — 단, 조회
                    # 실패('failed')로 남은 항목은 종결하지 않고 다음 주기에
                    # 다시 조회한다 (서버가 회복되면 그때 채워진다)
                    meta = item.meta_info or []
                    first = meta[0] if meta and isinstance(meta[0], dict) else {}
                    if not first.get('meta_checked'):
                        if first.get('no_meta_reason') != 'failed':
                            ShyniBackend._mark_meta_checked(item, None)
                    done += 1
                if done:
                    F.db.session.commit()
                    logger.info(f'[Shyni] 기존 항목 메타 정보 갱신: {done}개 확인')
        except Exception as e:
            logger.error(f'[Shyni] backfill_meta_notes 오류: {e}')
