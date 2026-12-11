import json
import time

from sqlalchemy import or_

from .extensions import vfs_refresh_fire
from .model_scan import ModelScanItem
from .setup import *
from .shyni_backend import ShyniBackend

name = 'scan'
logger = P.logger


class Task:
    # 수신 스캔은 전송과 확인을 나눈 두 스레드로 돈다 (2026-12-01 단순화).
    # 종전에는 한 스레드가 전송 → 완료 확인 → 뒤처리를 직렬로 돌아서,
    # 전송 쪽 한 항목이 오래 걸리면 끝난 항목의 완료 반영까지 같이
    # 멈췄다 (NAS400 07:08·12:34 정체). 이제 전송이 아무리 느려도
    # 확인 주기는 독립으로 돌아 완료 반영이 멈추지 않는다.
    send_thread = None
    confirm_thread = None
    watch_thread = None
    # 스레드 생존 감시 간격 (초) — 죽은 스레드는 이 간격 안에 다시
    # 시작한다. 살아 있는 스레드는 느려도 건드리지 않는다: 느림의
    # 영향이 자기 주기 안에만 머무는 구조라, 0.9.9r의 세대 교체
    # (정체 판정 → 스레드 교체)는 걷어냈다.
    WATCH_INTERVAL = 60

    _stage_last = {}

    @staticmethod
    def _set_stage(setting_key, stage):
        """현재 주기 단계를 기록한다 — 느려졌을 때 어느 단계인지 화면·
        로그에서 바로 알 수 있게 설정에도 남긴다. 판정에는 쓰지 않는다.
        단계가 그대로면 쓰지 않는다 (2026-12-02: 같은 값 반복 쓰기가
        연결 풀을 갉아먹어, 단계가 바뀔 때만 기록하게 했다)."""
        if Task._stage_last.get(setting_key) == stage:
            return
        try:
            P.ModelSetting.set(setting_key,
                               json.dumps({'stage': stage, 'ts': time.time()}))
            Task._stage_last[setting_key] = stage
        except Exception:
            pass

    @staticmethod
    def _sleep_interval():
        """주기 수면(초) — 설정값이 비면 None이 와서 스레드가 죽으므로
        기본값(60초)으로 채우고 최소 5초는 쉰다."""
        try:
            from .setting_io import get_int_direct
            return max(get_int_direct(f"{name}_filecheck_thread_interval") or 60, 5)
        except Exception:
            return 60

    @staticmethod
    def _sleep_sliced(seconds):
        for _ in range(int(seconds)):
            time.sleep(1)

    @staticmethod
    def _ensure_threads():
        """전송·확인 스레드가 없거나 죽어 있으면 새로 만들어 시작한다.

        죽은 스레드 객체는 start()로 다시 살릴 수 없어, None 검사만으로는
        재시작이 안 된다 — is_alive()까지 확인해 새로 만든다."""
        if Task.send_thread is None or not Task.send_thread.is_alive():
            Task.send_thread = threading.Thread(
                target=Task.send_thread_function, args=())
            Task.send_thread.daemon = True
            Task.send_thread.start()
            P.logger.info("SHYNI SCAN 전송 시작")
        if Task.confirm_thread is None or not Task.confirm_thread.is_alive():
            Task.confirm_thread = threading.Thread(
                target=Task.confirm_thread_function, args=())
            Task.confirm_thread.daemon = True
            Task.confirm_thread.start()
            P.logger.info("SHYNI SCAN 확인 시작")

    @staticmethod
    def watch_function():
        """전송·확인 스레드 생존 감시 — 죽어 있으면 다시 시작한다.
        살아 있는 스레드는 느려도 건드리지 않는다 (영향이 자기 주기
        안에만 머무는 구조). 감시 루프 자체는 예외가 나도 멈추지 않는다."""
        while True:
            time.sleep(Task.WATCH_INTERVAL)
            try:
                for label, thread in (('전송', Task.send_thread),
                                      ('확인', Task.confirm_thread)):
                    if thread is None or not thread.is_alive():
                        logger.warning(f'[Scan] {label} 스레드가 멈춘 것을 감지했습니다 — 다시 시작합니다')
                Task._ensure_threads()
            except Exception as e:
                logger.error(f'[Scan] 스캔 스레드 감시 오류: {e}')

    @F.celery.task
    def start():
        ModelScanItem.set_status_incompleted_to_ready()
        Task._ensure_threads()
        if Task.watch_thread is None or not Task.watch_thread.is_alive():
            Task.watch_thread = threading.Thread(target=Task.watch_function, args=())
            Task.watch_thread.daemon = True
            Task.watch_thread.start()


    # 직전 호출에서 정체로 제외한 항목 id — 제외 로그를 상태가 바뀔 때만 남기기 위함
    _stall_excluded_ids = None

    @staticmethod
    def running_shyni_count():
        # 동시 스캔 수 게이트가 세는 실행 중 개수.
        # ffprobe 대기 중(probe_assembling)인 job은 shyni가 남은 데이터를 기다리며
        # 실제로는 스캔하지 않는 상태라 세지 않는다 (예외 — 그래야 그 사이에
        # 다음 스캔이 진행된다).
        # analyze 대기 시간(고정 5분)을 넘겨 실행 중인 항목도 세지 않는다 —
        # analyze 단계에서 멈춘 job이 슬롯을 계속 차지하면 큐 전체가 막힌다.
        # 항목 자체의 상태는 바꾸지 않고 게이트 계산에서만 빼며, shyni가 스캔을
        # 끝내면 폴링이 확정해 정상적으로 완료 처리된다.
        # REFRESH 등록 대기(refresh-scan:)는 실제 등록 스캔이 도는 구간을 포함하므로
        # 종전대로 계속 센다.
        # 대기 시간은 코드 고정값이다 (0.9.10 — ModelScanItem.ANALYZE_WAIT_MIN).
        wait_min = ModelScanItem.analyze_wait_min_cached()
        now = datetime.now()
        with F.app.app_context():
            base = F.db.session.query(ModelScanItem).filter(
                ModelScanItem.shyni_status == 'RUNNING',
                or_(ModelScanItem.shyni_phase.is_(None),
                    ModelScanItem.shyni_phase != 'probe_assembling'))
            if wait_min <= 0:
                return base.count()
            # 제외 판정은 스캔 목록의 '분석중' 분류와 같은 조건을 공유한다
            # (ModelScanItem.analyze_overdue_condition — 기준 시각·REFRESH 예외 포함).
            excluded = [r[0] for r in base.filter(
                ModelScanItem.analyze_overdue_condition(wait_min, now)
            ).with_entities(ModelScanItem.id).all()]
            if excluded != Task._stall_excluded_ids:
                Task._stall_excluded_ids = excluded
                if excluded:
                    logger.info(f'[Scan] analyze 대기 시간({wait_min}분) 초과로 동시 스캔 수에서 제외: items={excluded}')
            return base.count() - len(excluded)


    @staticmethod
    def assembling_shyni_count():
        with F.app.app_context():
            return F.db.session.query(ModelScanItem).filter(
                ModelScanItem.shyni_status == 'RUNNING',
                ModelScanItem.shyni_phase == 'probe_assembling').count()


    @staticmethod
    def running_probe_groups():
        """실행 중인 항목들의 probe 그룹별 남은 ffprobe 데이터 수 {그룹 id: 남은 수}.

        이미 전송된 데이터 수를 세어, 아직 도착하지 않은 이어지는 ffprobe 데이터이 있는
        그룹만 양수로 남긴다 — 게이트 예외 판정에 쓴다."""
        pending = {}
        sent = {}
        with F.app.app_context():
            items = F.db.session.query(ModelScanItem).filter(
                ModelScanItem.shyni_status == 'RUNNING').all()
            for it in items:
                group = ShyniBackend.probe_group(it)
                if not group:
                    continue
                sent[group['id']] = sent.get(group['id'], 0) + 1
                pending[group['id']] = max(int(group.get('parts') or 1) - sent[group['id']], 0)
        return pending


    @staticmethod
    def save_summary_cache():
        """스캔 진행현황 집계를 워커(Celery) 쪽에서 미리 계산해 설정에 캐시한다.

        웹 화면의 진행현황 조회는 이 캐시만 읽는다 — 예전에는 새로고침할 때마다
        웹 프로세스가 분류 쿼리 6개를 직접 돌렸고, 파일체크 쓰기와 겹치면
        DB 연결 대기·잠금으로 FF 화면 전체가 멈추는 일이 있었다 (2026-11-11).
        캐시 시각(ts)도 함께 남겨 화면이 캐시 기준 경과를 표시할 수 있게 한다."""
        try:
            summary = ModelScanItem.summary_counts()
            summary['ts'] = time.time()
            summary['mount_hold'] = (ShyniBackend.mount_hold_state()
                                     if ShyniBackend.mount_hold_use() else None)
            P.ModelSetting.set('scan_summary_cache', json.dumps(summary))
        except Exception as e:
            logger.error(f'[Scan] 진행현황 캐시 저장 실패: {e}')

    @staticmethod
    def send_cycle():
        """전송 한 주기 — READY 항목을 게이트 판정 후 shyni로 보내기만 한다.

        확정·폴링은 확인 주기(confirm_cycle)가 맡는다. 이미 전송된 항목은
        건드리지 않는다. 한가한 주기였으면 True를 돌려준다 (수면 연장용)."""
        cycle_started = time.time()
        Task._set_stage('scan_send_stage', 'dispatch')
        # READY 건수를 먼저 센다 — 0건이면 전건 로딩(ORM 객체 생성)을
        # 건너뛴다.
        ready_count = ModelScanItem.count_by_status('READY')
        items = (ModelScanItem.get_list_by_status('READY')
                 if ready_count > 0 else [])
        from .setting_io import get_bool_direct, get_int_direct
        max_scan_count = max(get_int_direct('scan_max_scan_count') or 2, 1)
        # 연동·새로고침 사용 여부는 주기당 한 번만 읽는다 — 항목마다
        # 읽으면 수백 건 주기에서 연결 풀 호출이 그만큼 늘어난다
        # (2026-12-02 풀 고갈 대책). 읽기는 setting_io 직접 읽기 —
        # 프레임워크 get은 호출마다 app_context를 새로 열어 중첩된다
        # (0.9.11).
        shyni_use = get_bool_direct('scan_shyni_use')
        use_vfs_refresh = get_bool_direct('scan_use_vfs_refresh')
        running = Task.running_shyni_count()
        assembling = Task.assembling_shyni_count()
        # 정말 한가한 주기인지 — 실행 중 항목이 있으면 확인 주기가
        # 늦어지면 안 되므로, READY도 실행 중도 없을 때만 한가한 것으로
        # 본다 (수면 연장은 전송 스레드만 — 확인 주기는 늘리지 않는다).
        cycle_idle = (ready_count == 0 and running == 0
                      and assembling == 0)
        pending_groups = Task.running_probe_groups()
        # 마운트 보류 (2단계) — 마운트가 죽어 있으면 이번 주기 전송을 통째로 건너뛴다.
        # 항목은 건드리지 않는다 (파일체크 횟수·전송 오류 횟수 소모 없음).
        # READY가 없을 때는 확인할 것도 없어 비용이 0이다.
        # 기본 설정 '마운트 이상 시 스캔 보류'가 꺼져 있으면 확인하지 않는다 (0.9.13).
        if items:
            if ShyniBackend.mount_hold_skip(items[0].target):
                ShyniBackend.set_mount_hold(True, items[0].target)
                Task._set_stage('scan_send_stage', 'idle')
                return cycle_idle
            ShyniBackend.set_mount_hold(False, None)
        # 디스크·메모리 양보(scan_io_yield_*, scan_mem_yield_*)는 0.9.10에서
        # 제거했다 — 임계에 걸리면 신규 전송이 매 주기 미뤄져 사실상 상시
        # 브레이크였고(2026-12-01 실측: 시간당 32개), 부하 조절은 동시 스캔
        # 수 게이트가 맡는다.
        for item in items:
            dirty = False
            try:
                group = None
                continuation = False
                if item.shyni_status:
                    # 이미 전송된 항목 — 확인 주기가 job 상태를 갱신하면 확정한다
                    continue
                if item.mode not in ('ADD', 'REFRESH', 'REMOVE_FILE', 'REMOVE_FOLDER'):
                    continue
                # 보류 항목은 연동을 켜도 자동 처리하지 않는다 — 보류 해제가 있어야
                # 다시 흐른다 (단, 리셋한 항목은 현행대로 바로 전송한다).
                if getattr(item, 'held', None) and not getattr(item, 'reset_done', None):
                    continue
                # Shyni 연동 사용이 꺼져 있으면 shyni로만 보내지 않는다 (단, 리셋한 항목은 전송한다).
                # 보류될 항목은 아래에서 VFS 새로고침보다 먼저 확정하므로,
                # VFS 새로고침(scan_use_vfs_refresh)은 실제로 전송할 항목만 탄다.
                hold_send = not shyni_use and not getattr(item, 'reset_done', None)
                if not hold_send and running >= max_scan_count:
                    # 동시 스캔 수 제한 — 항목별 직렬 처리.
                    # 단, 실행 중인 스캔과 같은 probe 그룹의 이어지는 ffprobe 데이터은 예외로 통과시킨다.
                    # 데이터는 shyni에서 하나의 job으로 합쳐져 동시 스캔이 늘어나는 게 아니고,
                    # 막으면 probe 조립이 마감(30분)까지 멈추는 상호 대기가 된다.
                    if item.mode == 'ADD' and any(v > 0 for v in pending_groups.values()):
                        group = ShyniBackend.probe_group(item)
                    continuation = bool(group) and pending_groups.get(group['id'], 0) > 0
                    if not continuation:
                        continue
                # 여기서부터 항목이 실제로 바뀌므로 이번 주기 끝에 저장한다.
                # 게이트·보류로 건너뛴 항목까지 매주기 전부 저장하면 쓰기
                # 잠금이 상시 걸려 웹 화면 조회가 함께 멈춘다 (2026-11-11).
                dirty = True
                # 여기까지 통과한 항목만 이번 주기에 실제로 파일을 확인한다.
                # 파일체크는 항목당 한 번만 한다 (사용자 확정 규칙): 보류·게이트
                # 대기로 건너뛴 주기는 세지 않고, 이미 한 번 체크한 항목은 어떤
                # 이유로 다시 진입해도 횟수를 올리지 않는다 — filecheck_count는
                # 1에서 멈춘다. 전송된 항목의 job 확정 확인(probe 조립 대기의
                # 데이터 수신 확인 포함)은 확인 주기가 매 주기 그대로 수행한다.
                if not item.filecheck_count:
                    item.filecheck_count = 1
                if item.filecheck_time is None:
                    item.filecheck_time = datetime.now()
                if hold_send:
                    # 연동이 꺼진 동안 쌓인 항목은 보류로 확정한다 — 나중에 켜도
                    # 자동 처리되지 않고, 보류 해제를 해야 처리가 시작된다.
                    # 보류될 항목은 VFS 새로고침도 하지 않는다 — 새로고침은
                    # 실제로 전송할 항목만 한다 (2026-11-30 설계 수정: 기존에는
                    # 새로고침을 먼저 해서 보류 항목마다 헛된 새로고침이 돌았다).
                    if not getattr(item, 'held', None):
                        item.held = True
                        logger.info(f'[Scan] 보류 확정 (Shyni 연동 꺼짐): item={item.id} {item.target}')
                    continue
                if item.mode == 'ADD' and use_vfs_refresh and not item.vfs_done:
                    # VFS 새로고침은 걸기만 하고 기다리지 않는다 (2026-12-01
                    # 단순화). 종전에는 부모 경로 동기 새로고침 + 대상 job
                    # 완료 폴링까지 전송 앞단에서 기다려, 한 항목의 대기가
                    # 큐 전체와 완료 반영을 같이 멈췄다. 파일이 마운트에
                    # 보일 때까지의 대기는 shyni의 wait(파일 대기 시간)가
                    # 맡는다. 걸기에 실패해도 전송은 진행한다.
                    try:
                        job_id = vfs_refresh_fire(item.target)
                        if job_id is not None:
                            item.vfs_done = True
                            item.vfs_done_time = datetime.now()
                            logger.info(f'[Scan] VFS 새로고침 시작: item={item.id} job={job_id} {item.target}')
                        else:
                            logger.warning(f'[Scan] VFS 새로고침 시작 실패 — 전송은 계속합니다: item={item.id} {item.target}')
                    except Exception as e:
                        logger.error(f'vfs_refresh 시작 실패 — 전송은 계속합니다: {item.target} {e}')
                if continuation:
                    logger.info(f'[Scan] probe 그룹 이어지는 ffprobe 데이터 — 게이트 예외 전송: item={item.id} '
                                f'index={group.get("index")}/{group.get("parts")}')
                if item.mode == 'REFRESH':
                    ShyniBackend.request_refresh(item)
                else:
                    ShyniBackend.request_scan(item)
                if item.shyni_status == 'RUNNING':
                    if group is None and item.mode == 'ADD':
                        group = ShyniBackend.probe_group(item)
                    if group:
                        if continuation:
                            pending_groups[group['id']] -= 1
                        else:
                            pending_groups[group['id']] = max(int(group.get('parts') or 1) - 1, 0)
                    # 이어지는 ffprobe 데이터은 기존 job에 합쳐지므로 동시 스캔 수에 세지 않는다
                    if not continuation:
                        running += 1
                        if assembling:
                            logger.info(f'[Scan] ffprobe 대기 중 예외로 다음 스캔 전송: item={item.id} '
                                        f'(조립 대기 {assembling}건은 동시 스캔 수에서 제외)')
                ShyniBackend.finalize(item)
            except Exception as e:
                logger.error(f"Exception:{str(e)}")
                logger.error(traceback.format_exc())
            finally:
                if dirty:
                    item.save()
        Task._set_stage('scan_send_stage', 'idle')
        cycle_sec = time.time() - cycle_started
        if cycle_sec > 90:
            # 주기가 비정상적으로 길면 다음 정체 때 위치를 가늠할 수 있게 남긴다
            logger.warning(f'[Scan] 전송 주기 장기 실행: {cycle_sec:.0f}초')
        return cycle_idle

    @staticmethod
    def send_thread_function():
        # 빈 큐가 이어진 횟수 — 수면 구간에서 주기를 늘리는 데 쓴다.
        empty_streak = 0
        while True:
            cycle_idle = False
            try:
                cycle_idle = Task.send_cycle()
            except Exception as e:
                logger.error(f"Exception:{str(e)}")
                logger.error(traceback.format_exc())
            # 수면 구간 — 주기 작업에서 예외가 나도 수면은 건너뛰지 않는다
            # (건너뛰면 주기가 쉴 새 없이 돌아 부하가 된다)
            interval = Task._sleep_interval()
            # 빈 큐 완화 — 한가한 주기가 이어지면 수면을 기본 주기의
            # 배수로 늘려 최대 5분까지만 쉰다. 처리할 항목이나 실행 중
            # 항목이 보이면 다음 수면부터 바로 기본 주기로 돌아온다.
            if cycle_idle:
                empty_streak += 1
            else:
                empty_streak = 0
            if empty_streak > 0 and interval < 300:
                interval = min(interval * (empty_streak + 1), 300)
            Task._sleep_sliced(interval)

    @staticmethod
    def confirm_cycle():
        """확인 한 주기 — 끝난 항목을 확정하고 진행현황 캐시를 갱신한다.

        전송 주기와 독립으로 돌아, 전송이 아무리 느려도 완료 반영이
        멈추지 않는다."""
        cycle_started = time.time()
        # 종료 상태가 찍혔는데 확정되지 않은 항목부터 마감한다 — 웹훅이
        # shyni_status를 종료 상태로 바꿔 둔 항목은 poll_running의 조회
        # 대상(RUNNING)이 아니라, 종전에는 전송 루프가 READY를 돌며
        # finalize로 마감했다. 확인 주기가 그 역할을 맡는다.
        Task._set_stage('scan_cycle_stage', 'finalize_waiting')
        ShyniBackend.finalize_waiting()
        # 샤이니 job 상태 확정 — 주기당 1회 폴링
        Task._set_stage('scan_cycle_stage', 'poll_running')
        ShyniBackend.poll_running()
        # shyni API 자동 재시작 검사 (0.9.19) — 방아쇠·가드·발동을
        # 한 번에 본다. 여기서 예외가 나도 확인 주기는 계속 간다.
        Task._set_stage('scan_cycle_stage', 'api_auto_restart')
        try:
            from . import shyni_api
            shyni_api.check_auto_restart()
        except Exception as e:
            logger.error(f'[Scan] API 자동 재시작 검사 실패: {e}')
        # 완료됐는데 앨범 정보가 없는 기존 항목의 메타 정보 갱신 (주기당 소수만)
        Task._set_stage('scan_cycle_stage', 'backfill')
        ShyniBackend.backfill_meta_notes()
        Task.save_summary_cache()
        Task._set_stage('scan_cycle_stage', 'idle')
        cycle_sec = time.time() - cycle_started
        if cycle_sec > 90:
            logger.warning(f'[Scan] 확인 주기 장기 실행: {cycle_sec:.0f}초')

    @staticmethod
    def confirm_thread_function():
        while True:
            try:
                Task.confirm_cycle()
            except Exception as e:
                logger.error(f"Exception:{str(e)}")
                logger.error(traceback.format_exc())
            # 확인 주기의 수면은 늘리지 않는다 — 완료 반영이 늦어지면
            # 안 되기 때문이다. 예외가 나도 수면은 건너뛰지 않는다.
            Task._sleep_sliced(Task._sleep_interval())
