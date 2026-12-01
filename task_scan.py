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

    # 디스크 양보 임계값 기본값 — /proc/pressure/io의 full avg10(%)이 이 값 이상이면
    # 신규 전송을 한 주기 미룬다. FF 웹이 10초 넘게 늦어졌던 사고 때 실측이
    # 60%였고, 평소 스캔 부하에서는 그 아래에 머무는 값으로 잡았다.
    # 실제 값은 설정(scan_io_yield_threshold)에서 읽는다. 기본값 40.
    IO_YIELD_THRESHOLD_DEFAULT = 40.0

    # 메모리 양보 임계값 기본값 (MB) — 스왑 사용량이 이 값 이상이면 신규 전송을
    # 한 주기 미룬다. 2026-11-22 실측: 스왑 2.1GB에서 실패가 시작되고
    # 2.7GB에서 분석이 멈춰 201건이 ANALYZE_TIMEOUT으로 실패했다.
    # 실제 값은 설정(scan_mem_yield_threshold)에서 읽는다. 기본값 2048.
    MEM_YIELD_THRESHOLD_DEFAULT = 2048

    # 양보 굶김 방지 상한(초) — 디스크·메모리 양보가 이 시간 이상 전송을
    # 막고 있으면 한 주기는 양보를 무시하고 전송한다. 2026-12-01 실측:
    # io pressure가 임계 위에 머무는 동안 전송이 매 주기 미뤄져 시간당
    # 32개까지 떨어졌고, 사람이 직접 양보를 꺼야 풀렸다.
    YIELD_OVERRIDE_SEC = 1800

    @staticmethod
    def _io_pressure_full_avg10():
        """디스크 대기 pressure의 full avg10(%) — 읽지 못하면 None.

        컨테이너 안에서 읽어도 호스트 전체 값이다 (pressure는 네임스페이스로
        나뉘지 않는다). full은 모든 스레드가 멈춰 있던 비율이라, 디스크가
        포화해 다른 작업까지 줄 서는 정도를 그대로 보여 준다."""
        try:
            with open('/proc/pressure/io') as f:
                for line in f:
                    if line.startswith('full'):
                        for part in line.split():
                            if part.startswith('avg10='):
                                return float(part.split('=', 1)[1])
        except Exception:
            pass
        return None

    @staticmethod
    def _swap_used_mb():
        """스왑 사용량(MB) — /proc/meminfo의 SwapTotal - SwapFree.

        스왑이 늘어난다는 건 메모리가 부족해 디스크를 쓰고 있다는 뜻이다.
        컨테이너 안에서 읽어도 호스트 전체 값이다 (meminfo는 네임스페이스로
        나뉘지 않는다). 읽지 못하면 None."""
        try:
            total = free = None
            with open('/proc/meminfo') as f:
                for line in f:
                    if line.startswith('SwapTotal:'):
                        total = int(line.split()[1])  # kB
                    elif line.startswith('SwapFree:'):
                        free = int(line.split()[1])  # kB
                    if total is not None and free is not None:
                        break
            if total is None or free is None:
                return None
            return (total - free) / 1024.0
        except Exception:
            return None

    @staticmethod
    def _set_stage(setting_key, stage):
        """현재 주기 단계를 기록한다 — 느려졌을 때 어느 단계인지 화면·
        로그에서 바로 알 수 있게 설정에도 남긴다. 판정에는 쓰지 않는다."""
        try:
            P.ModelSetting.set(setting_key,
                               json.dumps({'stage': stage, 'ts': time.time()}))
        except Exception:
            pass

    @staticmethod
    def _yield_block_since():
        """양보가 전송을 막기 시작한 시각(epoch) — 없으면 None."""
        try:
            v = P.ModelSetting.get('scan_yield_block_since')
            return float(v) if v else None
        except Exception:
            return None

    @staticmethod
    def _set_yield_block_since(value):
        try:
            P.ModelSetting.set('scan_yield_block_since',
                               '' if value is None else str(value))
        except Exception:
            pass

    @staticmethod
    def _yield_override_decision(since, now, blocked_now):
        """양보 굶김 방지 판정 — (이번 주기 양보 무시 여부, 새 시작 시각).

        - 막고 있지 않으면: (False, None) — 기록을 지운다
        - 막기 시작했으면: (False, now) — 잰 시각을 남긴다
        - 상한 미만으로 막는 중: (False, since) — 그대로 둔다
        - 상한 이상 막는 중: (True, now) — 이번 주기는 전송하고,
          다음 막힘부터 다시 잰다 (양보가 계속돼도 30분마다 한 주기씩은 흐른다)
        """
        if not blocked_now:
            return False, None
        if since is None:
            return False, now
        if now - since >= Task.YIELD_OVERRIDE_SEC:
            return True, now
        return False, since

    @staticmethod
    def _sleep_interval():
        """주기 수면(초) — 설정값이 비면 None이 와서 스레드가 죽으므로
        기본값(60초)으로 채우고 최소 5초는 쉰다."""
        try:
            return max(P.ModelSetting.get_int(f"{name}_filecheck_thread_interval") or 60, 5)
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
        # analyze 대기 시간(scan_analyze_wait_min)을 넘겨 실행 중인 항목도 세지 않는다 —
        # analyze 단계에서 멈춘 job이 슬롯을 계속 차지하면 큐 전체가 막힌다.
        # 항목 자체의 상태는 바꾸지 않고 게이트 계산에서만 빼며, shyni가 스캔을
        # 끝내면 폴링이 확정해 정상적으로 완료 처리된다.
        # 설정값이 0이면 이 제외를 하지 않는다 (기능 끔).
        # REFRESH 등록 대기(refresh-scan:)는 실제 등록 스캔이 도는 구간을 포함하므로
        # 종전대로 계속 센다.
        # get_int은 값이 비면 None을 돌려준다 — 0은 '기능 끔'이라 의미가 있어
        # or 기본값이 아니라 None일 때만 기본값(5분)으로 채운다
        wait_min = P.ModelSetting.get_int('scan_analyze_wait_min')
        if wait_min is None:
            wait_min = 5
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
        max_scan_count = max(P.ModelSetting.get_int('scan_max_scan_count') or 2, 1)
        running = Task.running_shyni_count()
        assembling = Task.assembling_shyni_count()
        # 정말 한가한 주기인지 — 실행 중 항목이 있으면 확인 주기가
        # 늦어지면 안 되므로, READY도 실행 중도 없을 때만 한가한 것으로
        # 본다 (수면 연장은 전송 스레드만 — 확인 주기는 늘리지 않는다).
        cycle_idle = (ready_count == 0 and running == 0
                      and assembling == 0)
        pending_groups = Task.running_probe_groups()
        # 디스크 양보 판단은 주기당 한 번만 한다 — 켜져 있을 때만 읽는다
        io_pressure = (Task._io_pressure_full_avg10()
                       if P.ModelSetting.get_bool('scan_io_yield_use') else None)
        io_threshold = P.ModelSetting.get_int('scan_io_yield_threshold') or Task.IO_YIELD_THRESHOLD_DEFAULT
        io_yield = io_pressure is not None and io_pressure >= io_threshold
        if io_yield:
            logger.info(f'[Scan] 디스크 대기가 높아 신규 전송을 한 주기 미룹니다 '
                        f'(io pressure full avg10={io_pressure:.0f}% >= {io_threshold:.0f}%)')
        # 메모리 양보 판단도 주기당 한 번만 한다 — 켜져 있을 때만 읽는다
        swap_used = (Task._swap_used_mb()
                     if P.ModelSetting.get_bool('scan_mem_yield_use') else None)
        mem_threshold = P.ModelSetting.get_int('scan_mem_yield_threshold') or Task.MEM_YIELD_THRESHOLD_DEFAULT
        mem_yield = swap_used is not None and swap_used >= mem_threshold
        if mem_yield:
            logger.info(f'[Scan] 스왑 사용량이 많아 신규 전송을 한 주기 미룹니다 '
                        f'(swap 사용량={swap_used:.0f}MB >= {mem_threshold}MB)')
        # 양보 굶김 방지 — 양보가 상한 시간 이상 전송을 막고 있으면 이번
        # 주기는 양보를 무시한다. 막는 중이 아니면 시작 시각 기록을 지운다.
        blocked_now = ((io_yield or mem_yield) and ready_count > 0
                       and running < max_scan_count)
        since = Task._yield_block_since()
        override, new_since = Task._yield_override_decision(
            since, time.time(), blocked_now)
        if new_since != since:
            Task._set_yield_block_since(new_since)
        if override:
            logger.warning(f'[Scan] 양보가 {Task.YIELD_OVERRIDE_SEC // 60}분 이상 이어져 '
                           f'이번 주기는 전송합니다 (미전송 {ready_count}건)')
            io_yield = False
            mem_yield = False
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
                hold_send = not P.ModelSetting.get_bool('scan_shyni_use') and not getattr(item, 'reset_done', None)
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
                # 디스크 양보 — 대기가 높으면 신규 전송만 한 주기 미룬다.
                # 게이트 대기와 마찬가지로 파일체크 횟수는 올리지 않고,
                # 이미 전송된 항목의 확정과 probe 이어지는 데이터는 막지 않는다.
                if io_yield and not hold_send and not continuation:
                    continue
                # 메모리 양보 — 스왑 사용량이 많으면 신규 전송만 한 주기 미룬다.
                # 디스크 양보와 독립으로 동작하며, 같은 방식으로 확정과
                # probe 이어지는 데이터는 막지 않는다.
                if mem_yield and not hold_send and not continuation:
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
                if item.mode == 'ADD' and P.ModelSetting.get_bool('scan_use_vfs_refresh') and not item.vfs_done:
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
        # 분석시간 초과로 실패 표시한 항목의 뒤늦은 종료 확인 (주기당 소수만)
        Task._set_stage('scan_cycle_stage', 'poll_late')
        ShyniBackend.poll_late_completions()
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
