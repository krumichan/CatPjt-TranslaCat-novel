package jp.co.translacat.novel.application;

import jakarta.annotation.PreDestroy;
import jp.co.translacat.novel.domain.NovelProblem;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;

/** Novel 번역/음성이 공유하는 유한 대기열. 회차별 상한과 프로세스 전체 상한을 따로 적용한다. */
@Component
public final class FairAiScheduler implements AutoCloseable {
    private final int globalLimit;
    private final int queueLimit;
    private final ExecutorService workers;
    private final Map<String, Group> groups = new HashMap<>();
    private final ArrayDeque<String> rotation = new ArrayDeque<>();
    private int active;
    private int waiting;
    private int maximum;
    private int catalogActive;
    private int repairBurst;
    private boolean closed;
    private enum Priority { REPAIR, NORMAL, CATALOG }

    @Autowired
    public FairAiScheduler(@Value("${novel.ai.global-concurrency:10}") int globalLimit,
            @Value("${novel.ai.queue-capacity:256}") int queueLimit) {
        if (globalLimit < 1 || globalLimit > 10 || queueLimit < 1 || queueLimit > 4096) {
            throw new IllegalArgumentException("AI_SCHEDULER_CONFIGURATION_INVALID");
        }
        this.globalLimit = globalLimit;
        this.queueLimit = queueLimit;
        this.workers = Executors.newFixedThreadPool(globalLimit, Thread.ofPlatform().daemon().factory());
    }

    private static final class Group {
        int active;
        final ArrayDeque<Work<?>> queue = new ArrayDeque<>();
    }

    private final class Work<T> extends FutureTask<T> {
        final String group;
        final int limit;
        final long deadline;
        final long enqueuedAt = System.nanoTime();
        final LongConsumer onStart;
        final Priority priority;
        boolean dispatched;
        Work(String group, int limit, long deadline, LongConsumer onStart, Callable<T> action, Priority priority) {
            super(action);
            this.group = group;
            this.limit = limit;
            this.deadline = deadline;
            this.onStart = onStart;
            this.priority = priority;
        }
        void expire() {
            setException(new NovelProblem("JOB_DEADLINE_EXCEEDED", 504));
        }
        /**
         * 대기 상태에서 완료되거나 취소된 작업을 대기열에서 제거한다.
         * 이미 워커에 넘긴 작업의 실행 슬롯은 실제 실행이 끝난 뒤 워커가 반납한다.
         */
        @Override
        protected void done() {
            // 취소된 실제 HTTP가 아직 종료 중이면 active 슬롯은 worker finally까지 유지한다.
            synchronized (FairAiScheduler.this) {
                Group state = groups.get(group);
                if (!dispatched && state != null && state.queue.remove(this)) {
                    waiting--;
                    removeEmpty(group, state);
                    drain();
                }
            }
        }
    }

    public synchronized<T> Future<T> submit(
            String groupId, int perEpisodeLimit, long deadline, LongConsumer onStart, Callable<T> action) {
        return enqueue(groupId, perEpisodeLimit, deadline, onStart, action, Priority.NORMAL);
    }

    public synchronized<T> Future<T> submitCatalog(
            String groupId, int limit, long deadline, LongConsumer onStart, Callable<T> action) {
        return enqueue("catalog:" + groupId, Math.min(4, limit), deadline, onStart, action, Priority.CATALOG);
    }

    public synchronized<T> Future<T> submitRepair(
            String groupId, long deadline, LongConsumer onStart, Callable<T> action) {
        return enqueue("repair:" + groupId, 1, deadline, onStart, action, Priority.REPAIR);
    }

    // 스케줄러 모니터를 보유한 호출자가 요청의 그룹·우선순위·기한을 검사하고 실행 또는 대기할 Future를 생성한다.
    // 스케줄러가 닫혔거나 우선순위별 대기 한도를 초과하면 작업을 등록하지 않고 오류를 반환한다.
    private <T> Future<T> enqueue(String groupId, int perEpisodeLimit, long deadline, LongConsumer onStart,
            Callable<T> action, Priority priority) {
        if (closed)
            throw new NovelProblem("AI_SCHEDULER_CLOSED", 503);
        if (groupId == null || groupId.isBlank() || perEpisodeLimit < 1 || perEpisodeLimit > 10) {
            throw new IllegalArgumentException("AI_SCHEDULER_REQUEST_INVALID");
        }

        // 일반 접수의 대기 한도를 별도로 검사해 복구 작업이 들어올 여유를 보존한다.
        int admissionLimit =
                priority == Priority.REPAIR ? queueLimit : Math.max(1, queueLimit - Math.min(4, queueLimit / 4));
        if (waiting >= admissionLimit)
            throw new NovelProblem("AI_QUEUE_FULL", 429, true, 1000);

        // 접수가 확정된 뒤에만 그룹을 순환 목록에 넣고, 당장 사용할 슬롯이 있는지 확인한다.
        Group group = groups.computeIfAbsent(groupId, ignored -> new Group());
        Work<T> work = new Work<>(groupId, perEpisodeLimit, deadline, onStart, action, priority);
        if (group.queue.isEmpty())
            rotation.addLast(groupId);
        group.queue.addLast(work);
        waiting++;
        drain();
        return work;
    }

    public synchronized<T> Future<T> submitImmediate(
            String groupId, int perEpisodeLimit, long deadline, LongConsumer onStart, Callable<T> action) {
        // 음성 요청을 대기열에 남겨 pause/이동 뒤 새 합성을 시작하지 않는다.
        if (closed || active >= globalLimit || waiting > 0 || activeFor(groupId) >= perEpisodeLimit) {
            throw new NovelProblem("AUDIO_QUEUE_FULL", 429, true, 1000);
        }
        return submit(groupId, perEpisodeLimit, deadline, onStart, action);
    }

    // 모니터를 보유한 상태에서 전체 및 그룹 실행 한도가 허용하는 작업을 순환 배정한다.
    // 취소·만료 항목은 공급자 호출 전에 제거하며, 배정 이후 슬롯 반납은 워커의 종료 처리에서 관리한다.
    private void drain() {
        int skipped = 0;
        while (!closed && active < globalLimit && !rotation.isEmpty() && skipped < rotation.size()) {
            // 최대 세 번의 복구 우선 실행 뒤 일반 작업에도 차례를 준다. 목록은 한 슬롯을 점유하지 않는다.
            String preferred = rotation.stream()
                                       .filter(id -> {
                                           var g = groups.get(id);
                                           var w = g.queue.peekFirst();
                                           return g.active < w.limit
                                                   && (w.priority != Priority.CATALOG
                                                           || catalogActive < Math.max(1, globalLimit - 1))
                                                   && (repairBurst < 3 ? w.priority == Priority.REPAIR
                                                                       : w.priority != Priority.REPAIR);
                                       })
                                       .findFirst()
                                       .orElse(null);
            if (preferred != null) {
                rotation.remove(preferred);
                rotation.addFirst(preferred);
            }
            String id = rotation.removeFirst();
            Group group = groups.get(id);
            Work<?> work = group.queue.peekFirst();
            if (group.active >= work.limit
                    || work.priority == Priority.CATALOG
                            && catalogActive >= Math.max(1, globalLimit - 1)) {
                rotation.addLast(id);
                skipped++;
                continue;
            }

            // 해당 그룹이 실행 가능한 경우에만 대기를 하나 줄이고, 공급자 슬롯을 사용하기 전 만료 여부를 확인한다.
            group.queue.removeFirst();
            waiting--;
            work.dispatched = true;
            if (!group.queue.isEmpty())
                rotation.addLast(id);
            if (work.deadline <= System.nanoTime() || work.isCancelled()) {
                if (!work.isDone())
                    work.expire();
                removeEmpty(id, group);
                skipped = 0;
                continue;
            }

            // 실제 배정 직전에 두 실행 카운터를 올려 같은 모니터에서 뒤따르는 배정이 제한을 넘지 않게 한다.
            group.active++;
            active++;
            maximum = Math.max(maximum, active);
            skipped = 0;
            if (work.priority == Priority.CATALOG)
                catalogActive++;
            repairBurst = work.priority == Priority.REPAIR ? repairBurst + 1 : 0;

            // 워커에서 실행 직전의 기한을 다시 보고, 실제 종료 시에만 다음 대기 작업이 슬롯을 사용할 수 있게 한다.
            workers.execute(() -> {
                try {
                    if (work.deadline <= System.nanoTime())
                        work.expire();
                    else {
                        work.onStart.accept(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - work.enqueuedAt));
                        work.run();
                    }
                } finally {
                    synchronized (FairAiScheduler.this) {
                        active--;
                        group.active--;
                        if (work.priority == Priority.CATALOG)
                            catalogActive--;
                        removeEmpty(id, group);
                        drain();
                    }
                }
            });
        }
    }

    private void removeEmpty(String id, Group group) {
        if (group.queue.isEmpty())
            rotation.remove(id);
        if (group.active == 0 && group.queue.isEmpty())
            groups.remove(id, group);
    }

    public synchronized int activeFor(String id) {
        return groups.containsKey(id) ? groups.get(id).active : 0;
    }
    public synchronized int maximumObserved() {
        return maximum;
    }
    public int globalLimit() {
        return globalLimit;
    }

    /**
     * 새 실행 접수를 막고 대기한 작업을 취소한 뒤 작업자 종료를 요청한다.
     * 실행 중인 작업의 실제 완료는 각 작업자의 인터럽트 처리와 종료 경로를 따른다.
     */
    @Override
    @PreDestroy
    public synchronized void close() {
        closed = true;

        // 취소 콜백이 대기열을 수정하므로 취소 전에 현재 항목을 사본으로 고정한다.
        var queued = groups.values().stream().flatMap(g -> g.queue.stream()).toList();
        queued.forEach(task -> task.cancel(true));
        workers.shutdownNow();
    }
}
