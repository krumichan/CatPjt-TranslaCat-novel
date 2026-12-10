package jp.co.translacat.novel;

import jp.co.translacat.novel.application.FairAiScheduler;
import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.assertj.core.api.Assertions.*;

class FairAiSchedulerTest {
    // 계측 중인 작업을 모두 잡아 둔 상태에서 회차별 5개와 전역 10개 제한이 동시에 적용되는지 검증한다.
    @Test
    void perEpisodeLimitsAndGlobalTenDoNotHideTwoSlotExecution() throws Exception {
        try (var scheduler = new FairAiScheduler(10, 200)) {
            var release = new CountDownLatch(1);
            var started = new CountDownLatch(10);
            AtomicInteger active = new AtomicInteger(), max = new AtomicInteger();
            var jobs = new ArrayList<Future<Integer>>();

            // 두 회차에 각 제한보다 많은 작업을 넣는다. 먼저 시작한 작업은 래치로 멈춰 실제 동시 실행 수를 센다.
            for (int episode = 0; episode < 2; episode++) {
                for (int chunk = 0; chunk < 10; chunk++) {
                    jobs.add(scheduler.submit("e" + episode, 5, deadline(), wait -> {}, () -> {
                        int value = active.incrementAndGet();
                        max.accumulateAndGet(value, Math::max);
                        started.countDown();
                        release.await(2, TimeUnit.SECONDS);
                        active.decrementAndGet();
                        return value;
                    }));
                }
            }

            // 래치를 풀기 전에 각 회차의 활성 수를 확인해야 먼저 끝난 작업 때문에 제한값을 놓치지 않는다.
            assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(max.get()).isEqualTo(10);
            assertThat(scheduler.activeFor("e0")).isEqualTo(5);
            assertThat(scheduler.activeFor("e1")).isEqualTo(5);
            release.countDown();
            for (Future<Integer> job : jobs)
                job.get(3, TimeUnit.SECONDS);
            assertThat(scheduler.maximumObserved()).isEqualTo(10);
        }
    }

    // 슬롯이 하나일 때 새 회차를 긴 회차의 대기열 사이에 배정하고, 취소된 요청은 실행하지 않는지 검증한다.
    @Test
    void roundRobinDoesNotLetLongEpisodeStarveNewEpisodeAndCancellationDoesNotStartPaidWork() throws Exception {
        try (var scheduler = new FairAiScheduler(1, 6)) {
            var release = new CountDownLatch(1);
            List<String> order = new CopyOnWriteArrayList<>();
            var running = scheduler.submit("long", 1, deadline(), wait -> {}, () -> {
                release.await();
                order.add("first");
                return 0;
            });

            // 첫 작업이 슬롯을 점유한 동안 긴 회차, 짧은 회차, 취소할 회차를 순서대로 대기시킨다.
            var a = scheduler.submit("long", 1, deadline(), wait -> {}, () -> {
                order.add("a");
                return 1;
            });
            var b = scheduler.submit("long", 1, deadline(), wait -> {}, () -> {
                order.add("b");
                return 2;
            });
            var shortJob = scheduler.submit("short", 1, deadline(), wait -> {}, () -> {
                order.add("short");
                return 3;
            });
            var canceled = scheduler.submit("cancel", 1, deadline(),
                    wait -> {}, () -> { throw new AssertionError("Canceled queued request must not call provider"); });

            // 작업이 대기 중일 때 취소를 확정한 뒤 슬롯을 비우고 실제 실행 순서를 확인한다.
            assertThat(canceled.cancel(true)).isTrue();
            release.countDown();
            running.get(2, TimeUnit.SECONDS);
            a.get(2, TimeUnit.SECONDS);
            b.get(2, TimeUnit.SECONDS);
            shortJob.get(2, TimeUnit.SECONDS);
            assertThat(order.indexOf("short")).isLessThan(order.indexOf("b"));
        }
    }

    // 실행 1개·대기 1개가 찬 상태에서 새 요청은 거절되고, 슬롯을 기다리다 만료된 요청도 실행되지 않는지 검증한다.
    @Test
    void queueIsBoundedAndExpiredRequestsNeverStartProvider() throws Exception {
        try (var scheduler = new FairAiScheduler(1, 1)) {
            var release = new CountDownLatch(1);
            var active = scheduler.submit("a", 1, deadline(), wait -> {}, () -> {
                release.await();
                return 1;
            });

            // 유일한 슬롯이 찬 상태에서 만료 시간이 짧은 작업으로 대기열을 채운 뒤 다음 제출을 거절하는지 확인한다.
            var expired = scheduler.submit("b", 1, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(20),
                    wait -> {}, () -> { throw new AssertionError(); });
            assertThatThrownBy(() -> scheduler.submit("c", 1, deadline(), wait -> {}, () -> 1))
                    .hasMessage("AI_QUEUE_FULL");

            // 대기 작업의 기한이 지난 뒤에만 슬롯을 비워, 실행 전 만료가 실패 원인임을 확인한다.
            Thread.sleep(40);
            release.countDown();
            active.get(2, TimeUnit.SECONDS);
            assertThatThrownBy(() -> expired.get(2, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(jp.co.translacat.novel.domain.NovelProblem.class);
        }
    }

    // 번역이 슬롯을 사용 중일 때 즉시 음성 요청은 거절되고 번역이 끝난 뒤에도 실행되지 않는지 검증한다.
    @Test
    void pausedAudioCannotLeaveDeferredGenerationBehindBusyTranslation() throws Exception {
        try (var scheduler = new FairAiScheduler(1, 4)) {
            var release = new CountDownLatch(1);
            var translation = scheduler.submit("episode", 1, deadline(), wait -> {}, () -> {
                release.await();
                return 1;
            });

            // 번역을 끝내기 전에 음성을 요청해 지연 실행으로 바뀔 수 있는 상황을 재현한다.
            AtomicInteger speech = new AtomicInteger();
            assertThatThrownBy(
                    () -> scheduler.submitImmediate("audio", 2, deadline(), wait -> {}, speech::incrementAndGet))
                    .hasMessage("AUDIO_QUEUE_FULL");

            // 번역으로 잡아 둔 슬롯을 비운 뒤에도 음성 작업이 호출되지 않았는지 확인한다.
            release.countDown();
            translation.get(2, TimeUnit.SECONDS);
            assertThat(speech.get()).isZero();
        }
    }

    // 동시성 자체를 검증하는 테스트가 기본 기한에 걸리지 않도록 단조 시계 기준 10초 뒤를 반환한다.
    private long deadline() {
        return System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    }

    // 카탈로그 요청이 50개 대기해도 복구 슬롯 하나를 확보하고, 대기 중 취소된 목록 작업은 실행되지 않는지 검증한다.
    @Test
    void fiftyCatalogItemsLeaveRepairSlotAndCancelledCatalogNeverDispatches() throws Exception {
        try (var scheduler = new FairAiScheduler(4, 100)) {
            var release = new CountDownLatch(1);
            var entered = new CountDownLatch(3);
            List<Future<Integer>> catalog = new ArrayList<>();
            AtomicInteger calls = new AtomicInteger();

            // 실행을 먼저 시작한 카탈로그 작업을 해제하지 않아 복구 요청 시에도 슬롯 점유 상태를 유지한다.
            for (int i = 0; i < 50; i++)
                catalog.add(scheduler.submitCatalog("list", 4, deadline(), ignored -> {}, () -> {
                    calls.incrementAndGet();
                    entered.countDown();
                    release.await();
                    return 1;
                }));

            // 세 작업이 실제로 실행 중인 상태에서 빈 슬롯으로 복구가 완료되는지 확인한다.
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(
                    scheduler.submitRepair("reader-hole", deadline(), ignored -> {}, () -> 20).get(1, TimeUnit.SECONDS))
                    .isEqualTo(20);

            // 대기 작업을 먼저 취소하고 활성 작업을 풀어야 취소 이후 공급자 호출 수를 비교할 수 있다.
            for (int i = 3; i < 50; i++)
                catalog.get(i).cancel(false);
            release.countDown();
            for (int i = 0; i < 3; i++)
                catalog.get(i).get(2, TimeUnit.SECONDS);
            assertThat(calls.get()).isEqualTo(3);
            assertThat(scheduler.maximumObserved()).isEqualTo(4);
        }
    }

    // 연속 복구 요청 사이에서 일반 요청이 복구 세 건 뒤에 실행되어 기아 상태를 피하는지 검증한다.
    @Test
    void continuousRepairQueueYieldsToNormalWorkAfterThreeStarts() throws Exception {
        try (var scheduler = new FairAiScheduler(1, 30)) {
            var release = new CountDownLatch(1);
            var active = scheduler.submit("hold", 1, deadline(), ignored -> {}, () -> {
                release.await();
                return 0;
            });

            // 슬롯을 점유한 상태로 일반 작업과 복구 작업을 모두 올려, 첫 실행 시점부터 두 큐가 경쟁하게 한다.
            List<String> order = new CopyOnWriteArrayList<>();
            List<Future<Integer>> tasks = new ArrayList<>();
            tasks.add(scheduler.submit("normal", 1, deadline(), ignored -> {}, () -> {
                order.add("normal");
                return 0;
            }));
            for (int i = 0; i < 8; i++)
                tasks.add(scheduler.submitRepair("r" + i, deadline(), ignored -> {}, () -> {
                    order.add("repair");
                    return 0;
                }));

            // 제출을 모두 마친 뒤 슬롯을 열고 전체 완료를 기다려 실행 순서를 확정한다.
            release.countDown();
            active.get();
            for (var task : tasks)
                task.get(2, TimeUnit.SECONDS);
            assertThat(order.indexOf("normal")).isEqualTo(3);
        }
    }
}
