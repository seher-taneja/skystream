package dev.skystream.api.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class SingleFlightTest {

    @Test
    void many_simultaneous_callers_cause_one_load_and_all_get_its_result() throws Exception {
        SingleFlight flight = new SingleFlight();
        int callers = 30;
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch started = new CountDownLatch(callers);
        CountDownLatch release = new CountDownLatch(1);

        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<String>> results = new ArrayList<>();
            for (int i = 0; i < callers; i++) {
                results.add(pool.submit(() -> {
                    started.countDown();
                    return flight.run("key", () -> {
                        loads.incrementAndGet();
                        try {
                            release.await(); // the load stays "in the database" until released
                        } catch (InterruptedException e) {
                            throw new IllegalStateException(e);
                        }
                        return "value";
                    });
                }));
            }
            started.await();
            Thread.sleep(200); // let every caller reach the flight and either lead or wait
            release.countDown();
            for (Future<String> f : results) {
                assertThat(f.get()).isEqualTo("value");
            }
        }
        assertThat(loads.get()).isEqualTo(1);
    }

    @Test
    void a_failed_load_reaches_the_waiters_and_the_next_call_loads_again() throws Exception {
        SingleFlight flight = new SingleFlight();
        assertThatThrownBy(() -> flight.run("k", () -> {
            throw new IllegalStateException("database down");
        })).isInstanceOf(IllegalStateException.class).hasMessageContaining("database down");
        // the failure is not remembered
        assertThat(flight.run("k", () -> "second try")).isEqualTo("second try");
    }

    @Test
    void different_keys_do_not_wait_for_each_other() {
        SingleFlight flight = new SingleFlight();
        // the inner call is for another key, so it runs its own loader instead of waiting
        String outer = flight.run("a", () -> flight.run("b", () -> "inner") + "+outer");
        assertThat(outer).isEqualTo("inner+outer");
    }

    @Test
    void after_a_load_finishes_the_key_is_free_again() {
        SingleFlight flight = new SingleFlight();
        AtomicInteger loads = new AtomicInteger();
        flight.run("k", loads::incrementAndGet);
        flight.run("k", loads::incrementAndGet);
        assertThat(loads.get()).isEqualTo(2);
    }
}
