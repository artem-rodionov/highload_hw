package ru.itmo.ratelimiter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class RateLimiterTest {
    String HOST = "localhost";
    String PORT = "6379";


    @Test
    public void SmokeTest() {
        int maxLimit = 10;
        int expire = 60;
        String key = "aboba";
        RateLimiter limiter = new RateLimiter(HOST, PORT, maxLimit, expire);
        limiter.clean();

        for (int i = 0; i < maxLimit; i++) {
            assertFalse(limiter.requestIsLimited(key));
        }
        assertTrue(limiter.requestIsLimited(key));
    }

    @Test
    public void SmokeTest_DifferentKeys() {
        int maxLimit = 10;
        int expire = 60;
        String key1 = "boba";
        String key2 = "biba";
        RateLimiter limiter = new RateLimiter(HOST, PORT, maxLimit, expire);
        limiter.clean();

        for (int i = 0; i < maxLimit; i++) {
            assertFalse(limiter.requestIsLimited(key1));
        }
        for (int i = 0; i < maxLimit; i++) {
            assertFalse(limiter.requestIsLimited(key2));
        }
        assertTrue(limiter.requestIsLimited(key1));
        assertTrue(limiter.requestIsLimited(key2));
    }

    @Test
    public void Test_AfterMaxTTLExpired() {
        int maxLimit = 10;
        int expire = 5;
        String key = "aboba";
        RateLimiter limiter = new RateLimiter(HOST, PORT, maxLimit, expire);
        limiter.clean();

        for (int i = 0; i < maxLimit; i++) {
            assertFalse(limiter.requestIsLimited(key));
        }
        assertTrue(limiter.requestIsLimited(key));
        try {
            Thread.sleep(expire * 1000 + 100);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        assertFalse(limiter.requestIsLimited(key));
    }

    @Test
    public void Test_Concurrent() {
        int maxLimit = 30;
        int expire = 10;
        int threads = 100;
        String key = "aboba";
        RateLimiter limiter = new RateLimiter(HOST, PORT, maxLimit, expire);
        limiter.clean();

        ExecutorService service = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(threads);
        AtomicInteger counter = new AtomicInteger();

        for (int i = 0; i < threads; i++) {
            service.execute(new Runnable() {
                @Override
                public void run() {
                    if (!limiter.requestIsLimited(key)) {
                        counter.incrementAndGet();
                    }
                    latch.countDown();
                }
            });
        }

        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }

        assertEquals(maxLimit, counter.get());
    }

    @Test
    public void Test_BigConcurrent() {
        int maxLimit = 10000;
        int expire = 10;
        int threads = 10;
        int iterations = 10000;
        String key = "aboba";
        RateLimiter limiter = new RateLimiter(HOST, PORT, maxLimit, expire);
        limiter.clean();

        ExecutorService service = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(threads);
        AtomicInteger counter = new AtomicInteger();

        for (int i = 0; i < threads; i++) {
            service.execute(new Runnable() {
                @Override
                public void run() {
                    for (int j = 0; j < iterations; j++) {
                        if (!limiter.requestIsLimited(key)) {
                            counter.incrementAndGet();
                        }
                    }
                    latch.countDown();
                }
            });
        }

        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }

        assertEquals(maxLimit, counter.get());
    }

}