package ru.itmo.highload.producer.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import ru.itmo.highload.common.Event;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Component
@Slf4j
public class EventScheduler implements SmartLifecycle {

    private final int delayMs;
    private volatile boolean running;
    private final EventGenerator generator;
    private final ProducerService producerService;
    private final ScheduledExecutorService scheduledExecutor;

    public EventScheduler(EventGenerator generator, ProducerService service, @Value("${app.rate}") int rate) {
        this.generator = generator;
        this.producerService = service;
        this.delayMs = Math.max(1, 1000 / Math.max(1, rate));
        this.scheduledExecutor = Executors.newSingleThreadScheduledExecutor();
    }

    @Override
    public void start() {
        running = true;
        scheduledExecutor.scheduleWithFixedDelay(this::tick, 0, delayMs, TimeUnit.MILLISECONDS);
    }

    private void tick() {
        try {
            Event event = generator.nextEvent();
            producerService.send(event);
        } catch (Exception e) {
            log.error("tick failed", e);
        }

    }

    @Override
    public void stop() {
        running = false;
        scheduledExecutor.shutdown();
        try {
            if (!scheduledExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                log.warn("Scheduler did not terminate within 30s");
            }
        } catch (InterruptedException e) {
            log.warn("Interrupted while waiting for scheduler", e);
            Thread.currentThread().interrupt();
        } finally {
            boolean interrupted = Thread.interrupted();
            try {
                producerService.flushPending();
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
