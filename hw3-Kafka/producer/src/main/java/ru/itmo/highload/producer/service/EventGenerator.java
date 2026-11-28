package ru.itmo.highload.producer.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import ru.itmo.highload.common.Event;
import ru.itmo.highload.common.EventType;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class EventGenerator {
    private final List<String> users;
    private final EventType[] types = EventType.values();
    private final Map<String, AtomicInteger> userSequence;
    private final Map<String, Event> pending = new ConcurrentHashMap<>();
    private final AtomicInteger nextUser = new AtomicInteger(0);

    public EventGenerator(@Value("${app.users-per-pod}") int n, @Value("${app.producer-id}") String id) {
        UUID runId = UUID.randomUUID();
        List<String> usrs = new ArrayList<>();
        Map<String, AtomicInteger> map = new ConcurrentHashMap<>();
        for (int i = 0; i < n; i++) {
            String usrId = String.format("u-%s-p%s-%d", runId, id, i + 1);
            usrs.add(usrId);
            map.put(usrId, new AtomicInteger(1));
        }

        users = List.copyOf(usrs);
        userSequence = map;
    }

    public Event nextEvent() {
        int index = Math.floorMod(nextUser.getAndIncrement(), users.size());
        String user = users.get(index);
        return pending.computeIfAbsent(user, this::buildNextEvent);
    }

    public void ack(String userId) {
        Event removed = pending.remove(userId);
        if (removed != null) {
            userSequence.get(userId).incrementAndGet();
        }
    }

    public List<Event> pendingEvents() {
        return List.copyOf(pending.values());
    }

    private Event buildNextEvent(String user) {
        int seq = userSequence.get(user).get();
        Map<String, Object> payload = new HashMap<>();
        boolean poison = ThreadLocalRandom.current().nextDouble() < 0.02;
        payload.put("poison", poison);
        EventType type = types[ThreadLocalRandom.current().nextInt(types.length)];
        return new Event(UUID.randomUUID(), user, type, seq, Instant.now(), payload);
    }
}
