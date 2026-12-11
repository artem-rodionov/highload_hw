SELECT event_type, toStartOfHour(event_time) as hour, count() AS count
FROM hw4.events
GROUP BY event_type, hour
ORDER BY hour DESC;