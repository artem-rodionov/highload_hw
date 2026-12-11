SELECT user_id, SUM(amount) as total
FROM hw4.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total DESC
LIMIT 10;