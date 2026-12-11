INSERT INTO hw4.events
SELECT now() - (rand() % (90 * 86400))                                                       AS event_time,
       multiIf(
               r < 50, 'view',
               r < 75, 'click',
               r < 90, 'add_to_cart',
               r < 98, 'purchase',
               'refund'
       )                                                                                     AS event_type,
       (rand64() % 100000) + 1                                                               AS user_id,
       ['RU', 'US', 'UK', 'FI', 'NE'][rand() % 5 + 1]                                        AS country,
       if(event_type IN ('view', 'click'), 0, toDecimal64(round(randLogNormal(5, 1), 2), 2)) AS amount
FROM (
         SELECT rand() % 100 AS r
         FROM numbers(10000000)
         );