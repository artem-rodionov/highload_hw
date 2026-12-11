
SELECT country, quantiles(0.5, 0.9, 0.99)(amount) as quants
FROM hw4.events
GROUP BY country;