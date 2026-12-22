-- 1. Requests per month (line chart)
SELECT make_date(d.year, d.month, 1) AS month, COUNT(*) AS requests
FROM fact_service_request f
JOIN dim_date d ON f.requested_date_key = d.date_key
WHERE NOT f.is_duplicate
GROUP BY 1
ORDER BY 1;

-- 2. Slowest services to close, minimum 100 closed requests (bar chart)
SELECT s.service_name, COUNT(*) AS closed_requests,
       percentile_approx(f.days_to_close, 0.5) AS median_days,
       percentile_approx(f.days_to_close, 0.9) AS p90_days
FROM fact_service_request f
JOIN dim_service s ON f.service_key = s.service_key
WHERE f.days_to_close IS NOT NULL AND NOT f.is_duplicate
GROUP BY s.service_name
HAVING COUNT(*) >= 100
ORDER BY median_days DESC, p90_days DESC
LIMIT 15;

-- 3. Open backlog by community (bar chart or table)
SELECT c.community_name, COUNT(*) AS open_requests
FROM fact_service_request f
JOIN dim_community c ON f.community_key = c.community_key
WHERE f.is_open AND NOT f.is_duplicate
GROUP BY c.community_name
ORDER BY open_requests DESC
LIMIT 15;

-- 4. Volume and speed by channel (table)
SELECT ch.channel, COUNT(*) AS requests, ROUND(AVG(f.days_to_close), 1) AS avg_days_to_close
FROM fact_service_request f
JOIN dim_channel ch ON f.channel_key = ch.channel_key
WHERE NOT f.is_duplicate
GROUP BY ch.channel
ORDER BY requests DESC;
