SELECT customer_id, business_date, currency, COUNT(*) AS transactions,
       SUM(amount) AS spending_cents
FROM silver
WHERE status = 'SUCCESS' AND kind = 'DEBIT'
GROUP BY customer_id, business_date, currency
