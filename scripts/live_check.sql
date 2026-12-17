SELECT window_start, restaurant, orders, gmv_kes, updated_at
FROM restaurant_sales_1m
ORDER BY window_start DESC, restaurant
LIMIT 12;
