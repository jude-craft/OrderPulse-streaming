CREATE TABLE IF NOT EXISTS restaurant_sales_1m (
    window_start  timestamptz   NOT NULL,
    window_end    timestamptz   NOT NULL,
    restaurant_id text          NOT NULL,
    restaurant    text          NOT NULL,
    orders        integer       NOT NULL,
    gmv_kes       bigint        NOT NULL,
    avg_order_kes numeric(12,2),
    updated_at    timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, restaurant_id)
);

CREATE TABLE IF NOT EXISTS item_sales_1m (
    window_start timestamptz NOT NULL,
    window_end   timestamptz NOT NULL,
    restaurant   text        NOT NULL,
    item_name    text        NOT NULL,
    category     text        NOT NULL,
    units_sold   integer     NOT NULL,
    sales_kes    bigint      NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, restaurant, item_name)
);