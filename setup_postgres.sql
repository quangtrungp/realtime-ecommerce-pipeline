# Run commands one by one

## create database
create database ecommerce;

## create schema
create schema staging;

create schema analytics;

## create table for staging
CREATE TABLE IF NOT EXISTS staging.orders (
    order_id        VARCHAR(100),
    user_id         VARCHAR(100),
    event_id        VARCHAR(100),
    event_time      TIMESTAMP,
    event_type      VARCHAR(50),
    total_amount    NUMERIC(18, 2),
    currency        VARCHAR(10),
    product_id      VARCHAR(100),
    quantity        INTEGER,
    unit_price      NUMERIC(18, 2),
    batch_id        INTEGER
);

CREATE TABLE IF NOT EXISTS staging.payments (
    payment_id      VARCHAR(100),
    order_id        VARCHAR(100),
    event_id        VARCHAR(100),
    event_time      TIMESTAMP,
    event_type      VARCHAR(50),
    payment_method  VARCHAR(50),
    amount          NUMERIC(18, 2),
    currency        VARCHAR(10),
    status          VARCHAR(30),
    failure_reason  TEXT,
    refund_reason   TEXT,
    batch_id        INTEGER
);

CREATE TABLE staging.processed_batches (
    stream_name VARCHAR(50) NOT NULL,
    batch_id BIGINT NOT NULL,
    PRIMARY KEY (stream_name, batch_id)
);

## create table for analytics
CREATE TABLE IF NOT EXISTS analytics.dim_orders (
    order_id       VARCHAR(100) PRIMARY KEY,
    user_id        VARCHAR(100),
    currency       VARCHAR(10),
    total_amount   NUMERIC(18, 2),
    created_at     TIMESTAMP,
    updated_at     TIMESTAMP
);

CREATE TABLE IF NOT EXISTS analytics.dim_payments (
    payment_id          VARCHAR(100) PRIMARY KEY,
    order_id            VARCHAR(100) NOT NULL,
    payment_method      VARCHAR(50),
    currency            VARCHAR(10),
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP
);

CREATE TABLE IF NOT EXISTS analytics.fact_order_items (
    order_item_key  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id        VARCHAR(100) NOT NULL,
    product_id      VARCHAR(100) NOT NULL,
    event_id        VARCHAR(100) NOT NULL,
    event_time      TIMESTAMP,
    event_type      VARCHAR(50),
    quantity        INTEGER,
    unit_price      NUMERIC(18, 2),
    total_amount    NUMERIC(18, 2),
    currency        VARCHAR(10),
    batch_id        INTEGER,

    FOREIGN KEY (order_id)
        REFERENCES analytics.dim_orders(order_id)
);

CREATE TABLE analytics.fact_order_events (
    event_id       VARCHAR(100) PRIMARY KEY,
    order_id       VARCHAR(100) NOT NULL,
    event_type     VARCHAR(50) NOT NULL,
    event_time     TIMESTAMP NOT NULL,
    batch_id       BIGINT NOT NULL,

    CONSTRAINT fk_order_events_order
        FOREIGN KEY (order_id)
        REFERENCES analytics.dim_orders(order_id)
);

CREATE TABLE IF NOT EXISTS analytics.fact_payments (
    payment_fact_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id       VARCHAR(100) NOT NULL,
    order_id         VARCHAR(100) NOT NULL,
    event_id         VARCHAR(100) NOT NULL,
    event_time       TIMESTAMP,
    event_type       VARCHAR(50),
    amount           NUMERIC(18, 2),
    currency         VARCHAR(10),
    status           VARCHAR(50),
    failure_reason   TEXT,
    refund_reason    TEXT,
    batch_id         INTEGER,

    FOREIGN KEY (payment_id)
        REFERENCES analytics.dim_payments(payment_id),

    FOREIGN KEY (order_id)
        REFERENCES analytics.dim_orders(order_id)
);

ALTER TABLE analytics.fact_order_items
ADD CONSTRAINT uq_fact_order_items
UNIQUE (order_id, product_id, event_id);

ALTER TABLE analytics.fact_payments
ADD CONSTRAINT uq_fact_payments
UNIQUE (payment_id, event_id);

## create store procedure
CREATE OR REPLACE PROCEDURE analytics.load_orders()
LANGUAGE plpgsql
AS $$
DECLARE
    v_sqlstate TEXT;
    v_message  TEXT;
BEGIN

    -- STEP 1: UPDATE existing orders
    BEGIN
    WITH latest_orders AS (
        SELECT DISTINCT ON (s.order_id)
            s.order_id,
            s.user_id,
            s.currency,
            s.total_amount,
            s.event_time
        FROM staging.orders AS s
        WHERE
            s.event_time IS NOT NULL
            AND NOT EXISTS (
                SELECT 1
                FROM staging.processed_batches AS pb
                WHERE pb.stream_name = 'order'
                  AND pb.batch_id = s.batch_id
            )
            AND s.event_type = 'order_created'
        ORDER BY
            s.order_id,
            s.event_time DESC,
            s.event_id DESC
    )

    UPDATE analytics.dim_orders AS d
    SET
        user_id      = s.user_id,
        currency     = s.currency,
        total_amount = s.total_amount,
        updated_at   = s.event_time
    FROM latest_orders AS s
    WHERE
        d.order_id = s.order_id

        AND s.event_time > COALESCE(d.updated_at, d.created_at)

        AND (
            d.user_id      IS DISTINCT FROM s.user_id
            OR d.currency     IS DISTINCT FROM s.currency
            OR d.total_amount IS DISTINCT FROM s.total_amount
        );

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[analytics.load_orders()][STEP 1: UPDATE existing orders] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;


    -- STEP 2: INSERT new orders
    BEGIN
    WITH latest_orders AS (
        SELECT DISTINCT ON (s.order_id)
            s.order_id,
            s.user_id,
            s.currency,
            s.total_amount,
            s.event_time
        FROM staging.orders AS s
        WHERE
            s.event_time IS NOT NULL
            AND NOT EXISTS (
                SELECT 1
                FROM staging.processed_batches AS pb
                WHERE pb.stream_name = 'order'
                  AND pb.batch_id = s.batch_id
            )
            AND s.event_type = 'order_created'
        ORDER BY
            s.order_id,
            s.event_time DESC,
            s.event_id DESC
    )

    INSERT INTO analytics.dim_orders (
        order_id,
        user_id,
        currency,
        total_amount,
        created_at,
        updated_at
    )
    SELECT
        s.order_id,
        s.user_id,
        s.currency,
        s.total_amount,
        s.event_time,
        NULL
    FROM latest_orders AS s
    WHERE NOT EXISTS (
        SELECT 1
        FROM analytics.dim_orders AS d
        WHERE d.order_id = s.order_id
    );

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[analytics.load_orders()][STEP 2: INSERT new orders] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;

END;
$$;

CREATE OR REPLACE PROCEDURE analytics.load_payments()
LANGUAGE plpgsql
AS $$
DECLARE
    v_sqlstate TEXT;
    v_message  TEXT;
BEGIN

    -- STEP 1: UPDATE existing payments
    BEGIN
    WITH latest_payments AS (
        SELECT DISTINCT ON (s.payment_id)
            s.payment_id,
            s.order_id,
            s.payment_method,
            s.currency,
            s.event_time
        FROM staging.payments AS s
        WHERE
            s.event_time IS NOT NULL
            AND NOT EXISTS (
                SELECT 1
                FROM staging.processed_batches AS pb
                WHERE pb.stream_name = 'payment'
                  AND pb.batch_id = s.batch_id
            )
            AND s.event_type = 'payment_initiated'
        ORDER BY
            s.payment_id,
            s.event_time DESC,
            s.event_id DESC
    )

    UPDATE analytics.dim_payments AS d
    SET
        order_id       = s.order_id,
        payment_method = s.payment_method,
        currency       = s.currency,
        updated_at     = s.event_time
    FROM latest_payments AS s
    WHERE
        d.payment_id = s.payment_id

        AND s.event_time > COALESCE(d.updated_at, d.created_at)

        AND (
            d.order_id         IS DISTINCT FROM s.order_id
            OR d.payment_method IS DISTINCT FROM s.payment_method
            OR d.currency       IS DISTINCT FROM s.currency
        );

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[analytics.load_payments()][STEP 1: UPDATE existing payments] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;


    -- STEP 2: INSERT new payments
    BEGIN
    WITH latest_payments AS (
        SELECT DISTINCT ON (s.payment_id)
            s.payment_id,
            s.order_id,
            s.payment_method,
            s.currency,
            s.event_time
        FROM staging.payments AS s
        WHERE
            s.event_time IS NOT NULL
            AND NOT EXISTS (
                SELECT 1
                FROM staging.processed_batches AS pb
                WHERE pb.stream_name = 'payment'
                  AND pb.batch_id = s.batch_id
            )
            AND s.event_type = 'payment_initiated'
        ORDER BY
            s.payment_id,
            s.event_time DESC,
            s.event_id DESC
    )

    INSERT INTO analytics.dim_payments (
        payment_id,
        order_id,
        payment_method,
        currency,
        created_at,
        updated_at
    )
    SELECT
        s.payment_id,
        s.order_id,
        s.payment_method,
        s.currency,
        s.event_time,
        NULL
    FROM latest_payments AS s
    WHERE NOT EXISTS (
        SELECT 1
        FROM analytics.dim_payments AS d
        WHERE d.payment_id = s.payment_id
    );

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[analytics.load_payments()][STEP 2: INSERT new payments] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;

END;
$$;

CREATE OR REPLACE PROCEDURE analytics.load_fact_order_items()
LANGUAGE plpgsql
AS $$
DECLARE
    v_sqlstate TEXT;
    v_message  TEXT;
BEGIN

    -- STEP 1: LOAD FACT ORDER ITEMS
    BEGIN
    INSERT INTO analytics.fact_order_items (
        order_id,
        product_id,
        event_id,
        event_time,
        event_type,
        quantity,
        unit_price,
        total_amount,
        currency,
        batch_id
    )

    SELECT DISTINCT ON (
        s.order_id,
        s.product_id,
        s.event_id
    )
        s.order_id,
        s.product_id,
        s.event_id,
        s.event_time,
        s.event_type,
        s.quantity,
        s.unit_price,
        s.quantity * s.unit_price AS total_amount,
        s.currency,
        s.batch_id

    FROM staging.orders AS s

    INNER JOIN analytics.dim_orders AS d
        ON s.order_id = d.order_id

    WHERE
        s.order_id IS NOT NULL
        AND s.product_id IS NOT NULL
        AND s.event_id IS NOT NULL
        AND s.event_time IS NOT NULL

        AND NOT EXISTS (
            SELECT 1
            FROM staging.processed_batches AS pb
            WHERE pb.stream_name = 'order'
              AND pb.batch_id = s.batch_id
        )

    ORDER BY
        s.order_id,
        s.product_id,
        s.event_id,
        s.event_time DESC

    ON CONFLICT (order_id, product_id, event_id)

    DO UPDATE SET
        event_time   = EXCLUDED.event_time,
        event_type   = EXCLUDED.event_type,
        quantity     = EXCLUDED.quantity,
        unit_price   = EXCLUDED.unit_price,
        total_amount = EXCLUDED.total_amount,
        currency     = EXCLUDED.currency

    WHERE
        analytics.fact_order_items.event_time IS NULL
        OR EXCLUDED.event_time >= analytics.fact_order_items.event_time;

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[analytics.load_fact_order_items()][STEP 1: LOAD FACT ORDER ITEMS] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;


    -- STEP 2: MARK ORDER BATCHES AS PROCESSED
    BEGIN
    INSERT INTO staging.processed_batches (
        stream_name,
        batch_id
    )
    SELECT DISTINCT
        'order',
        f.batch_id
    FROM analytics.fact_order_items AS f
    WHERE
        f.batch_id IS NOT NULL
        AND NOT EXISTS (
            SELECT 1
            FROM staging.processed_batches AS pb
            WHERE pb.stream_name = 'order'
            AND pb.batch_id = f.batch_id
        )
    ON CONFLICT DO NOTHING;

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[analytics.load_fact_order_items()][STEP 2: MARK ORDER BATCHES AS PROCESSED] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;

END;
$$;

CREATE OR REPLACE PROCEDURE analytics.load_fact_order_events()
LANGUAGE plpgsql
AS $$
DECLARE
    v_sqlstate TEXT;
    v_message  TEXT;
BEGIN

    -- STEP 1: INSERT order events
    BEGIN

        WITH distinct_events AS (
            SELECT DISTINCT ON (s.event_id)
                s.event_id,
                s.order_id,
                s.event_type,
                s.event_time,
                s.batch_id
            FROM staging.orders AS s
            INNER JOIN analytics.dim_orders AS d
                ON s.order_id = d.order_id
            WHERE
                s.event_id IS NOT NULL
                AND s.order_id IS NOT NULL
                AND s.event_type IS NOT NULL
                AND s.event_time IS NOT NULL
                AND NOT EXISTS (
                    SELECT 1
                    FROM staging.processed_batches AS pb
                    WHERE pb.stream_name = 'order_event'
                    AND pb.batch_id = s.batch_id
                )
            ORDER BY
                s.event_id,
                s.event_time DESC,
                s.batch_id DESC
        )

        INSERT INTO analytics.fact_order_events (
            event_id,
            order_id,
            event_type,
            event_time,
            batch_id
        )
        SELECT
            s.event_id,
            s.order_id,
            s.event_type,
            s.event_time,
            s.batch_id
        FROM distinct_events AS s
        ON CONFLICT (event_id) DO NOTHING;

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[analytics.load_fact_order_events()][STEP 1] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;


    -- STEP 2: MARK COMPLETED BATCHES
    BEGIN

        INSERT INTO staging.processed_batches (
            stream_name,
            batch_id
        )
        SELECT DISTINCT
            'order_event',
            s.batch_id
        FROM staging.orders AS s
        WHERE
            s.batch_id IS NOT NULL
            AND s.event_id IS NOT NULL
            AND s.order_id IS NOT NULL
            AND s.event_type IS NOT NULL
            AND s.event_time IS NOT NULL
            AND NOT EXISTS (
                SELECT 1
                FROM staging.processed_batches AS pb
                WHERE pb.stream_name = 'order_event'
                  AND pb.batch_id = s.batch_id
            )
        ON CONFLICT DO NOTHING;

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[analytics.load_fact_order_events()][STEP 2: MARK BATCH] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;

END;
$$;

CREATE OR REPLACE PROCEDURE analytics.load_fact_payments()
LANGUAGE plpgsql
AS $$
DECLARE
    v_sqlstate TEXT;
    v_message  TEXT;
BEGIN

    -- STEP 1: LOAD FACT PAYMENTS
    BEGIN
    INSERT INTO analytics.fact_payments (
        payment_id,
        order_id,
        event_id,
        event_time,
        event_type,
        amount,
        currency,
        status,
        failure_reason,
        refund_reason,
        batch_id
    )

    SELECT DISTINCT ON (
        s.payment_id,
        s.event_id
    )
        s.payment_id,
        s.order_id,
        s.event_id,
        s.event_time,
        s.event_type,
        s.amount,
        s.currency,
        s.status,
        s.failure_reason,
        s.refund_reason,
        s.batch_id

    FROM staging.payments AS s

    INNER JOIN analytics.dim_payments AS dp
        ON s.payment_id = dp.payment_id
        AND s.order_id = dp.order_id

    INNER JOIN analytics.dim_orders AS dor
        ON dp.order_id = dor.order_id

    WHERE
        s.payment_id IS NOT NULL
        AND s.order_id IS NOT NULL
        AND s.event_id IS NOT NULL
        AND s.event_time IS NOT NULL

        AND NOT EXISTS (
            SELECT 1
            FROM staging.processed_batches AS pb
            WHERE pb.stream_name = 'payment'
              AND pb.batch_id = s.batch_id
        )

    ORDER BY
        s.payment_id,
        s.event_id,
        s.event_time DESC

    ON CONFLICT (payment_id, event_id)

    DO UPDATE SET
        order_id       = EXCLUDED.order_id,
        event_time     = EXCLUDED.event_time,
        event_type     = EXCLUDED.event_type,
        amount         = EXCLUDED.amount,
        currency       = EXCLUDED.currency,
        status         = EXCLUDED.status,
        failure_reason = EXCLUDED.failure_reason,
        refund_reason  = EXCLUDED.refund_reason

    WHERE
        analytics.fact_payments.event_time IS NULL
        OR EXCLUDED.event_time >= analytics.fact_payments.event_time;

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[analytics.load_fact_payments()][STEP 1: LOAD FACT PAYMENTS] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;


    -- STEP 2: MARK PAYMENT BATCHES AS PROCESSED
    BEGIN
    INSERT INTO staging.processed_batches (
        stream_name,
        batch_id
    )
    SELECT DISTINCT
        'payment',
        f.batch_id
    FROM analytics.fact_payments AS f
    WHERE
        f.batch_id IS NOT NULL

        AND NOT EXISTS (
            SELECT 1
            FROM staging.processed_batches AS pb
            WHERE pb.stream_name = 'payment'
            AND pb.batch_id = f.batch_id
        )

        AND NOT EXISTS (
            SELECT 1
            FROM staging.payments AS pending
            WHERE
                pending.batch_id = f.batch_id
                AND pending.payment_id IS NOT NULL
                AND pending.order_id IS NOT NULL
                AND pending.event_id IS NOT NULL
                AND pending.event_time IS NOT NULL

                AND NOT EXISTS (
                    SELECT 1
                    FROM analytics.dim_payments AS dp
                    INNER JOIN analytics.dim_orders AS dor
                        ON dp.order_id = dor.order_id
                    WHERE
                        dp.payment_id = pending.payment_id
                        AND dp.order_id = pending.order_id
                )
        )
    ON CONFLICT DO NOTHING;

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[analytics.load_fact_payments()][STEP 2: MARK PAYMENT BATCHES AS PROCESSED] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;

END;
$$;

CREATE OR REPLACE PROCEDURE staging.cleanup_processed_batches()
LANGUAGE plpgsql
AS $$
DECLARE
    v_sqlstate TEXT;
    v_message  TEXT;
BEGIN

    -- CLEANUP PROCESSED ORDER BATCHES
    BEGIN
    DELETE FROM staging.orders AS s
    WHERE EXISTS (
        SELECT 1
        FROM staging.processed_batches AS pb
        WHERE pb.stream_name = 'order'
          AND pb.batch_id = s.batch_id
    );

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[staging.cleanup_processed_batches()][STEP 1: CLEANUP PROCESSED ORDER BATCHES] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;


    -- CLEANUP PROCESSED PAYMENT BATCHES
    BEGIN
    DELETE FROM staging.payments AS s
    WHERE EXISTS (
        SELECT 1
        FROM staging.processed_batches AS pb
        WHERE pb.stream_name = 'payment'
          AND pb.batch_id = s.batch_id
    );

    EXCEPTION
        WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS
                v_sqlstate = RETURNED_SQLSTATE,
                v_message  = MESSAGE_TEXT;

            RAISE LOG
                '[staging.cleanup_processed_batches()][STEP 2: CLEANUP PROCESSED PAYMENT BATCHES] SQLSTATE: %, MESSAGE: %',
                v_sqlstate,
                v_message;

            RAISE;
    END;

END;
$$;

# create index
CREATE INDEX IF NOT EXISTS idx_staging_orders_batch_id
ON staging.orders(batch_id);

CREATE INDEX IF NOT EXISTS idx_staging_payments_batch_id
ON staging.payments(batch_id);

CREATE INDEX IF NOT EXISTS idx_staging_orders_order_event
ON staging.orders(order_id, event_time DESC, event_id DESC);

CREATE INDEX IF NOT EXISTS idx_staging_payments_payment_event
ON staging.payments(payment_id, event_time DESC, event_id DESC);