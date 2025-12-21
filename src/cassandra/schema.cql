-- ==========================================
-- CASSANDRA SCHEMA - DATA LAKE
-- Tracking events from recruitment platform
-- ==========================================

CREATE KEYSPACE IF NOT EXISTS recruiting_logs
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
};

USE recruiting_logs;

-- Main tracking table for user events (clicks, conversions, etc.)
CREATE TABLE IF NOT EXISTS tracking (
    create_time timeuuid,
    job_id int,
    custom_track text,
    bid double,
    campaign_id int,
    group_id int,
    publisher_id int,
    ts timestamp,
    bn text,
    cd int,
    de text,
    dl text,
    dt text,
    ed text,
    ev int,
    id text,
    md boolean,
    rl text,
    sr text,
    tz int,
    ua text,
    uid text,
    utm_campaign text,
    utm_content text,
    utm_medium text,
    utm_source text,
    utm_term text,
    v int,
    vp text,
    PRIMARY KEY (create_time, job_id)
) WITH CLUSTERING ORDER BY (job_id ASC);

-- Search events table (if needed for future analytics)
CREATE TABLE IF NOT EXISTS search (
    create_time timeuuid,
    job_id int,
    custom_track text,
    bid double,
    campaign_id int,
    group_id int,
    publisher_id int,
    search_term text,
    PRIMARY KEY (create_time, job_id)
);

-- Create index for faster queries on custom_track
CREATE INDEX IF NOT EXISTS idx_tracking_custom_track ON tracking(custom_track);
CREATE INDEX IF NOT EXISTS idx_tracking_campaign_id ON tracking(campaign_id);
