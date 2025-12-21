CREATE DATABASE IF NOT EXISTS recruitment_warehouse;

USE recruitment_warehouse;

CREATE TABLE dim_publisher (
    publisher_id INT PRIMARY KEY,
    publisher_name VARCHAR(255)
);

CREATE TABLE dim_client (
    client_id INT PRIMARY KEY,
    detail_info TEXT,
    managetype VARCHAR(100),
    company_type VARCHAR(255)
);

CREATE TABLE dim_campaign (
    campaign_id INT PRIMARY KEY,
    name VARCHAR(255),
    client_id INT,
    budget DECIMAL(15, 2),
    remaining DECIMAL(15, 2),
    min_cpc DECIMAL(10, 2),
    max_cpc DECIMAL(10, 2),
    status VARCHAR(50),
    FOREIGN KEY (client_id) REFERENCES dim_client(client_id)
);

CREATE TABLE dim_group (
    group_id INT PRIMARY KEY,
    name VARCHAR(255),
    campaign_id INT,
    budget DECIMAL(15, 2),
    remaining DECIMAL(15, 2),
    min_cpc DECIMAL(10, 2),
    max_cpc DECIMAL(10, 2),
    status VARCHAR(50),
    FOREIGN KEY (campaign_id) REFERENCES dim_campaign(campaign_id)
);

CREATE TABLE dim_job (
    job_id INT PRIMARY KEY,
    campaign_id INT,
    group_id INT,
    job_title VARCHAR(255),
    industry_id INT,
    location_city VARCHAR(100),
    location_state VARCHAR(100),
    budget DECIMAL(15, 2),
    FOREIGN KEY (campaign_id) REFERENCES dim_campaign(campaign_id),
    FOREIGN KEY (group_id) REFERENCES dim_group(group_id)
);

CREATE TABLE dim_event (
    ID INT PRIMARY KEY,
    client_id INT,
    campaign_id INT,
    group_id INT,
    publisher_id INT, 
    job_id INT,
    budget DECIMAL(15, 2),
    spend DECIMAL(15, 2),
    clicks INT,
    impressions INT,
    cpa DECIMAL(10, 2),
    qualified_applies INT,
    disqualified_applies INT,
    average_apply_time DECIMAL(10, 2),
    time DATETIME,
    
    -- Foreign Key Constraints
    FOREIGN KEY (client_id) REFERENCES dim_client(client_id),
    FOREIGN KEY (campaign_id) REFERENCES dim_campaign(campaign_id),
    FOREIGN KEY (group_id) REFERENCES dim_group(group_id),
    FOREIGN KEY (publisher_id) REFERENCES dim_publisher(publisher_id),
    FOREIGN KEY (job_id) REFERENCES dim_job(job_id)
);

DROP TABLE IF EXISTS dim_event;

CREATE TABLE dim_event (
    id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, -- Status: Auto Generate
    job_id INT,                                 -- Status: Cassandra
    dates TEXT,                                 -- Status: Cassandra (Note: DATE or DATETIME is usually preferred for querying)
    hours INT,                                  -- Status: Cassandra
    disqualified_application INT,               -- Status: Cassandra
    qualified_application INT,                  -- Status: Cassandra
    conversion INT,                             -- Status: Cassandra
    company_id INT,                             -- Status: Data Warehouse
    group_id INT,                               -- Status: Cassandra
    campaign_id INT,                            -- Status: Cassandra
    publisher_id INT,                           -- Status: Cassandra
    bid_set DOUBLE,                             -- Status: Cassandra
    clicks INT,                                 -- Status: Cassandra
    spend_hour DOUBLE,                          -- Status: Cassandra
    sources TEXT,                               -- Status: Cassandra

    FOREIGN KEY (job_id) REFERENCES dim_job(job_id),
    FOREIGN KEY (company_id) REFERENCES dim_client(client_id),
    FOREIGN KEY (group_id) REFERENCES dim_group(group_id),
    FOREIGN KEY (campaign_id) REFERENCES dim_campaign(campaign_id),
    FOREIGN KEY (publisher_id) REFERENCES dim_publisher(publisher_id)
);