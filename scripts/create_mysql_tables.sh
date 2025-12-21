#!/bin/bash
# Script to manually create MySQL dimension tables
# Run this if init.sql failed during container initialization

echo "🔧 Creating MySQL Dimension Tables..."

docker exec -i mysql mysql -uroot -proot_password recruitment_warehouse <<'EOF'

-- Drop existing tables to start fresh
DROP TABLE IF EXISTS dim_event;
DROP TABLE IF EXISTS dim_job;
DROP TABLE IF EXISTS dim_group;
DROP TABLE IF EXISTS dim_campaign;
DROP TABLE IF EXISTS dim_client;
DROP TABLE IF EXISTS dim_publisher;

-- Create dim_publisher
CREATE TABLE dim_publisher (
    publisher_id INT PRIMARY KEY,
    publisher_name VARCHAR(255)
);

-- Create dim_client
CREATE TABLE dim_client (
    client_id INT PRIMARY KEY,
    detail_info TEXT,
    managetype VARCHAR(100),
    company_type VARCHAR(255)
);

-- Create dim_campaign (no FK for flexibility)
CREATE TABLE dim_campaign (
    campaign_id INT PRIMARY KEY,
    name VARCHAR(255),
    client_id INT,
    budget DECIMAL(15, 2),
    remaining DECIMAL(15, 2),
    min_cpc DECIMAL(10, 2),
    max_cpc DECIMAL(10, 2),
    status VARCHAR(50)
);

-- Create dim_group (no FK for flexibility)
CREATE TABLE dim_group (
    group_id INT PRIMARY KEY,
    name VARCHAR(255),
    campaign_id INT,
    budget DECIMAL(15, 2),
    remaining DECIMAL(15, 2),
    min_cpc DECIMAL(10, 2),
    max_cpc DECIMAL(10, 2),
    status VARCHAR(50)
);

-- Create dim_job (no FK for flexibility)
CREATE TABLE dim_job (
    job_id INT PRIMARY KEY,
    campaign_id INT,
    group_id INT,
    job_title VARCHAR(255),
    industry_id INT,
    location_city VARCHAR(100),
    location_state VARCHAR(100),
    budget DECIMAL(15, 2),
    company_id INT
);

-- Create dim_event (fact table)
CREATE TABLE dim_event (
    id INT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    job_id INT,
    dates TEXT,
    hours INT,
    disqualified_application INT,
    qualified_application INT,
    conversion INT,
    company_id INT,
    group_id INT,
    campaign_id INT,
    publisher_id INT,
    bid_set DOUBLE,
    clicks INT,
    spend_hour DOUBLE,
    sources TEXT
);

SELECT 'Tables created successfully!' as Status;
SHOW TABLES;

EOF

echo "✅ Done! Verify tables were created."
