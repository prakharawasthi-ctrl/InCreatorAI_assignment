-- ============================================================================
-- InCreator AI - Database Schemas
-- PostgreSQL (Aurora) + DynamoDB Table Definitions
-- ============================================================================

-- ----------------------------------------------------------------------------
-- POSTGRESQL (Aurora) SCHEMA
-- ----------------------------------------------------------------------------

-- Enable required extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_trgm"; -- For fuzzy text matching

-- Create enums
CREATE TYPE platform_enum AS ENUM ('instagram', 'youtube', 'tiktok', 'x');
CREATE TYPE content_type_enum AS ENUM ('post', 'video', 'story', 'reel', 'short');

-- ============================================================================
-- Table: creators
-- Primary creator profile data with engagement metrics
-- Partitioned by created_at for scalability (monthly partitions)
-- ============================================================================

CREATE TABLE creators (
    creator_id UUID DEFAULT uuid_generate_v4(),
    unified_id UUID,  -- Cross-platform identity (NULL if not resolved)
    platform platform_enum NOT NULL,
    platform_handle VARCHAR(255) NOT NULL,
    platform_user_id VARCHAR(255),  -- Original platform ID
    display_name VARCHAR(255),
    bio_text TEXT,
    profile_picture_url TEXT,
    
    -- Follower metrics
    follower_count BIGINT DEFAULT 0,
    following_count BIGINT DEFAULT 0,
    media_count BIGINT DEFAULT 0,
    
    -- Engagement metrics (calculated)
    engagement_rate DECIMAL(10, 6) DEFAULT 0.0,  -- Percentage
    avg_likes BIGINT DEFAULT 0,
    avg_comments BIGINT DEFAULT 0,
    avg_shares BIGINT DEFAULT 0,
    posting_frequency DECIMAL(6, 2) DEFAULT 0.0,  -- Posts per week
    
    -- AI-generated metadata
    category_tags JSONB DEFAULT '[]'::jsonb,  -- ["Fashion", "Beauty"]
    brand_safety_score DECIMAL(4, 3) DEFAULT 0.0,  -- 0.0 to 1.0
    audience_quality_score DECIMAL(4, 3) DEFAULT 0.0,
    
    -- Demographics & location
    location_country VARCHAR(2),  -- ISO 3166-1 alpha-2
    location_city VARCHAR(100),
    primary_language VARCHAR(10),  -- ISO 639-1
    audience_demographics JSONB,  -- {age_groups: {}, genders: {}, locations: {}}
    
    -- Status flags
    is_verified BOOLEAN DEFAULT FALSE,
    is_active BOOLEAN DEFAULT TRUE,
    is_business_account BOOLEAN DEFAULT FALSE,
    
    -- Multi-tenancy
    tenant_id UUID NOT NULL,  -- For row-level security
    
    -- Timestamps
    created_at TIMESTAMP DEFAULT NOW(),
    last_updated_at TIMESTAMP DEFAULT NOW(),
    last_post_at TIMESTAMP,
    
    PRIMARY KEY (creator_id, platform, created_at),
    UNIQUE (platform, platform_handle, tenant_id)
) PARTITION BY RANGE (created_at);

-- Create monthly partitions (example for 2024-2025)
CREATE TABLE creators_2024_11 PARTITION OF creators
    FOR VALUES FROM ('2024-11-01') TO ('2024-12-01');

CREATE TABLE creators_2024_12 PARTITION OF creators
    FOR VALUES FROM ('2024-12-01') TO ('2025-01-01');

CREATE TABLE creators_2025_01 PARTITION OF creators
    FOR VALUES FROM ('2025-01-01') TO ('2025-02-01');

-- Indexes for common queries
CREATE INDEX idx_creators_unified_id ON creators (unified_id) WHERE unified_id IS NOT NULL;
CREATE INDEX idx_creators_platform_handle ON creators USING btree (platform, platform_handle);
CREATE INDEX idx_creators_follower_range ON creators (platform, follower_count DESC);
CREATE INDEX idx_creators_engagement ON creators (engagement_rate DESC);
CREATE INDEX idx_creators_location ON creators (location_country, location_city);
CREATE INDEX idx_creators_category_tags ON creators USING GIN (category_tags);
CREATE INDEX idx_creators_tenant ON creators (tenant_id);
CREATE INDEX idx_creators_last_updated ON creators (last_updated_at);

-- Trigram index for fuzzy search on display names
CREATE INDEX idx_creators_display_name_trgm ON creators USING GIN (display_name gin_trgm_ops);


-- ============================================================================
-- Table: creator_identities
-- Cross-platform identity resolution (linking Instagram, YouTube, etc.)
-- ============================================================================

CREATE TABLE creator_identities (
    link_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    unified_id UUID NOT NULL,  -- Shared ID across platforms
    creator_id UUID NOT NULL,
    platform platform_enum NOT NULL,
    
    -- Match metadata
    match_confidence DECIMAL(4, 3) NOT NULL,  -- 0.0 to 1.0
    match_signals JSONB,  -- {email_match: true, name_similarity: 0.92, bio_similarity: 0.85}
    match_method VARCHAR(50),  -- 'manual', 'email', 'llm', 'bio_similarity'
    
    -- Verification
    is_verified BOOLEAN DEFAULT FALSE,
    verified_by UUID,  -- User ID who verified
    verified_at TIMESTAMP,
    
    created_at TIMESTAMP DEFAULT NOW(),
    
    FOREIGN KEY (creator_id) REFERENCES creators(creator_id) ON DELETE CASCADE,
    UNIQUE (creator_id, platform)
);

CREATE INDEX idx_identities_unified ON creator_identities (unified_id);
CREATE INDEX idx_identities_confidence ON creator_identities (match_confidence DESC);


-- ============================================================================
-- Table: creator_content_history
-- Historical snapshots of creator metrics for trend analysis
-- Time-series data, partitioned by month
-- ============================================================================

CREATE TABLE creator_content_history (
    snapshot_id UUID DEFAULT uuid_generate_v4(),
    creator_id UUID NOT NULL,
    platform platform_enum NOT NULL,
    
    -- Snapshot metrics
    follower_count BIGINT,
    engagement_rate DECIMAL(10, 6),
    avg_likes BIGINT,
    avg_comments BIGINT,
    posting_frequency DECIMAL(6, 2),
    
    -- Calculated deltas (vs previous snapshot)
    follower_growth BIGINT,
    engagement_rate_change DECIMAL(10, 6),
    
    snapshot_date DATE NOT NULL,
    created_at TIMESTAMP DEFAULT NOW(),
    
    PRIMARY KEY (snapshot_id, snapshot_date),
    FOREIGN KEY (creator_id) REFERENCES creators(creator_id) ON DELETE CASCADE
) PARTITION BY RANGE (snapshot_date);

-- Create quarterly partitions
CREATE TABLE creator_content_history_2024_q4 PARTITION OF creator_content_history
    FOR VALUES FROM ('2024-10-01') TO ('2025-01-01');

CREATE TABLE creator_content_history_2025_q1 PARTITION OF creator_content_history
    FOR VALUES FROM ('2025-01-01') TO ('2025-04-01');

CREATE INDEX idx_history_creator_date ON creator_content_history (creator_id, snapshot_date DESC);


-- ============================================================================
-- Table: search_queries_log
-- Log search queries for analytics and ranking model training
-- ============================================================================

CREATE TABLE search_queries_log (
    query_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    tenant_id UUID NOT NULL,
    user_id UUID,
    
    -- Query details
    query_text TEXT,
    filters JSONB,  -- {platforms: [], follower_range: {}, categories: []}
    
    -- Results
    result_count INT,
    clicked_creator_ids UUID[],  -- Array of creator_ids that were clicked
    
    -- Performance
    execution_time_ms INT,
    
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_queries_tenant ON search_queries_log (tenant_id, created_at DESC);
CREATE INDEX idx_queries_text ON search_queries_log USING GIN (to_tsvector('english', query_text));


-- ============================================================================
-- View: creator_enriched
-- Denormalized view joining creators with identity and recent metrics
-- ============================================================================

CREATE OR REPLACE VIEW creator_enriched AS
SELECT 
    c.creator_id,
    c.unified_id,
    c.platform,
    c.platform_handle,
    c.display_name,
    c.bio_text,
    c.follower_count,
    c.engagement_rate,
    c.category_tags,
    c.brand_safety_score,
    c.audience_quality_score,
    c.location_country,
    c.primary_language,
    c.is_verified,
    c.last_updated_at,
    
    -- Identity resolution info
    ci.match_confidence AS identity_confidence,
    ci.match_method AS identity_method,
    
    -- Recent growth (last 30 days)
    COALESCE(
        (SELECT follower_growth 
         FROM creator_content_history h
         WHERE h.creator_id = c.creator_id 
           AND h.snapshot_date >= CURRENT_DATE - INTERVAL '30 days'
         ORDER BY snapshot_date DESC
         LIMIT 1),
        0
    ) AS follower_growth_30d

FROM creators c
LEFT JOIN creator_identities ci ON c.creator_id = ci.creator_id
WHERE c.is_active = TRUE;


-- ============================================================================
-- Row-Level Security (Multi-Tenancy)
-- Ensure users only see data from their tenant
-- ============================================================================

ALTER TABLE creators ENABLE ROW LEVEL SECURITY;
ALTER TABLE search_queries_log ENABLE ROW LEVEL SECURITY;

-- Policy: Users can only access their tenant's creators
CREATE POLICY tenant_isolation_policy ON creators
    FOR ALL
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);

CREATE POLICY tenant_isolation_policy_queries ON search_queries_log
    FOR ALL
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);

-- Function to set tenant context (call at session start)
CREATE OR REPLACE FUNCTION set_tenant_context(tenant_uuid UUID)
RETURNS VOID AS $$
BEGIN
    PERFORM set_config('app.current_tenant_id', tenant_uuid::TEXT, FALSE);
END;
$$ LANGUAGE plpgsql;


-- ============================================================================
-- DYNAMODB TABLE DEFINITIONS (JSON format)
-- Used for high-velocity writes and real-time metrics
-- ============================================================================

/*
Table Name: creator_real_time_metrics
Description: Real-time engagement metrics with TTL for ephemeral data
Billing Mode: On-Demand (pay-per-request)

Schema:
{
  "TableName": "creator_real_time_metrics",
  "KeySchema": [
    { "AttributeName": "creator_platform_key", "KeyType": "HASH" },   // PK: creator_id#platform
    { "AttributeName": "timestamp", "KeyType": "RANGE" }               // SK: ISO timestamp
  ],
  "AttributeDefinitions": [
    { "AttributeName": "creator_platform_key", "AttributeType": "S" },
    { "AttributeName": "timestamp", "AttributeType": "S" },
    { "AttributeName": "tenant_id", "AttributeType": "S" },
    { "AttributeName": "last_updated", "AttributeType": "N" }
  ],
  "GlobalSecondaryIndexes": [
    {
      "IndexName": "tenant-last-updated-index",
      "KeySchema": [
        { "AttributeName": "tenant_id", "KeyType": "HASH" },
        { "AttributeName": "last_updated", "KeyType": "RANGE" }
      ],
      "Projection": { "ProjectionType": "ALL" }
    }
  ],
  "TimeToLiveSpecification": {
    "Enabled": true,
    "AttributeName": "ttl"  // Expire records after 30 days
  },
  "StreamSpecification": {
    "StreamEnabled": true,
    "StreamViewType": "NEW_AND_OLD_IMAGES"  // For change data capture
  }
}

Item Example:
{
  "creator_platform_key": "550e8400-e29b-41d4-a716-446655440000#instagram",
  "timestamp": "2024-11-24T12:00:00Z",
  "tenant_id": "tenant-uuid-here",
  "follower_count": 125000,
  "engagement_metrics": {
    "likes": 5400,
    "comments": 320,
    "shares": 180,
    "saves": 210
  },
  "recent_posts": [
    {
      "post_id": "post-123",
      "timestamp": "2024-11-23T18:00:00Z",
      "likes": 2100,
      "comments": 85
    }
  ],
  "last_updated": 1700827200,  // Unix timestamp for GSI
  "ttl": 1703419200  // Expire after 30 days
}
*/

/*
Table Name: creator_session_cache
Description: Short-lived cache for API responses (search results, profile views)
Billing Mode: On-Demand
TTL: 1 hour

Schema:
{
  "TableName": "creator_session_cache",
  "KeySchema": [
    { "AttributeName": "cache_key", "KeyType": "HASH" }  // e.g., "search:hash_of_query"
  ],
  "AttributeDefinitions": [
    { "AttributeName": "cache_key", "AttributeType": "S" }
  ],
  "TimeToLiveSpecification": {
    "Enabled": true,
    "AttributeName": "ttl"  // Auto-expire after 1 hour
  }
}

Item Example:
{
  "cache_key": "search:md5_hash_of_query_params",
  "response_data": {
    "creators": [...],
    "total_count": 1247,
    "facets": {...}
  },
  "created_at": "2024-11-24T12:00:00Z",
  "ttl": 1700830800  // 1 hour from now
}
*/


-- ============================================================================
-- Sample Queries for Common Use Cases
-- ============================================================================

-- Query 1: Find creators in a follower range with specific categories
SELECT creator_id, platform_handle, follower_count, engagement_rate, category_tags
FROM creators
WHERE platform = 'instagram'
  AND follower_count BETWEEN 10000 AND 100000
  AND category_tags @> '["Fashion & Beauty"]'::jsonb
  AND location_country = 'US'
  AND engagement_rate > 0.03
  AND tenant_id = 'your-tenant-id-here'
ORDER BY engagement_rate DESC
LIMIT 20;


-- Query 2: Get creator growth trends (last 90 days)
SELECT 
    c.creator_id,
    c.platform_handle,
    c.follower_count AS current_followers,
    h.follower_count AS past_followers,
    (c.follower_count - h.follower_count) AS growth,
    ROUND(((c.follower_count - h.follower_count)::DECIMAL / h.follower_count) * 100, 2) AS growth_pct
FROM creators c
JOIN creator_content_history h 
    ON c.creator_id = h.creator_id 
    AND h.snapshot_date = CURRENT_DATE - INTERVAL '90 days'
WHERE c.platform = 'youtube'
  AND c.follower_count > 50000
ORDER BY growth_pct DESC
LIMIT 50;


-- Query 3: Find similar creators based on unified identity
SELECT 
    c1.creator_id AS original_creator,
    c1.platform AS original_platform,
    c2.creator_id AS similar_creator,
    c2.platform AS similar_platform,
    c2.platform_handle,
    c2.follower_count
FROM creators c1
JOIN creator_identities ci1 ON c1.creator_id = ci1.creator_id
JOIN creator_identities ci2 ON ci1.unified_id = ci2.unified_id
JOIN creators c2 ON ci2.creator_id = c2.creator_id
WHERE c1.creator_id = 'target-creator-id-here'
  AND c1.creator_id != c2.creator_id;


-- Query 4: Aggregate search analytics
SELECT 
    DATE(created_at) AS query_date,
    COUNT(*) AS total_queries,
    AVG(result_count) AS avg_results,
    AVG(execution_time_ms) AS avg_latency_ms,
    COUNT(DISTINCT user_id) AS unique_users
FROM search_queries_log
WHERE tenant_id = 'your-tenant-id'
  AND created_at >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY DATE(created_at)
ORDER BY query_date DESC;