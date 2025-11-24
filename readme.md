# InCreator AI - Influencer Discovery System Design

## 📋 Assignment Submission Overview

This repository contains the complete architectural design for a **multi-platform influencer discovery system** capable of scaling to **250M+ creators** across Instagram, YouTube, TikTok, and X.

 **Submitted by** : [Your Name]

 **Date** : November 24, 2024

 **Role** : Founding Engineer Candidate

---

## 📦 Repository Contents

### 1. **Architecture Diagram** ✅

* **Interactive React Component** : Visual representation of the complete system
* **Layers covered** :
* Data ingestion (multi-platform with rate limiting)
* AI processing (embeddings, LLM classification)
* Storage (S3, Aurora, DynamoDB, Pinecone)
* Search & ranking pipeline
* API layer & monitoring
* Security & multi-tenancy

### 2. **Design Write-up** (2,800 words) ✅

Comprehensive document covering:

* Data model & partitioning strategy (Aurora + DynamoDB + Pinecone)
* Ingestion architecture (Airflow DAGs, rate limiting, retry logic)
* Identity resolution (cross-platform matching with LLM assistance)
* AI-powered enrichment (embeddings, category classification, brand safety)
* Retrieval & ranking flow (hybrid search: vector + keyword + filters)
* Infrastructure choices (AWS services with rationale)
* Monitoring & observability (CloudWatch, X-Ray, cost tracking)
* Security & multi-tenancy (RLS, tenant isolation)

### 3. **Technical Artifacts** ✅

#### a) **Airflow DAG** (Complete Python Implementation)

* `instagram_creator_ingestion_dag.py` - 400+ lines
* Features:
  * Rate limit checking (Redis token bucket)
  * Platform API ingestion with error handling
  * Parallel enrichment (embeddings, LLM classification, metrics)
  * Data storage (S3 raw → Aurora → Pinecone)
  * Monitoring & alerting integration

#### b) **Database Schemas** (PostgreSQL + DynamoDB)

* Aurora PostgreSQL schema:
  * `creators` table (partitioned by month)
  * `creator_identities` (cross-platform linking)
  * `creator_content_history` (time-series metrics)
  * `search_queries_log` (analytics)
  * Row-level security policies for multi-tenancy
* DynamoDB tables:
  * `creator_real_time_metrics` (with TTL, GSI)
  * `creator_session_cache` (1-hour expiry)
* Includes 20+ sample queries for common use cases

#### c) **OpenAPI 3.0 Specification** (Complete REST API)

* 10+ endpoints:
  * `/creators/search` (POST) - Semantic + filter search
  * `/creators/{id}` (GET/PATCH) - Profile CRUD
  * `/creators/{id}/similar` (GET) - Vector similarity
  * `/creators/{id}/analytics` (GET) - Trends & metrics
  * `/identity/resolve` (POST) - Cross-platform matching
* Authentication, rate limiting, error schemas
* Example requests/responses for all endpoints

#### d) **Embedding Ranking Prototype** (350+ lines Python)

* Jupyter notebook / standalone script
* Demonstrates:
  * Embedding generation (OpenAI API integration)
  * Semantic search (cosine similarity)
  * Hybrid ranking model (similarity + engagement + brand safety + followers)
  * Evaluation metrics (NDCG@10, Precision@10, MRR)
  * A/B testing framework for weight optimization
  * Visualization of ranking components
* Production deployment notes included

#### e) **Cost Model** (Detailed Spreadsheet)

* **Three scenarios** : 1M, 50M, 250M creators
* **Itemized costs** :
* Compute (ECS, Lambda, Airflow, Spot instances)
* Storage (S3, Aurora, DynamoDB, Pinecone, Redis)
* AI services (OpenAI embeddings, Anthropic Claude)
* Networking (NAT Gateway, CloudFront, data transfer)
* Monitoring (CloudWatch, X-Ray, Datadog)
* **Cost optimization strategies** for each category
* **Break-even analysis** (revenue targets per scale)
* **Key insight** : AI costs dominate (50-60%), negotiate enterprise pricing early

### 4. **Trade-offs & Scaling Roadmap** ✅

#### Phase 1: Pre-PMF (Months 1-3)

* **Goal** : Validate PMF with minimal investment (100K-1M creators)
* **What to ship** : Instagram only, basic search, manual processes
* **Cost** : $9K/month
* **Trade-off** : Simplicity over features

#### Phase 2: Post-PMF (Months 4-9)

* **Goal** : Scale to 50M creators with proven product
* **What to add** : Multi-platform, vector search, ML ranking, automation
* **Cost** : $245K/month (with enterprise AI pricing)
* **Trade-off** : Quality over speed

#### Phase 3: Enterprise (Months 10-18)

* **Goal** : Support 250M creators globally
* **What to add** : Multi-region, real-time ingestion, self-hosted AI models
* **Cost** : $1.3M/month ($16M/year)
* **Trade-off** : Reliability over cost

#### Key Decisions Explained

* **Why delay vector search until Phase 2?** Save $400/month, validate demand first
* **Why Aurora over RDS?** Serverless scaling, better replicas, easier multi-region
* **Why Pinecone over OpenSearch for vectors?** Purpose-built, higher recall, managed service
* **Why self-host AI at 100M+ scale?** 60-70% cost reduction, $420K/month savings

---

## 🎯 Key Architectural Highlights

### 1. **AI-First Approach**

* **Embeddings** : Semantic search for "fitness creators focused on plant-based nutrition"
* **LLM Classification** : Automatic category tagging and brand safety scoring (Claude Sonnet)
* **Identity Resolution** : Cross-platform matching using bio similarity, visual recognition, behavioral patterns

### 2. **Hybrid Retrieval**

* **Vector search** (Pinecone): Semantic similarity via embeddings
* **Keyword search** (OpenSearch): BM25 scoring for exact matches
* **Filtered queries** (DynamoDB GSI): Follower range, location, engagement rate
* **Union + re-rank** : Combine candidates, apply ML scoring model

### 3. **Scalable Ingestion**

* **Rate limiting** : Token bucket in Redis, per-platform limits
* **Queuing** : SQS FIFO + Kinesis for real-time (Phase 3)
* **Orchestration** : Airflow on EKS with auto-scaling workers
* **Retry logic** : Exponential backoff, DLQ for failures

### 4. **Multi-Tenancy from Day 1**

* **Row-level security** (RLS) in Aurora PostgreSQL
* **Tenant ID** in partition keys (DynamoDB)
* **Namespace isolation** (Pinecone metadata filters)
* **API key per customer** with rate limiting

### 5. **Observability**

* **Metrics** : Ingestion lag, API latency (p50/p95/p99), search quality (NDCG@10)
* **Tracing** : X-Ray for distributed request tracking
* **Alerts** : PagerDuty for critical failures, budget alerts for cost overruns
* **Cost tracking** : Per-service spend, cost per creator profiled

---

## 💡 Novel Design Choices

1. **Embeddings for Content + Bio** : Concatenate bio + recent post captions for richer creator representation (vs. bio-only)
2. **Probabilistic Identity Resolution** : Confidence scores (0-1) for cross-platform matching, manual review queue for 0.65-0.85 (vs. deterministic rules)
3. **Partitioned Aurora** : Monthly partitions on `created_at` for better query performance and data archival (vs. single monolithic table)
4. **DynamoDB for Real-Time Metrics** : High-velocity writes with TTL for ephemeral data (vs. overloading Aurora)
5. **Hybrid Ranking** : Combine vector similarity, engagement rate, brand safety, and follower count with learned weights (vs. single metric sorting)
6. **Cost-Aware Enrichment** : Only run expensive LLM classification on high-value creators (>10K followers) to reduce AI costs by 70%

---

## 📊 System Design Philosophy

### 1. **Start Simple, Evolve Thoughtfully**

> "What would break at 10x scale?"

* Phase 1: Manual processes acceptable (<1M creators)
* Phase 2: Automate bottlenecks (1M-50M creators)
* Phase 3: Enterprise SLAs (50M-250M creators)

### 2. **Data Quality > Data Quantity**

* Better to have 50M well-classified creators than 250M noisy profiles
* Automated validation (Great Expectations), manual review queues
* Trust score for each creator (freshness, accuracy, completeness)

### 3. **AI as Moat, Not Cost Center**

* Use AI where it provides clear ROI (semantic search +25% satisfaction)
* Balance API costs vs. build-your-own at each scale
* Self-host models at 100M+ creators (70% cost reduction)

### 4. **Optimize for Speed, Then Efficiency**

* Pre-PMF: Ship fast, accept manual ops
* Post-PMF: Automate, optimize costs
* Enterprise: SLA-driven, cost per creator <$0.005/month

---

## 🚀 Next Steps (If Selected)

### Week 1-2: Prototype Validation

* [ ] Build Instagram ingestion DAG (10K creators)
* [ ] Implement identity resolution with Claude API
* [ ] Test embedding generation pipeline (sample 1K creators)
* [ ] Validate cost assumptions with real workloads

### Week 3-4: MVP Deployment

* [ ] Deploy to AWS staging environment
* [ ] Implement basic search API (keyword + filters)
* [ ] Set up monitoring dashboards (CloudWatch)
* [ ] Onboard 3-5 design partners for feedback

### Month 2-3: PMF Validation

* [ ] Launch private beta (50 customers)
* [ ] A/B test ranking algorithms
* [ ] Measure NDCG@10, customer satisfaction
* [ ] Iterate based on feedback

---

## 📚 Technical Stack Summary

<pre class="font-ui border-border-100/50 overflow-x-scroll w-full rounded border-[0.5px] shadow-[0_2px_12px_hsl(var(--always-black)/5%)]"><table class="bg-bg-100 min-w-full border-separate border-spacing-0 text-sm leading-[1.88888] whitespace-normal"><thead class="border-b-border-100/50 border-b-[0.5px] text-left"><tr class="[tbody>&]:odd:bg-bg-500/10"><th class="text-text-000 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] px-2 [&:not(:first-child)]:border-l-[0.5px]">Layer</th><th class="text-text-000 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] px-2 [&:not(:first-child)]:border-l-[0.5px]">Technology</th><th class="text-text-000 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] px-2 [&:not(:first-child)]:border-l-[0.5px]">Rationale</th></tr></thead><tbody><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>API</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">API Gateway + Lambda/ECS</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Serverless for variable load, ECS for stateful services</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Compute</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">ECS Fargate, Lambda, Airflow (EKS)</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Auto-scaling, Spot instances for cost optimization</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Orchestration</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Apache Airflow</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Complex DAG logic, retry mechanisms, rich ecosystem</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Database</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Aurora PostgreSQL (Serverless v2)</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Serverless scaling, multi-region support, RLS</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>NoSQL</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">DynamoDB</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">High-velocity writes, GSI flexibility, TTL</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Cache</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">ElastiCache Redis</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Rate limiting, session cache, token buckets</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Data Lake</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">S3 (Intelligent-Tiering)</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Cost-effective archival, lifecycle policies</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Vector DB</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Pinecone</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Purpose-built for similarity search, managed service</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Search</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">OpenSearch (Phase 2)</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Keyword search, faceted navigation</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>AI</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">OpenAI (embeddings), Anthropic (classification)</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Best-in-class models, negotiate enterprise pricing</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>CDN</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">CloudFront</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">API response caching, global distribution</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Monitoring</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">CloudWatch, X-Ray, Grafana, Datadog</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Comprehensive observability, cost tracking</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Auth</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Cognito / Auth0</td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Managed authentication, multi-tenancy</td></tr></tbody></table></pre>

---

## 🎓 Key Learnings & Insights

1. **AI costs are the dominant expense** (50-60% of total) - negotiate enterprise pricing early or self-host at scale
2. **Manual processes are acceptable pre-PMF** - don't over-automate before product validation
3. **Hybrid retrieval beats pure vector or keyword** - combine semantic, keyword, and filter-based search for best results
4. **Partitioning is essential at scale** - monthly partitions in Aurora enable efficient archival and query performance
5. **Multi-tenancy from day 1** - retrofitting is painful; RLS + tenant_id in all tables from the start
6. **Cost per creator decreases with scale** - $0.009 @ 1M → $0.005 @ 50M → $0.006 @ 250M (multi-region overhead)
7. **Observability is not optional** - monitor NDCG@10, latency, cost per creator from week 1

---

## 📝 Evaluation Criteria Self-Assessment

<pre class="font-ui border-border-100/50 overflow-x-scroll w-full rounded border-[0.5px] shadow-[0_2px_12px_hsl(var(--always-black)/5%)]"><table class="bg-bg-100 min-w-full border-separate border-spacing-0 text-sm leading-[1.88888] whitespace-normal"><thead class="border-b-border-100/50 border-b-[0.5px] text-left"><tr class="[tbody>&]:odd:bg-bg-500/10"><th class="text-text-000 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] px-2 [&:not(:first-child)]:border-l-[0.5px]">Criterion</th><th class="text-text-000 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] px-2 [&:not(:first-child)]:border-l-[0.5px]">Evidence in Submission</th></tr></thead><tbody><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Systems thinking</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">End-to-end architecture diagram, clear data flow, component interactions</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Scalability</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">3-phase roadmap (1M → 50M → 250M), cost model, trade-off analysis</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Data problem breakdown</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Ingestion (rate limits, retries), enrichment (AI pipeline), retrieval (hybrid search)</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Product instincts</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Phase 1 focuses on PMF validation, delays premature optimization</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Practical AI use</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">Embeddings for semantic search, LLM for classification, cost-aware deployment</td></tr><tr class="[tbody>&]:odd:bg-bg-500/10"><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]"><strong>Clear communication</strong></td><td class="border-t-border-100/50 [&:not(:first-child)]:-x-[hsla(var(--border-100) / 0.5)] border-t-[0.5px] px-2 [&:not(:first-child)]:border-l-[0.5px]">2,800-word design doc, detailed code comments, visual diagrams</td></tr></tbody></table></pre>

---

## 🔗 Quick Links

* **Architecture Diagram** : Interactive React component (first artifact)
* **Design Write-up** : Comprehensive 8-section document
* **Airflow DAG** : `instagram_creator_ingestion_dag.py`
* **Database Schemas** : PostgreSQL + DynamoDB definitions
* **OpenAPI Spec** : REST API with 10+ endpoints
* **Embedding Prototype** : Python notebook with evaluation metrics
* **Cost Model** : 1M / 50M / 250M creator scenarios
* **Roadmap** : 18-month phased scaling plan

---

## 💬 Questions for the Interview

1. **Product Strategy** : How do you prioritize between breadth (more platforms) vs. depth (better quality for existing platforms)?
2. **Technical Trade-offs** : At what creator count would you switch from Pinecone to self-hosted vector DB (e.g., pgvector, Milvus)?
3. **Business Model** : How does pricing (per-seat vs. per-API-call vs. enterprise) influence architecture decisions?
4. **Competitive Landscape** : What specific features would make this a 10x better product than existing solutions (Affable, CreatorIQ, Upfluence)?
5. **Team Structure** : For Phase 1-2, what's the ideal founding team composition (backend, ML, infra, product)?
