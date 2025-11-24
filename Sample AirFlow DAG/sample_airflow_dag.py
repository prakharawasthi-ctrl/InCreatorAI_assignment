"""
InCreator AI - Instagram Creator Ingestion DAG
Orchestrates multi-platform creator data pipeline with AI enrichment
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.sqs import SqsPublishOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable
import json
import requests
from typing import List, Dict, Any
import hashlib


# Configuration
INSTAGRAM_API_BASE = "https://graph.instagram.com/v21.0"
S3_BUCKET = "increator-data-lake"
S3_RAW_PREFIX = "raw/instagram"
S3_PROCESSED_PREFIX = "processed/instagram"
POSTGRES_CONN_ID = "aurora_main"
RATE_LIMIT_REDIS_CONN = "elasticache_redis"
OPENAI_API_KEY = Variable.get("openai_api_key")
ANTHROPIC_API_KEY = Variable.get("anthropic_api_key")

# Default args for all tasks
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': True,
    'max_retry_delay': timedelta(hours=2),
}


def check_rate_limit(**context) -> str:
    """
    Check Instagram API rate limit using token bucket in Redis
    Returns: 'proceed' or 'skip' for branching
    """
    import redis
    
    redis_client = redis.Redis(
        host=Variable.get("redis_host"),
        port=6379,
        decode_responses=True
    )
    
    rate_key = "rate_limit:instagram:api_calls"
    window_key = "rate_limit:instagram:window_start"
    
    # Instagram Graph API: 200 calls/hour
    max_calls = 200
    window_seconds = 3600
    
    current_time = datetime.now().timestamp()
    window_start = redis_client.get(window_key)
    
    if not window_start or (current_time - float(window_start)) > window_seconds:
        # Reset window
        redis_client.set(window_key, current_time)
        redis_client.set(rate_key, 0)
        call_count = 0
    else:
        call_count = int(redis_client.get(rate_key) or 0)
    
    if call_count >= max_calls:
        context['ti'].xcom_push(key='rate_limit_hit', value=True)
        return 'skip_ingestion'
    
    return 'fetch_creator_batch'


def fetch_creator_batch(**context) -> List[Dict]:
    """
    Fetch batch of Instagram creators from discovery queue or search
    Priority: 1) Webhook updates, 2) Scheduled refresh, 3) New discovery
    """
    execution_date = context['execution_date']
    batch_size = 100
    
    # Check SQS queue for webhook events (high priority)
    import boto3
    sqs = boto3.client('sqs')
    queue_url = Variable.get("sqs_instagram_updates_queue")
    
    response = sqs.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=10,
        WaitTimeSeconds=5
    )
    
    creator_ids = []
    if 'Messages' in response:
        for msg in response['Messages']:
            body = json.loads(msg['Body'])
            creator_ids.append(body['creator_id'])
            sqs.delete_message(
                QueueUrl=queue_url,
                ReceiptHandle=msg['ReceiptHandle']
            )
    
    # If no webhook updates, fetch from scheduled refresh queue
    if not creator_ids:
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        
        # Get creators due for refresh (weekly for >10K followers)
        sql = """
        SELECT creator_id, platform_handle 
        FROM creators 
        WHERE platform = 'instagram'
          AND (
            (follower_count > 10000 AND last_updated_at < NOW() - INTERVAL '7 days')
            OR (follower_count <= 10000 AND last_updated_at < NOW() - INTERVAL '30 days')
          )
        ORDER BY last_updated_at ASC
        LIMIT %s
        """
        results = pg_hook.get_records(sql, parameters=(batch_size,))
        creator_ids = [row[0] for row in results]
    
    context['ti'].xcom_push(key='creator_ids', value=creator_ids)
    context['ti'].xcom_push(key='batch_size', value=len(creator_ids))
    
    return creator_ids


def ingest_from_instagram(**context) -> List[Dict]:
    """
    Fetch creator profiles and recent media from Instagram Graph API
    Handles pagination, rate limiting, and error recovery
    """
    creator_ids = context['ti'].xcom_pull(key='creator_ids', task_ids='fetch_creator_batch')
    access_token = Variable.get("instagram_access_token")
    
    creators_data = []
    
    for creator_id in creator_ids:
        try:
            # Fetch creator profile
            profile_url = f"{INSTAGRAM_API_BASE}/{creator_id}"
            params = {
                'fields': 'id,username,name,biography,followers_count,follows_count,media_count,profile_picture_url',
                'access_token': access_token
            }
            
            profile_resp = requests.get(profile_url, params=params, timeout=30)
            profile_resp.raise_for_status()
            profile_data = profile_resp.json()
            
            # Fetch recent media (last 10 posts)
            media_url = f"{INSTAGRAM_API_BASE}/{creator_id}/media"
            media_params = {
                'fields': 'id,caption,media_type,media_url,thumbnail_url,timestamp,like_count,comments_count',
                'limit': 10,
                'access_token': access_token
            }
            
            media_resp = requests.get(media_url, params=media_params, timeout=30)
            media_resp.raise_for_status()
            media_data = media_resp.json()
            
            creators_data.append({
                'creator_id': creator_id,
                'platform': 'instagram',
                'profile': profile_data,
                'recent_media': media_data.get('data', []),
                'fetched_at': datetime.utcnow().isoformat()
            })
            
            # Increment rate limit counter
            import redis
            redis_client = redis.Redis(host=Variable.get("redis_host"), port=6379)
            redis_client.incr("rate_limit:instagram:api_calls")
            
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 429:  # Rate limit exceeded
                context['ti'].xcom_push(key='rate_limit_exceeded', value=True)
                raise  # Trigger retry with backoff
            elif e.response.status_code == 404:  # Creator not found
                print(f"Creator {creator_id} not found, marking as deleted")
                continue
            else:
                raise
    
    context['ti'].xcom_push(key='creators_data', value=creators_data)
    return creators_data


def store_raw_data_s3(**context) -> List[str]:
    """
    Store raw JSON data in S3 data lake for auditability and reprocessing
    Partitioned by date: s3://bucket/raw/instagram/year=2024/month=11/day=24/
    """
    creators_data = context['ti'].xcom_pull(key='creators_data', task_ids='ingest_from_instagram')
    execution_date = context['execution_date']
    
    s3_hook = S3Hook(aws_conn_id='aws_default')
    s3_keys = []
    
    date_partition = f"year={execution_date.year}/month={execution_date.month:02d}/day={execution_date.day:02d}"
    
    for creator in creators_data:
        # Generate unique filename
        creator_id = creator['creator_id']
        timestamp = datetime.utcnow().strftime('%Y%m%d_%H%M%S')
        filename = f"{creator_id}_{timestamp}.json"
        
        s3_key = f"{S3_RAW_PREFIX}/{date_partition}/{filename}"
        
        # Upload to S3
        s3_hook.load_string(
            string_data=json.dumps(creator, indent=2),
            key=s3_key,
            bucket_name=S3_BUCKET,
            replace=True
        )
        
        s3_keys.append(s3_key)
    
    context['ti'].xcom_push(key='s3_raw_keys', value=s3_keys)
    return s3_keys


def generate_embeddings(**context) -> Dict[str, List[float]]:
    """
    Generate content embeddings using OpenAI API for semantic search
    Concatenates bio + recent post captions for creator representation
    """
    creators_data = context['ti'].xcom_pull(key='creators_data', task_ids='ingest_from_instagram')
    
    embeddings_map = {}
    
    for creator in creators_data:
        creator_id = creator['creator_id']
        
        # Prepare text for embedding
        bio = creator['profile'].get('biography', '')
        
        # Get recent post captions (max 10 posts)
        captions = []
        for media in creator['recent_media'][:10]:
            if media.get('caption'):
                captions.append(media['caption'])
        
        combined_text = f"{bio}\n\n" + "\n".join(captions)
        
        # Truncate to ~8000 chars (rough token limit)
        if len(combined_text) > 8000:
            combined_text = combined_text[:8000]
        
        # Call OpenAI Embeddings API
        response = requests.post(
            'https://api.openai.com/v1/embeddings',
            headers={
                'Authorization': f'Bearer {OPENAI_API_KEY}',
                'Content-Type': 'application/json'
            },
            json={
                'model': 'text-embedding-3-large',
                'input': combined_text,
                'dimensions': 1536  # Compress from 3072 to 1536
            },
            timeout=60
        )
        
        response.raise_for_status()
        embedding = response.json()['data'][0]['embedding']
        
        embeddings_map[creator_id] = embedding
    
    context['ti'].xcom_push(key='embeddings_map', value=embeddings_map)
    return embeddings_map


def llm_classify_creators(**context) -> Dict[str, Dict]:
    """
    Use Anthropic Claude to classify creators into categories
    and generate brand safety scores
    """
    creators_data = context['ti'].xcom_pull(key='creators_data', task_ids='ingest_from_instagram')
    
    classification_results = {}
    
    categories = [
        "Fashion & Beauty", "Fitness & Health", "Gaming", "Technology",
        "Food & Cooking", "Travel", "Parenting", "Finance & Business",
        "Education", "Entertainment", "Sports", "Lifestyle"
    ]
    
    for creator in creators_data:
        creator_id = creator['creator_id']
        
        # Prepare context for LLM
        bio = creator['profile'].get('biography', '')
        username = creator['profile'].get('username', '')
        
        # Sample recent captions
        recent_captions = []
        for media in creator['recent_media'][:5]:
            if media.get('caption'):
                recent_captions.append(media['caption'][:200])
        
        prompt = f"""Analyze this Instagram creator and provide:
1. Up to 3 relevant categories from: {', '.join(categories)}
2. Brand safety score (0.0 to 1.0, where 1.0 is completely brand-safe)
3. Brief reasoning

Creator Profile:
- Username: {username}
- Bio: {bio}
- Recent Post Captions: {' | '.join(recent_captions)}

Return ONLY valid JSON in this format:
{{
  "categories": ["Category1", "Category2"],
  "confidence_scores": [0.95, 0.80],
  "brand_safety_score": 0.92,
  "reasoning": "Brief explanation"
}}"""

        response = requests.post(
            'https://api.anthropic.com/v1/messages',
            headers={
                'x-api-key': ANTHROPIC_API_KEY,
                'anthropic-version': '2023-06-01',
                'content-type': 'application/json'
            },
            json={
                'model': 'claude-sonnet-4-20250514',
                'max_tokens': 1000,
                'messages': [
                    {'role': 'user', 'content': prompt}
                ]
            },
            timeout=60
        )
        
        response.raise_for_status()
        
        # Parse LLM response
        llm_text = response.json()['content'][0]['text']
        
        # Extract JSON (remove markdown if present)
        llm_text = llm_text.replace('```json', '').replace('```', '').strip()
        classification = json.loads(llm_text)
        
        classification_results[creator_id] = classification
    
    context['ti'].xcom_push(key='classification_results', value=classification_results)
    return classification_results


def calculate_engagement_metrics(**context) -> Dict[str, Dict]:
    """
    Calculate engagement rate, posting frequency, and audience quality indicators
    """
    creators_data = context['ti'].xcom_pull(key='creators_data', task_ids='ingest_from_instagram')
    
    metrics_map = {}
    
    for creator in creators_data:
        creator_id = creator['creator_id']
        profile = creator['profile']
        media = creator['recent_media']
        
        followers = profile.get('followers_count', 1)  # Avoid division by zero
        
        if not media:
            metrics_map[creator_id] = {
                'engagement_rate': 0.0,
                'avg_likes': 0,
                'avg_comments': 0,
                'posting_frequency': 0.0
            }
            continue
        
        # Calculate average engagement
        total_likes = sum(m.get('like_count', 0) for m in media)
        total_comments = sum(m.get('comments_count', 0) for m in media)
        total_engagements = total_likes + total_comments
        
        avg_likes = total_likes / len(media)
        avg_comments = total_comments / len(media)
        avg_engagement = total_engagements / len(media)
        
        # Engagement rate = (avg engagement / followers) * 100
        engagement_rate = (avg_engagement / followers) * 100
        
        # Posting frequency (posts per week)
        if len(media) >= 2:
            oldest_post = datetime.fromisoformat(media[-1]['timestamp'].replace('Z', '+00:00'))
            newest_post = datetime.fromisoformat(media[0]['timestamp'].replace('Z', '+00:00'))
            days_diff = (newest_post - oldest_post).days or 1
            posting_frequency = (len(media) / days_diff) * 7
        else:
            posting_frequency = 0.0
        
        metrics_map[creator_id] = {
            'engagement_rate': round(engagement_rate, 4),
            'avg_likes': int(avg_likes),
            'avg_comments': int(avg_comments),
            'posting_frequency': round(posting_frequency, 2)
        }
    
    context['ti'].xcom_push(key='metrics_map', value=metrics_map)
    return metrics_map


def upsert_to_aurora(**context) -> int:
    """
    Upsert creator profiles and metrics to Aurora PostgreSQL
    Uses ON CONFLICT UPDATE for idempotency
    """
    creators_data = context['ti'].xcom_pull(key='creators_data', task_ids='ingest_from_instagram')
    classification_results = context['ti'].xcom_pull(key='classification_results', task_ids='llm_classify_creators')
    metrics_map = context['ti'].xcom_pull(key='metrics_map', task_ids='calculate_engagement_metrics')
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    
    upsert_count = 0
    
    for creator in creators_data:
        creator_id = creator['creator_id']
        profile = creator['profile']
        
        classification = classification_results.get(creator_id, {})
        metrics = metrics_map.get(creator_id, {})
        
        sql = """
        INSERT INTO creators (
            creator_id, platform, platform_handle, display_name, bio_text,
            follower_count, engagement_rate, category_tags, brand_safety_score,
            avg_likes, avg_comments, posting_frequency, last_updated_at
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW()
        )
        ON CONFLICT (creator_id, platform) 
        DO UPDATE SET
            display_name = EXCLUDED.display_name,
            bio_text = EXCLUDED.bio_text,
            follower_count = EXCLUDED.follower_count,
            engagement_rate = EXCLUDED.engagement_rate,
            category_tags = EXCLUDED.category_tags,
            brand_safety_score = EXCLUDED.brand_safety_score,
            avg_likes = EXCLUDED.avg_likes,
            avg_comments = EXCLUDED.avg_comments,
            posting_frequency = EXCLUDED.posting_frequency,
            last_updated_at = NOW()
        """
        
        params = (
            creator_id,
            'instagram',
            profile.get('username'),
            profile.get('name'),
            profile.get('biography'),
            profile.get('followers_count', 0),
            metrics.get('engagement_rate', 0.0),
            json.dumps(classification.get('categories', [])),
            classification.get('brand_safety_score', 0.0),
            metrics.get('avg_likes', 0),
            metrics.get('avg_comments', 0),
            metrics.get('posting_frequency', 0.0)
        )
        
        pg_hook.run(sql, parameters=params)
        upsert_count += 1
    
    context['ti'].xcom_push(key='upsert_count', value=upsert_count)
    return upsert_count


def update_vector_database(**context) -> int:
    """
    Upload embeddings to Pinecone for semantic search
    Includes metadata filters for hybrid retrieval
    """
    creators_data = context['ti'].xcom_pull(key='creators_data', task_ids='ingest_from_instagram')
    embeddings_map = context['ti'].xcom_pull(key='embeddings_map', task_ids='generate_embeddings')
    classification_results = context['ti'].xcom_pull(key='classification_results', task_ids='llm_classify_creators')
    metrics_map = context['ti'].xcom_pull(key='metrics_map', task_ids='calculate_engagement_metrics')
    
    import pinecone
    
    pinecone.init(
        api_key=Variable.get("pinecone_api_key"),
        environment=Variable.get("pinecone_environment")
    )
    
    index_name = "creator-embeddings-prod"
    index = pinecone.Index(index_name)
    
    vectors_to_upsert = []
    
    for creator in creators_data:
        creator_id = creator['creator_id']
        profile = creator['profile']
        
        embedding = embeddings_map.get(creator_id)
        classification = classification_results.get(creator_id, {})
        metrics = metrics_map.get(creator_id, {})
        
        if not embedding:
            continue
        
        # Prepare metadata for filtering
        metadata = {
            'creator_id': creator_id,
            'platform': 'instagram',
            'username': profile.get('username'),
            'follower_count': profile.get('followers_count', 0),
            'engagement_rate': metrics.get('engagement_rate', 0.0),
            'categories': classification.get('categories', []),
            'brand_safety_score': classification.get('brand_safety_score', 0.0),
            'last_updated': datetime.utcnow().isoformat()
        }
        
        vectors_to_upsert.append((
            creator_id,  # vector ID
            embedding,   # dense vector
            metadata     # filterable metadata
        ))
    
    # Batch upsert to Pinecone (max 100 vectors per request)
    batch_size = 100
    for i in range(0, len(vectors_to_upsert), batch_size):
        batch = vectors_to_upsert[i:i+batch_size]
        index.upsert(vectors=batch, namespace='instagram')
    
    return len(vectors_to_upsert)


def send_completion_metrics(**context):
    """
    Send DAG completion metrics to CloudWatch and monitoring
    """
    import boto3
    
    cloudwatch = boto3.client('cloudwatch')
    
    batch_size = context['ti'].xcom_pull(key='batch_size', task_ids='fetch_creator_batch')
    upsert_count = context['ti'].xcom_pull(key='upsert_count', task_ids='upsert_to_aurora')
    
    execution_time = (datetime.now() - context['execution_date']).total_seconds()
    
    metrics = [
        {
            'MetricName': 'CreatorsProcessed',
            'Value': upsert_count,
            'Unit': 'Count',
            'Dimensions': [
                {'Name': 'Platform', 'Value': 'instagram'},
                {'Name': 'DAG', 'Value': context['dag'].dag_id}
            ]
        },
        {
            'MetricName': 'DAGExecutionTime',
            'Value': execution_time,
            'Unit': 'Seconds',
            'Dimensions': [
                {'Name': 'Platform', 'Value': 'instagram'}
            ]
        }
    ]
    
    cloudwatch.put_metric_data(
        Namespace='InCreatorAI/Ingestion',
        MetricData=metrics
    )
    
    print(f"✅ DAG completed: {upsert_count} creators processed in {execution_time:.2f}s")


# Define the DAG
with DAG(
    dag_id='instagram_creator_ingestion',
    default_args=default_args,
    description='Ingest and enrich Instagram creator profiles with AI classification',
    schedule_interval='0 3 * * *',  # Daily at 3 AM UTC
    start_date=datetime(2024, 11, 1),
    catchup=False,
    max_active_runs=1,
    tags=['ingestion', 'instagram', 'ai-enrichment']
) as dag:
    
    # Task: Check rate limit
    check_rate = BranchPythonOperator(
        task_id='check_rate_limit',
        python_callable=check_rate_limit
    )
    
    # Task: Skip if rate limit hit
    skip_ingestion = EmptyOperator(
        task_id='skip_ingestion'
    )
    
    # Task: Fetch creator batch
    fetch_batch = PythonOperator(
        task_id='fetch_creator_batch',
        python_callable=fetch_creator_batch
    )
    
    # Task: Ingest from Instagram API
    ingest_data = PythonOperator(
        task_id='ingest_from_instagram',
        python_callable=ingest_from_instagram
    )
    
    # Task: Store raw data in S3
    store_raw = PythonOperator(
        task_id='store_raw_data_s3',
        python_callable=store_raw_data_s3
    )
    
    # Parallel enrichment tasks
    generate_embed = PythonOperator(
        task_id='generate_embeddings',
        python_callable=generate_embeddings
    )
    
    classify_llm = PythonOperator(
        task_id='llm_classify_creators',
        python_callable=llm_classify_creators
    )
    
    calc_metrics = PythonOperator(
        task_id='calculate_engagement_metrics',
        python_callable=calculate_engagement_metrics
    )
    
    # Task: Upsert to Aurora
    upsert_aurora = PythonOperator(
        task_id='upsert_to_aurora',
        python_callable=upsert_to_aurora
    )
    
    # Task: Update Pinecone
    update_vector_db = PythonOperator(
        task_id='update_vector_database',
        python_callable=update_vector_database
    )
    
    # Task: Send metrics
    send_metrics = PythonOperator(
        task_id='send_completion_metrics',
        python_callable=send_completion_metrics
    )
    
    # Define task dependencies
    check_rate >> [skip_ingestion, fetch_batch]
    fetch_batch >> ingest_data >> store_raw
    store_raw >> [generate_embed, classify_llm, calc_metrics]
    [generate_embed, classify_llm, calc_metrics] >> upsert_aurora
    upsert_aurora >> update_vector_db >> send_metrics