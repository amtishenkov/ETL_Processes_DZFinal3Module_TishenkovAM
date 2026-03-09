from airflow import DAG
from airflow.operators.python import PythonOperator
from pymongo import MongoClient
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values
import pandas as pd
import json
from datetime import datetime, timedelta
from typing import Dict, List, Any, Tuple

MONGO_URI = "mongodb://admin:admin@mongodb:27017/"
MONGO_DB = "marketplace_db_mongo"
POSTGRES_CONN_ID = "postgres_default"

COLLECTION_TO_TABLE = {
    'UserSessions': 'usersessions',
    'EventLogs': 'eventlogs',
    'SupportTickets': 'supporttickets',
    'UserRecommendations': 'userrecommendations',
    'ModerationQueue': 'moderationqueue'
}

PRIMARY_KEYS = {
    'UserSessions': 'session_id',
    'EventLogs': 'event_id',
    'SupportTickets': 'ticket_id',
    'UserRecommendations': 'user_id',
    'ModerationQueue': 'review_id'
}

CHILD_TABLE_CONFLICTS = {
    'usersessions_pages_visited': ['session_id', 'page'],
    'usersessions_actions': ['session_id', 'action'],
    'eventlogs_details': ['event_id', 'page', 'product_id'],
    'moderationqueue_flags': ['review_id', 'flag']
}


def parse_details(details: Any) -> Tuple[str, str]:
    if not details or not isinstance(details, dict):
        return None, None
    
    page = details.get('page')
    
    product_id = None
    if page and '/products/' in page:
        prod_num = page.split('/products/')[1]
        product_id = "prod_" + prod_num.zfill(3)
    
    return page, product_id


def convert_to_serializable(obj: Any) -> Any:
    """
    Конвертирует datetime объекты в строки для JSON сериализации.
    """
    if isinstance(obj, datetime):
        return obj.isoformat()
    elif isinstance(obj, dict):
        return {k: convert_to_serializable(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [convert_to_serializable(item) for item in obj]
    return obj


def flatten_document(doc: Dict, collection_name: str) -> Dict:
    result = {}
    
    if collection_name == 'UserSessions':
        result = {
            'session_id': doc.get('session_id'),
            'user_id': doc.get('user_id'),
            'start_time': doc.get('start_time'),
            'end_time': doc.get('end_time'),
            'device': doc.get('device')
        }
    
    elif collection_name == 'EventLogs':
        result = {
            'event_id': doc.get('event_id'),
            'timestamp': doc.get('timestamp'),
            'event_type': doc.get('event_type')
        }
    
    elif collection_name == 'SupportTickets':
        messages = doc.get('messages')
        result = {
            'ticket_id': doc.get('ticket_id'),
            'user_id': doc.get('user_id'),
            'status': doc.get('status'),
            'issue_type': doc.get('issue_type'),
            'messages': json.dumps(convert_to_serializable(messages)) if messages else None,
            'created_at': doc.get('created_at'),
            'updated_at': doc.get('updated_at')
        }
    
    elif collection_name == 'UserRecommendations':
        result = {
            'user_id': doc.get('user_id'),
            'recommended_products': doc.get('recommended_products'),
            'last_updated': doc.get('last_updated')
        }
    
    elif collection_name == 'ModerationQueue':
        result = {
            'review_id': doc.get('review_id'),
            'user_id': doc.get('user_id'),
            'product_id': doc.get('product_id'),
            'review_text': doc.get('review_text'),
            'rating': doc.get('rating'),
            'moderation_status': doc.get('moderation_status'),
            'submitted_at': doc.get('submitted_at')
        }
    
    return result


def extract_child_data(doc: Dict, collection_name: str) -> List[Dict]:
    child_records = []
    
    if collection_name == 'UserSessions':
        session_id = doc.get('session_id')
        
        pages_visited = doc.get('pages_visited', [])
        if pages_visited:
            for page in pages_visited:
                child_records.append({
                    'table': 'usersessions_pages_visited',
                    'data': {'session_id': session_id, 'page': page}
                })
        
        actions = doc.get('actions', [])
        if actions:
            for action in actions:
                child_records.append({
                    'table': 'usersessions_actions',
                    'data': {'session_id': session_id, 'action': action}
                })
    
    elif collection_name == 'EventLogs':
        event_id = doc.get('event_id')
        details = doc.get('details')
        
        if details and isinstance(details, dict):
            page, product_id = parse_details(details)
            if page:
                child_records.append({
                    'table': 'eventlogs_details',
                    'data': {
                        'event_id': event_id,
                        'page': page,
                        'product_id': product_id
                    }
                })
    
    elif collection_name == 'ModerationQueue':
        review_id = doc.get('review_id')
        flags = doc.get('flags', [])
        
        if flags:
            for flag in flags:
                child_records.append({
                    'table': 'moderationqueue_flags',
                    'data': {'review_id': review_id, 'flag': flag}
                })
    
    return child_records


def upsert_main_table(
    df: pd.DataFrame, 
    table_name: str, 
    pg_hook: PostgresHook, 
    conflict_columns: List[str]
) -> int:
    if df.empty:
        return 0
    
    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    
    try:
        columns = list(df.columns)
        columns_str = ', '.join(columns)
        
        data = []
        for _, row in df.iterrows():
            # ✅ Исправление: проверяем тип значения перед pd.isna()
            tuple_row = tuple(
                None if (isinstance(val, (int, float, str)) and pd.isna(val)) else val 
                for val in row.values
            )
            data.append(tuple_row)
        
        conflict_cols = ', '.join(conflict_columns)
        query = f"""
            INSERT INTO {table_name} ({columns_str})
            VALUES %s
            ON CONFLICT ({conflict_cols}) DO NOTHING
        """
        
        execute_values(cursor, query, data)
        conn.commit()
        
        return cursor.rowcount if cursor.rowcount else len(data)
    
    finally:
        cursor.close()
        conn.close()


def upsert_child_table(
    records: List[Dict], 
    table_name: str, 
    pg_hook: PostgresHook,
    conflict_columns: List[str]
) -> int:
    if not records:
        return 0
    
    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    
    try:
        columns = list(records[0].keys())
        columns_str = ', '.join(columns)
        
        data = [tuple(record[col] for col in columns) for record in records]
        
        conflict_cols = ', '.join(conflict_columns)
        query = f"""
            INSERT INTO {table_name} ({columns_str})
            VALUES %s
            ON CONFLICT ({conflict_cols}) DO NOTHING
        """
        
        execute_values(cursor, query, data)
        conn.commit()
        
        return cursor.rowcount if cursor.rowcount else len(data)
    
    finally:
        cursor.close()
        conn.close()


def replicate_collection(collection_name: str, **context) -> str:
    mongo_client = None
    try:
        mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        db = mongo_client[MONGO_DB]
        collection = db[collection_name]
        
        documents = list(collection.find())
        
        if not documents:
            return f"No data in {collection_name}"
        
        main_data = []
        child_records = {
            'usersessions_pages_visited': [],
            'usersessions_actions': [],
            'eventlogs_details': [],
            'moderationqueue_flags': []
        }
        
        for doc in documents:
            if '_id' in doc:
                del doc['_id']
            
            flattened = flatten_document(doc, collection_name)
            main_data.append(flattened)
            
            child_data = extract_child_data(doc, collection_name)
            for child in child_data:
                table = child['table']
                if table in child_records:
                    child_records[table].append(child['data'])
        
        df = pd.DataFrame(main_data)
        
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        table_name = COLLECTION_TO_TABLE[collection_name]
        pk_field = PRIMARY_KEYS[collection_name]
        
        main_count = upsert_main_table(df, table_name, pg_hook, [pk_field])
        
        for child_table, records in child_records.items():
            if records:
                conflict_cols = CHILD_TABLE_CONFLICTS.get(child_table, ['id'])
                upsert_child_table(records, child_table, pg_hook, conflict_cols)
        
        return f"Replicated {main_count} records from {collection_name}"
    
    finally:
        if mongo_client:
            mongo_client.close()


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'from_mongo_to_postgres',
    default_args=default_args,
    description='UPSERT репликация MongoDB → PostgreSQL',
    schedule_interval=None,
    catchup=False,
)

replication_tasks = []

for collection_name in COLLECTION_TO_TABLE.keys():
    task = PythonOperator(
        task_id=f'replicate_{collection_name.lower()}',
        python_callable=replicate_collection,
        op_kwargs={'collection_name': collection_name},
        dag=dag,
    )
    replication_tasks.append(task)