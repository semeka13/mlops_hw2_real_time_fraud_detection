import os
import json
import logging
import time
import psycopg2
from psycopg2 import pool
from confluent_kafka import Consumer, KafkaError

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_SCORING_TOPIC = os.getenv("KAFKA_SCORING_TOPIC", "scoring")
DB_HOST = os.getenv("DB_HOST", "postgres")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "fraud_detection")
DB_USER = os.getenv("DB_USER", "fraud_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "fraud_password")


class DatabaseWriter:
    def __init__(self):
        self.consumer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'group.id': 'db-writer-group',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True
        }
        
        self.db_pool = None
        self.init_db_pool()
        
        self.consumer = Consumer(self.consumer_config)
        self.consumer.subscribe([KAFKA_SCORING_TOPIC])
        logger.info(f"Subscribed to Kafka topic: {KAFKA_SCORING_TOPIC}")
        
    def init_db_pool(self):
        max_retries = 10
        retry_delay = 5
        
        for attempt in range(max_retries):
            try:
                self.db_pool = psycopg2.pool.SimpleConnectionPool(
                    1, 10,
                    host=DB_HOST,
                    port=DB_PORT,
                    database=DB_NAME,
                    user=DB_USER,
                    password=DB_PASSWORD
                )
                logger.info("Successfully connected to PostgreSQL database")
                return
            except psycopg2.OperationalError as e:
                logger.warning(f"Attempt {attempt + 1}/{max_retries} - Failed to connect to database: {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                else:
                    logger.error("Failed to connect to database after all retries")
                    raise
    
    def insert_transaction_score(self, transaction_id, score, fraud_flag):
        conn = None
        try:
            conn = self.db_pool.getconn()
            cursor = conn.cursor()
            
            query = """
                INSERT INTO transactions_scores (transaction_id, score, fraud_flag)
                VALUES (%s, %s, %s)
                ON CONFLICT (transaction_id) 
                DO UPDATE SET 
                    score = EXCLUDED.score,
                    fraud_flag = EXCLUDED.fraud_flag,
                    created_at = CURRENT_TIMESTAMP
            """
            cursor.execute(query, (transaction_id, score, fraud_flag))
            conn.commit()
            cursor.close()
            logger.debug(f"Inserted transaction {transaction_id} with score {score:.4f}, fraud_flag={fraud_flag}")
            return True
            
        except Exception as e:
            logger.error(f"Error inserting transaction {transaction_id}: {e}")
            if conn:
                conn.rollback()
            return False
        finally:
            if conn:
                self.db_pool.putconn(conn)
    
    def process_messages(self):
        logger.info("Starting to consume messages from Kafka...")
        
        try:
            while True:
                msg = self.consumer.poll(1.0)
                
                if msg is None:
                    continue
                    
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug('Reached end of partition')
                    else:
                        logger.error(f'Kafka error: {msg.error()}')
                    continue
                
                try:
                    message_value = msg.value().decode('utf-8')
                    data = json.loads(message_value)
                    
                    if isinstance(data, list) and len(data) > 0:
                        record = data[0]
                        transaction_id = record.get('transaction_id')
                        score = record.get('score')
                        fraud_flag = record.get('fraud_flag')
                        
                        if transaction_id and score is not None and fraud_flag is not None:
                            self.insert_transaction_score(transaction_id, score, fraud_flag)
                        else:
                            logger.warning(f"Missing required fields in message: {data}")
                    else:
                        logger.warning(f"Unexpected message format: {data}")
                        
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to decode JSON message: {e}")
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    
        except KeyboardInterrupt:
            logger.info("Shutting down gracefully...")
        finally:
            self.consumer.close()
            if self.db_pool:
                self.db_pool.closeall()
            logger.info("Database writer service stopped")


if __name__ == "__main__":
    logger.info("Starting Database Writer Service...")
    writer = DatabaseWriter()
    writer.process_messages()


