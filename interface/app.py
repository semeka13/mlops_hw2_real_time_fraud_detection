import streamlit as st
import pandas as pd
from kafka import KafkaProducer
import json
import time
import os
import uuid
import psycopg2
import plotly.express as px
import plotly.graph_objects as go

# Конфигурация Kafka
KAFKA_CONFIG = {
    "bootstrap_servers": os.getenv("KAFKA_BROKERS", "kafka:9092"),
    "topic": os.getenv("KAFKA_TOPIC", "transactions")
}

# Конфигурация БД
DB_CONFIG = {
    "host": os.getenv("DB_HOST", "postgres"),
    "port": os.getenv("DB_PORT", "5432"),
    "database": os.getenv("DB_NAME", "fraud_detection"),
    "user": os.getenv("DB_USER", "fraud_user"),
    "password": os.getenv("DB_PASSWORD", "fraud_password")
}

def load_file(uploaded_file):
    """Загрузка CSV файла в DataFrame"""
    try:
        return pd.read_csv(uploaded_file)
    except Exception as e:
        st.error(f"Ошибка загрузки файла: {str(e)}")
        return None

def send_to_kafka(df, topic, bootstrap_servers):
    """Отправка данных в Kafka с уникальным ID транзакции"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            security_protocol="PLAINTEXT"
        )
        
        # Генерация уникальных ID для всех транзакций
        df['transaction_id'] = [str(uuid.uuid4()) for _ in range(len(df))]
        
        progress_bar = st.progress(0)
        total_rows = len(df)
        
        for idx, row in df.iterrows():
            # Отправляем данные вместе с ID
            producer.send(
                topic, 
                value={
                    "transaction_id": row['transaction_id'],
                    "data": row.drop('transaction_id').to_dict()
                }
            )
            progress_bar.progress((idx + 1) / total_rows)
            time.sleep(0.01)
            
        producer.flush()
     
        return True
    except Exception as e:
        st.error(f"Ошибка отправки данных: {str(e)}")
        return False


def get_db_connection():
    """Создание подключения к PostgreSQL"""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        return conn
    except Exception as e:
        st.error(f"Ошибка подключения к базе данных: {str(e)}")
        return None


def get_fraud_transactions(limit=10):
    """Получение последних фродовых транзакций из БД"""
    conn = get_db_connection()
    if conn is None:
        return None
    
    try:
        query = """
            SELECT transaction_id, score, fraud_flag, created_at
            FROM transactions_scores
            WHERE fraud_flag = 1
            ORDER BY created_at DESC
            LIMIT %s
        """
        df = pd.read_sql_query(query, conn, params=(limit,))
        return df
    except Exception as e:
        st.error(f"Ошибка получения данных: {str(e)}")
        return None
    finally:
        conn.close()


def get_score_distribution(limit=100):
    """Получение распределения скоров для последних транзакций"""
    conn = get_db_connection()
    if conn is None:
        return None
    
    try:
        query = """
            SELECT score, fraud_flag, created_at
            FROM transactions_scores
            ORDER BY created_at DESC
            LIMIT %s
        """
        df = pd.read_sql_query(query, conn, params=(limit,))
        return df
    except Exception as e:
        st.error(f"Ошибка получения данных: {str(e)}")
        return None
    finally:
        conn.close()

# Инициализация состояния
if "uploaded_files" not in st.session_state:
    st.session_state.uploaded_files = {}

# Настройка внешнего вида
st.set_page_config(
    page_title="Fraud Detection System",
    page_icon="🔍",
    layout="wide"
)

# Главный заголовок
st.title("🔍 Система детекции фродовых транзакций")

# Создание вкладок
tab1, tab2 = st.tabs(["📤 Отправка данных", "📊 Результаты скоринга"])

# Вкладка 1: Отправка данных в Kafka
with tab1:
    st.header("📤 Отправка данных в Kafka")
    
    # Блок загрузки файлов
    uploaded_file = st.file_uploader(
        "Загрузите CSV файл с транзакциями",
        type=["csv"]
    )
    
    if uploaded_file and uploaded_file.name not in st.session_state.uploaded_files:
        # Добавляем файл в состояние
        st.session_state.uploaded_files[uploaded_file.name] = {
            "status": "Загружен",
            "df": load_file(uploaded_file)
        }
        st.success(f"Файл {uploaded_file.name} успешно загружен!")
    
    # Список загруженных файлов
    if st.session_state.uploaded_files:
        st.subheader("🗂 Список загруженных файлов")
        
        for file_name, file_data in st.session_state.uploaded_files.items():
            cols = st.columns([4, 2, 2])
            
            with cols[0]:
                st.markdown(f"**Файл:** `{file_name}`")
                st.markdown(f"**Статус:** `{file_data['status']}`")
            
            with cols[2]:
                if st.button(f"Отправить {file_name}", key=f"send_{file_name}"):
                    if file_data["df"] is not None:
                        with st.spinner("Отправка..."):
                            success = send_to_kafka(
                                file_data["df"],
                                KAFKA_CONFIG["topic"],
                                KAFKA_CONFIG["bootstrap_servers"]
                            )
                            if success:
                                st.session_state.uploaded_files[file_name]["status"] = "Отправлен"
                                st.rerun()
                    else:
                        st.error("Файл не содержит данных")

with tab2:
    st.header("📊 Результаты скоринга")
    
    if st.button("🔄 Обновить результаты", use_container_width=True):
        st.rerun()
    
    st.divider()
    
    st.subheader("🚨 Последние фродовые транзакции")
    
    fraud_df = get_fraud_transactions(limit=10)
    
    if fraud_df is not None and len(fraud_df) > 0:
        fraud_df['score'] = fraud_df['score'].apply(lambda x: f"{x:.4f}")
        fraud_df['created_at'] = pd.to_datetime(fraud_df['created_at']).dt.strftime('%Y-%m-%d %H:%M:%S')
        
        fraud_df_display = fraud_df.rename(columns={
            'transaction_id': 'ID транзакции',
            'score': 'Скор',
            'fraud_flag': 'Флаг фрода',
            'created_at': 'Время обработки'
        })
        
        st.dataframe(fraud_df_display, use_container_width=True, hide_index=True)
        st.info(f"📊 Найдено фродовых транзакций: **{len(fraud_df)}**")
    elif fraud_df is not None:
        st.warning("⚠️ Фродовых транзакций пока не обнаружено")
    else:
        st.error("❌ Не удалось получить данные из базы данных")
    
    st.divider()
    
    st.subheader("📈 Распределение скоров последних 100 транзакций")
    
    score_df = get_score_distribution(limit=100)
    
    if score_df is not None and len(score_df) > 0:
        fig = go.Figure()
        
        fig.add_trace(go.Histogram(
            x=score_df['score'],
            name='Все транзакции',
            nbinsx=30,
            marker_color='lightblue',
            opacity=0.7
        ))
        
        fraud_scores = score_df[score_df['fraud_flag'] == 1]['score']
        if len(fraud_scores) > 0:
            fig.add_trace(go.Histogram(
                x=fraud_scores,
                name='Фродовые транзакции',
                nbinsx=30,
                marker_color='red',
                opacity=0.7
            ))
        
        fig.update_layout(
            title='Распределение скоров модели',
            xaxis_title='Скор',
            yaxis_title='Количество транзакций',
            barmode='overlay',
            height=500,
            hovermode='x unified'
        )
        
        st.plotly_chart(fig, use_container_width=True)
        
        col1, col2, col3, col4 = st.columns(4)
        with col1:
            st.metric("Всего транзакций", len(score_df))
        with col2:
            fraud_count = len(score_df[score_df['fraud_flag'] == 1])
            st.metric("Фродовых", fraud_count)
        with col3:
            st.metric("Средний скор", f"{score_df['score'].mean():.4f}")
        with col4:
            st.metric("Макс. скор", f"{score_df['score'].max():.4f}")
        
    elif score_df is not None:
        st.warning("⚠️ В базе данных пока нет обработанных транзакций")
    else:
        st.error("❌ Не удалось получить данные из базы данных")