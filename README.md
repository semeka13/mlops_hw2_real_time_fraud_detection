# Real-Time Fraud Detection System

DISCLAIMER

Сервис подготовлен в демонстрационных целях для студентов курса МТС ШАД 2025 в рамках занятий по MLOps. Датасеты предоставлены в рамках соревнования https://www.kaggle.com/competitions/teta-ml-1-2025

Система для обнаружения мошеннических транзакций в реальном времени с использованием ML-модели и Kafka для потоковой обработки данных.

## 🏗️ Архитектура

Компоненты системы:
1. **`interface`** (Streamlit UI):
   
   Создан для удобной симуляции потоковых данных с транзакциями. Реальный продукт использовал бы прямой поток данных из других систем.
    - Имитирует отправку транзакций в Kafka через CSV-файлы.
    - Генерирует уникальные ID для транзакций.
    - Загружает транзакции отдельными сообщениями формата JSON в топик kafka `transactions`.
    - Отображает аналитику по результатам скоринга:
      - 10 последних фродовых транзакций
      - Гистограмма распределения скоров последних 100 транзакций
    
   ![UI Screenshot](ui.png)

2. **`fraud_detector`** (ML Service):
   - Загружает предобученную модель CatBoost (`my_catboost.cbm`).
   - Выполняет препроцессинг данных:
     - Извлечение временных признаков
     - Гео-расстояния
     - Кодирование категориальных переменных
   - Производит скоринг с порогом 0.98.
   - Выгружает результат скоринга в топик kafka `scoring`

3. **`db_writer`** (Database Writer Service):
   - Читает сообщения из топика Kafka `scoring`
   - Парсит результаты скоринга (transaction_id, score, fraud_flag)
   - Записывает данные в PostgreSQL базу данных
   - Обрабатывает дубликаты с помощью ON CONFLICT
   - Логирует все операции

4. **`postgres`** (PostgreSQL Database):
   - Хранит результаты скоринга всех транзакций
   - Таблица `transactions_scores` с полями:
     - `id` - автоинкрементный первичный ключ
     - `transaction_id` - уникальный идентификатор транзакции
     - `score` - скор модели (вероятность фрода)
     - `fraud_flag` - флаг фрода (0 или 1)
     - `created_at` - время обработки транзакции
   - Индексы для быстрого поиска по fraud_flag и created_at

5. **Kafka Infrastructure**:
   - Zookeeper + Kafka брокер
   - `kafka-setup`: автоматически создает топики `transactions` и `scoring`
   - Kafka UI: веб-интерфейс для мониторинга сообщений (порт 8080)

## 🚀 Быстрый старт

### Требования
- Docker 20.10+
- Docker Compose 2.0+

### Подготовка данных

Перед первым запуском необходимо добавить тренировочные данные:

1. Скачайте `train.csv` из соревнования: https://www.kaggle.com/competitions/teta-ml-1-2025
2. Поместите файл в: `fraud_detector/train_data/train.csv`

Без этого файла сервис fraud_detector не запустится!

### Запуск
```bash
git clone https://github.com/semeka13/mlops_hw2_real_time_fraud_detection.git
cd mlops_hw2_real_time_fraud_detection

# Сборка и запуск всех сервисов
docker compose up --build

```

Важно: При первом запуске подождите 60-90 секунд для полной инициализации:
1. Kafka и PostgreSQL станут "healthy"
2. kafka-setup создаст топики и завершит работу
3. fraud_detector и db_writer автоматически запустятся после создания топиков
4. Все сервисы будут готовы к работе

Проверка готовности:
```bash
docker compose ps
# Все сервисы должны быть "Up", postgres и kafka "(healthy)"
```

После запуска:
- **Streamlit UI**: http://localhost:8501
- **Kafka UI**: http://localhost:8080
- **PostgreSQL**: порт 5432 (доступ: fraud_user/fraud_password)
- **Логи сервисов**: 
  ```bash
  docker compose logs <service_name>  # Например: fraud_detector, db_writer, kafka, interface
  ```

## 🛠️ Использование

### 1. Загрузка данных:

 - Загрузите CSV через интерфейс Streamlit. Для тестирования работы проекта используется файл формата `test.csv` из соревнования https://www.kaggle.com/competitions/teta-ml-1-2025

### 2. Мониторинг:
 - **Kafka UI**: Просматривайте сообщения в топиках transactions и scoring
 - **Логи обработки**: /app/logs/service.log внутри контейнера fraud_detector
 - **Streamlit UI - вкладка "Результаты скоринга"**: 
   - Нажмите кнопку "Обновить результаты" для получения актуальных данных
   - Просмотр последних фродовых транзакций
   - Анализ распределения скоров

### 3. Результаты:

 - Скоринговые оценки пишутся в топик scoring в формате:
    ```json
    [{
      "score": 0.995, 
      "fraud_flag": 1, 
      "transaction_id": "d6b0f7a0-8e1a-4a3c-9b2d-5c8f9d1e2f3a"
    }]
    ```
 - Результаты автоматически сохраняются в PostgreSQL базу данных
 - Доступ к данным через Streamlit UI или напрямую через PostgreSQL клиент
## 📁 Структура проекта
```
.
├── fraud_detector/         # ML сервис скоринга
│   ├── app/
│   │   └── app.py         # Kafka Consumer/Producer
│   ├── src/
│   │   ├── preprocessing.py  # Логика препроцессинга
│   │   └── scorer.py         # ML-модель и предсказания
│   ├── models/
│   │   └── my_catboost.cbm   # Предобученная модель
│   ├── train_data/
│   │   └── train.csv         # Данные для препроцессинга
│   ├── Dockerfile
│   └── requirements.txt
├── db_writer/              # Сервис записи в БД
│   ├── app.py             # Kafka Consumer => PostgreSQL Writer
│   ├── Dockerfile
│   └── requirements.txt
├── interface/              # Streamlit UI
│   ├── app.py             # Веб-интерфейс с аналитикой
│   ├── Dockerfile
│   └── requirements.txt
├── init.sql               # Инициализация схемы БД
├── docker-compose.yaml    # Оркестрация всех сервисов
└── README.md
```

## ⚙️ Настройки

### Kafka
```yml
Топики:
- transactions (входные данные)
- scoring (результаты скоринга)

Репликация: 1 (для разработки)
Партиции: 3
```

### PostgreSQL
```yml
База данных: fraud_detection
Пользователь: fraud_user
Пароль: fraud_password
Порт: 5432

Таблица: transactions_scores
- id SERIAL PRIMARY KEY
- transaction_id VARCHAR(255) UNIQUE
- score FLOAT
- fraud_flag INTEGER
- created_at TIMESTAMP
```

### Прямое подключение к PostgreSQL
Для прямого доступа к базе данных:
```bash
docker exec -it <postgres_container_id> psql -U fraud_user -d fraud_detection
```

## 🔧 Troubleshooting


### Проблема: db_writer показывает ошибку "UNKNOWN_TOPIC"
Эта ошибка не должна появляться, так как db_writer запускается только после создания топиков. 
Если все же видите:
```bash
# Проверьте что топики созданы
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Если топики есть, перезапустите db_writer
docker compose restart db_writer

# Проверьте логи (ошибки больше не должно быть)
docker compose logs db_writer | tail -10
```

*Примечание:* 

Для полной функциональности убедитесь, что:
1. Модель `my_catboost.cbm` размещена в `fraud_detector/models/` 
2. Тренировочные данные находятся в `fraud_detector/train_data/`
3. Порты 8080, 8501, 9095 и 5432 свободны на хосте
