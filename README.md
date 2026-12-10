# ДЗ2 — заказы в Airflow

Использую первые 10 заказов из генератора Faker с seed `2026`. Они сохранены в `sample_data/batch_001.json` и `sample_data/batch_002.json`, по 5 заказов в каждом файле. Теперь Airflow сохраняет исходные данные в STG, а PostgreSQL приводит их к нужным типам в ODS. [ДЗ1](https://github.com/7marianaai/first-etl-pipeline)

DAG и Docker Compose сделаны по примеру урока 4, проверки качества — по примеру урока 3. [Урок 4](https://github.com/boyar-vd/HSE_DE_2026/tree/main/lesson_4) · [Урок 3](https://github.com/boyar-vd/HSE_DE_2026/tree/main/lesson_3)

## Слои и загрузка

```text
JSON → extract_to_stg → STG → check_quality → load_ods → ODS
```

| Таблица | Что хранит и какой ключ | Поля и типы |
|---|---|---|
| `stg.orders` | Одна строка из JSON. Ключ — `(batch_id, row_no)` | `row_no` — `INTEGER`. `batch_id`, `order_id`, `order_date_text`, `customer_id`, `amount_text`, `status_text` — `TEXT` |
| `stg.batches` | Один файл. Ключ — `batch_id` | `batch_id` и `sha256` — `TEXT`. `loaded_at` и `processed_at` — `TIMESTAMPTZ` |
| `ods.orders` | Один заказ. Ключ — `order_id` | `order_id UUID`, `order_date TIMESTAMP`, `user_id INTEGER`, `amount NUMERIC(10,2)`, `status VARCHAR(50)`, `loaded_at TIMESTAMPTZ` |

STG сохраняет каждый новый пакет. При повторе сверяем SHA-256 файла. В ODS загружаем строки выбранного `batch_id`. В SQL разбираем дату, меняем запятую в сумме на точку и приводим статус к нижнему регистру без пробелов по краям. Добавляем новые UUID через `ON CONFLICT DO NOTHING` и записываем `processed_at` в той же транзакции. При повторе обработанного пакета вставка пропускается.

Генератор создаёт каждый заказ один раз, поэтому источник работает только на добавление. Опоздавшие заказы попадут в ODS с пакетом, в котором пришли. Во втором пакете есть заказ от 2 октября, сделанный раньше любого заказа из первого пакета.

## Запуск

Команды выполняются из папки `hw_2`.

```bash
cp .env.example .env
docker compose up --build -d --wait
docker compose exec -T airflow-scheduler airflow dags unpause orders_etl
```

Настройки подключения и логин с паролем берутся из `.env`. В Airflow откройте DAG `orders_etl` и смотрите запуски во вкладке Grid. [Интерфейс Airflow](http://127.0.0.1:18080)

Запускайте по одной команде. Дождитесь окончания запуска и проверьте число строк перед следующим запуском.

```bash
docker compose exec -T airflow-scheduler airflow dags trigger orders_etl \
  --run-id demo_001 --conf '{"batch_id":"batch_001"}'
docker compose exec -T airflow-scheduler airflow dags trigger orders_etl \
  --run-id demo_002 --conf '{"batch_id":"batch_002"}'
docker compose exec -T airflow-scheduler airflow dags trigger orders_etl \
  --run-id demo_002_repeat --conf '{"batch_id":"batch_002"}'
docker compose exec -T airflow-scheduler airflow dags trigger orders_etl \
  --run-id demo_bad --conf '{"batch_id":"batch_bad"}'
```

## Проверка результата

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SELECT * FROM stg.batches ORDER BY batch_id;
SELECT * FROM stg.orders WHERE batch_id = 'batch_001' ORDER BY row_no;
SELECT * FROM ods.orders ORDER BY order_date, order_id LIMIT 5;
SQL

docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < sql/05_counts.sql
```

`check_quality` проверяет дубли UUID (`unique`) и пустые значения в пяти исходных полях (`not_null`). В `batch_bad` есть повтор UUID и строка без суммы. Обе проверки нашли по одному нарушению, задача получила `failed`. Строки пакета остались в STG.

| Запуск | Пакет | STG в пакете, строк / UUID | ODS, строк / UUID | Результат |
|---|---|---:|---:|---|
| `demo_001` | `batch_001` | 5 / 5 | 5 / 5 | `success` |
| `demo_002` | `batch_002` | 5 / 5 | 10 / 10 | `success` |
| `demo_002_repeat` | `batch_002` | 5 / 5 | 10 / 10 | `success` |
| `demo_bad` | `batch_bad` | 3 / 2 | 10 / 10 | `failed` |

До и после повтора второго пакета контрольная сумма ODS совпала. [Логи и результаты SQL](evidence/runs.log)

![Graph успешного запуска](evidence/graph.png)
