# ЛР № 8. Потоковая обработка погодных данных

## Датасет

[India Weather & Air Quality](https://huggingface.co/datasets/AkshayKarthick/india-weather-air-quality) содержит ежедневные наблюдения за погодой в 50 городах Индии. В файле `weather_daily.csv` — 126 550 строк и 14 полей за период с 1 января 2020 года по 5 декабря 2026 года. Если файла нет в `data/`, скрипт `load.py` скачает его автоматически.

## Копирование на виртуальную машину

На компьютере нужны Git и клиент OpenSSH. На Ubuntu VM нужны Python 3.11 или новее, Docker и Docker Compose. Пользователь VM должен иметь доступ к Docker.

Откройте PowerShell в удобной папке и выполните команды в одном окне. Они скопируют проект в домашнюю папку на VM и откроют терминал Ubuntu.

```powershell
git clone https://github.com/MaluckowD/weather-data-pipeline.git lr8_weather
$VmUser = Read-Host "Имя пользователя Ubuntu"
$VmIp = Read-Host "IP виртуальной машины"
$Vm = "$VmUser@$VmIp"
scp -r .\lr8_weather "${Vm}:~/"
ssh $Vm
```

## Запуск и проверка

В терминале Ubuntu запустите стенд. При первом запуске таблицы будут пустыми. Повторный запуск сохраняет данные.

```bash
cd ~/lr8_weather
python3 start.py
docker compose ps -a
```

Загрузите CSV и отдельно проверьте результат обработки.

```bash
python3 load.py
python3 scripts/verify_pipeline.py --expected 126550 --timeout 1800
```

`load.py` завершается после появления 126 550 уникальных сообщений в `staging.weather_raw`. Airflow обрабатывает их независимо. Вручную запускать DAG не требуется.

Для одной полной загрузки на пустом стенде ожидается `"passed": true`, 111 364 корректные строки, 15 186 ошибочных, `pending: 0` и `duplicate_targets: 0`.

### Проверка Kafka и замеры ClickHouse

Проверьте обе группы потребителей. После завершения чтения у каждой группы во всех трёх партициях должно быть `LAG = 0`. Группа Airflow может дочитать сообщения позже, чем завершится проверка таблиц.

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe \
  --group clickhouse_weather_group --group airflow_kafka_watcher_group
```

Для сравнения запросов к сырым данным, очищенной таблице и месячной витрине выполните пять повторений.

```bash
python3 scripts/benchmark.py --runs 5
```

### Повторный запуск с нуля

**Команда удалит данные ClickHouse, сообщения и позиции чтения Kafka, метаданные и логи Airflow проекта `lr8-weather`.** Затем она заново поднимет стенд и загрузит CSV.

```bash
python3 reset.py --load
python3 scripts/verify_pipeline.py --expected 126550 --timeout 1800
```

Для сброса без загрузки CSV выполните `python3 reset.py`.

## Подключение с компьютера

Вместо `VM_IP` укажите IP виртуальной машины, который использовали для SSH.

| Сервис | Адрес | Пользователь | Пароль |
|---|---|---|---|
| Airflow в браузере | `http://VM_IP:8080` | `admin` | `admin` |
| ClickHouse в DBeaver | Хост `VM_IP`, порт `8123`, база `default` | `admin` | `admin` |

## Структура проекта

- `compose.yaml`, `Dockerfile` — сервисы стенда и образ Airflow.
- `scripts/stand.py`, `scripts/init_env.py` — логика команд запуска, сброса и загрузки, подготовка `.env`.
- `scripts/download_data.py`, `scripts/profile_data.py` — скачивание CSV в `data/` и проверка структуры файла.
- `scripts/stream_generator.py` — отправка данных в три партиции Kafka с добавлением бизнес-ошибок и повреждённого JSON.
- `dags/weather_kafka_watcher_dag.py` — ожидание сообщений Kafka, проверка их поступления в ClickHouse и запуск ETL.
- `dags/weather_incremental_etl_dag.py` — отбор новых строк по времени загрузки, разделение на корректные и ошибочные записи, проверка баланса.
- `sql/01_init.sql` — создание баз, таблиц, представлений и витрин ClickHouse.
- `sql/02_checks.sql` — запросы для проверки результатов в DBeaver.
- `scripts/verify_pipeline.py` — проверка баланса строк, дубликатов, пропусков и обеих витрин.
- `scripts/benchmark.py` — замеры запросов и планы выполнения `EXPLAIN`.
- `images/` — иллюстрации для отчёта.
