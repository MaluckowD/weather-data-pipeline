# ЛР №8. Потоковый конвейер погодных данных

Проект демонстрирует потоковую обработку погодных данных с использованием Apache Kafka, ClickHouse и Apache Airflow. CSV отправляется в Kafka, ClickHouse сохраняет исходные события и типизированные записи, а Airflow запускает инкрементальную обработку. Корректные данные попадают в аналитические витрины, ошибки в таблицу карантина.

## Датасет

Используется [india-weather-air-quality](https://huggingface.co/datasets/AkshayKarthick/india-weather-air-quality), файл `weather_daily.csv`: ежедневные погодные наблюдения по городам Индии. Файл содержит 126 550 строк, 50 городов и 14 полей за период с 1 января 2020 года по 5 декабря 2026 года. При отсутствии CSV скрипт загрузки скачивает его в `data/weather_daily.csv`.

## Структура проекта

- `compose.yaml`, `Dockerfile` — сервисы стенда и образ Airflow.
- `start.py` — запуск сервисов и создание пустых таблиц.
- `reset.py` — очистка Docker-данных проекта и запуск пустого стенда.
- `load.py` — отправка CSV и автоматическая проверка обработки.
- `data/` — файл датасета CSV.
- `scripts/download_data.py`, `profile_data.py` — загрузка и профилирование датасета.
- `scripts/stream_generator.py` — отправка CSV в Kafka с примерами некорректных сообщений.
- `scripts/stand.py` — общая логика команд управления стендом.
- `scripts/verify_pipeline.py` — проверка баланса записей и аналитических витрин.
- `scripts/benchmark.py` — замеры запросов ClickHouse и планы `EXPLAIN`.
- `dags/` — DAG наблюдения за Kafka и инкрементальной обработки.
- `sql/01_init.sql` — базы, таблицы и представления ClickHouse.
- `sql/02_checks.sql` — SQL-запросы для проверки результатов.
- `images/` — иллюстрации для отчёта.

Kafka watcher читает до 100 сообщений за один запуск оператора и фиксирует offsets в конце запуска.

## Копирование и запуск на Ubuntu VM

Склонируйте репозиторий на свой компьютер:

```bash
git clone URL_РЕПОЗИТОРИЯ
```

Откройте PowerShell и подключитесь к Ubuntu VM:

```powershell
$VmUser = Read-Host "Имя пользователя Ubuntu"
$VmIp = Read-Host "IP виртуальной машины"
ssh "$VmUser@$VmIp"
```

После клонирования откройте второе окно PowerShell. Укажите путь к папке клонированного проекта и скопируйте её на VM:

```powershell
$ProjectPath = Read-Host "Полный путь к папке проекта"
scp -r "$ProjectPath" "${VmUser}@${VmIp}:~/lr8_weather"
```

В SSH-сеансе запустите чистый стенд и загрузите данные:

```bash
cd ~/lr8_weather
python3 reset.py
python3 load.py
```

`reset.py` удаляет данные только Compose-проекта `lr8-weather`. Чтобы сохранить текущее состояние, вместо сброса выполните `python3 start.py`, затем `python3 load.py`.

## Подключение DBeaver и Airflow

Cоздайте в DBeaver подключение ClickHouse:

- Хост: `192.168.56.101`
- Порт: `8123`
- База данных: `default`
- Пользователь: `admin`
- Пароль: `admin`

Airflow откройте в браузере по адресу `http://192.168.56.101:8080`, логин `admin`, пароль `admin`. Если адрес VM отличается, подставьте его вместо `192.168.56.101`.

## Проверка запуска

В терминале Ubuntu проверьте состояние сервисов и наличие DAG:

```bash
cd ~/lr8_weather
docker compose ps
```

Для проверки обработки на свежем стенде выполните `python3 load.py` и дождитесь `passed: true` и `Full pipeline verification PASSED.` Для замеров ClickHouse:

```bash
python3 scripts/benchmark.py --runs 5
```
