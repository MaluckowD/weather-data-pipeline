FROM apache/airflow:2.11.0-python3.11
RUN pip install --no-cache-dir 'apache-airflow==2.11.0' \
    'apache-airflow-providers-clickhousedb==1.0.1' \
    'apache-airflow-providers-common-sql==1.32.0' \
    'apache-airflow-providers-apache-kafka==1.10.0' && pip check
