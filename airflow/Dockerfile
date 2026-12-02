FROM my-airflow:dbt

USER airflow

COPY requirements.txt /tmp/capstone-requirements.txt

RUN python -m pip uninstall -y dbt-snowflake

RUN python -m pip install --no-cache-dir \
    "apache-airflow==3.3.2" \
    -r /tmp/capstone-requirements.txt

RUN python -m pip check