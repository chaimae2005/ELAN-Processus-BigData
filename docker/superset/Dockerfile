FROM apache/superset:4.1.1
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.10 "pyhive[hive_pure_sasl]==0.7.0" thrift==0.16.0 requests
COPY superset_config.py /app/pythonpath/superset_config.py
COPY bootstrap_dashboard.py /app/bootstrap_dashboard.py
USER superset
