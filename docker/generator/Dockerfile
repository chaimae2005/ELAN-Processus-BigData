FROM python:3.11-slim
WORKDIR /gen
RUN pip install --no-cache-dir confluent-kafka==2.6.1 psycopg2-binary==2.9.10
COPY generator ./generator
ENTRYPOINT ["python", "-m", "generator.generator"]
