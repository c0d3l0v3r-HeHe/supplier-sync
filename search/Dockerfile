FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir aiohttp==3.14.5 "psycopg[binary]==3.3.9" confluent-kafka redis
COPY common/mapping.py common/offers.py ./
COPY search/*.py ./
COPY search/web ./web
ENV PYTHONUNBUFFERED=1
CMD ["python", "server.py"]
