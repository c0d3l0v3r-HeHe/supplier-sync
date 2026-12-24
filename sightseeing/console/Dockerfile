# The sightseeing console. Build context: the sightseeing/ folder (see docker-compose.yml), so the schema file comes along.
FROM python:3.12-slim
WORKDIR /app
COPY console/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY db/schema.sql console/server.py ./
COPY console/web ./web
ENV DATA_DIR=/var/lib/console PYTHONUNBUFFERED=1
EXPOSE 8800
CMD ["python", "server.py", "--host", "0.0.0.0", "--port", "8800"]
