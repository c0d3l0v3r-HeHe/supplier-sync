FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py .
COPY web ./web
ENV DATA_DIR=/var/lib/dashboard PYTHONUNBUFFERED=1
EXPOSE 8800
CMD ["python", "server.py", "--host", "0.0.0.0", "--port", "8800"]
