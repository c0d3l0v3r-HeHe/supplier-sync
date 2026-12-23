FROM python:3.12-slim
WORKDIR /app
COPY ingestor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common/mapping.py ./
COPY ingestor/ingestor.py ingestor/suppliers.json ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "ingestor.py"]
