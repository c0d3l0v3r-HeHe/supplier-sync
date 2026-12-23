# The SupplierSync node agent: runs sync workers on this computer for a main computer on the local network (README.md).
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY agent.py .
COPY web ./web
ENV DATA_DIR=/data PYTHONUNBUFFERED=1
VOLUME /data
EXPOSE 8870 8871
CMD ["python", "agent.py"]
