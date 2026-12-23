FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir aiohttp==3.14.5 "psycopg[binary]==3.3.9" rapidfuzz==3.14.3
COPY *.py ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "service.py"]
