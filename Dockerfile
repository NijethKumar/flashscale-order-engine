FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts

ENV PORT=8080
ENV DB_PATH=/app/data/flashscale.db
RUN mkdir -p /app/data

EXPOSE 8080
CMD ["python", "-m", "app.server"]
