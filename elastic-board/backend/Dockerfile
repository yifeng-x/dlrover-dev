FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY main.py ./
COPY elastic_board ./elastic_board
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["python", "main.py"]
