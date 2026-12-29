FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY main.py docker_import.py ./
CMD ["python", "-u", "docker_import.py"]
