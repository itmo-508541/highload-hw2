FROM python:3.12.11-slim-bookworm
WORKDIR /hw
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
ENV PYTHONUNBUFFERED=1
# exec-форма: python работает как PID 1 и сам получает SIGTERM от docker stop
ENTRYPOINT ["python", "-u", "-m", "app.cli"]
