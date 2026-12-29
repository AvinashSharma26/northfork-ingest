FROM python:3.13-slim
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app app
COPY data data
RUN useradd --create-home service && chown service /srv
USER service
ENV PYTHONUNBUFFERED=1
EXPOSE 8000
# Access log is off because it prints raw URLs; the app writes its own safe log.
CMD ["sh", "-c", "exec uvicorn --factory app.main:create_app --host 0.0.0.0 --port ${PORT:-8000} --no-access-log"]
