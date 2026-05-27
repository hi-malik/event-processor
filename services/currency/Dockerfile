FROM python:3.12-slim
WORKDIR /srv
COPY server.py /srv/server.py
RUN pip install --no-cache-dir fastapi==0.115.5 "uvicorn[standard]==0.32.1"
EXPOSE 8080
CMD ["uvicorn", "server:app", "--host", "0.0.0.0", "--port", "8080"]
