# Version FIJADA (T-036): `3.11-slim` flota dentro de la linea 3.11.x.
FROM python:3.11.14-slim

WORKDIR /app

RUN pip install --no-cache-dir aiohttp

COPY traffic_generator.py .

CMD ["python", "traffic_generator.py"]
