FROM python:3.11.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt pyproject.toml ./
RUN pip install --no-cache-dir -r requirements.txt
COPY src ./src
COPY sql ./sql
COPY scripts ./scripts
COPY tools ./tools
COPY tests ./tests
COPY dags/ /app/dags/
RUN pip install --no-cache-dir -e . && useradd -m app && chown -R app /app
USER app
CMD ["python","-c","print('retail image ok')"]
