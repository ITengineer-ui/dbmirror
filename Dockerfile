FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
RUN useradd --create-home --uid 10001 app
WORKDIR /app
COPY . .
RUN pip install ".[mssql,postgres]"
USER app
ENTRYPOINT ["dbmirror"]
CMD ["--help"]
