FROM python:3.11-slim
WORKDIR /app
COPY pyproject.toml ./
COPY streamscope ./streamscope
COPY pipelines ./pipelines
RUN pip install --no-cache-dir '.[kafka]'
EXPOSE 8501
CMD ["python","-m","streamscope.cli","serve","--host","0.0.0.0"]
