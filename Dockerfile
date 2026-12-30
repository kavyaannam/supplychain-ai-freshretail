FROM python:3.12-slim
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd --uid 10001 --create-home tower && mkdir data && chown tower data
COPY *.py index.html report.json ./
COPY knowledge knowledge
COPY retail_knowledge retail_knowledge
COPY fixtures/demo.csv fixtures/
USER tower
RUN python pipeline.py fixtures/demo.csv data/control.db
EXPOSE 8000
HEALTHCHECK CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/health',timeout=3)"
CMD ["uvicorn","app:app","--host","0.0.0.0","--port","8000"]
