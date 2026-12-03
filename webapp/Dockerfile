FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY Home.py csv_export.py ./
COPY pages/ ./pages/

EXPOSE 8501

CMD ["streamlit", "run", "Home.py", "--server.address=0.0.0.0", "--server.port=8501"]