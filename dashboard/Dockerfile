FROM python:3.11-slim
RUN pip install --no-cache-dir streamlit==1.40.2 altair pandas psycopg2-binary
WORKDIR /app
COPY app.py .
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501", "--browser.gatherUsageStats=false", "--theme.base=light"]
