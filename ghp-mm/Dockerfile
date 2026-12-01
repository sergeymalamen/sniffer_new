FROM python:3.11-slim

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

COPY app.py /app.py
COPY run.sh /run.sh

RUN chmod +x /run.sh

CMD ["/run.sh"]
