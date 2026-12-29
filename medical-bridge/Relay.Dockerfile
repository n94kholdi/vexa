FROM python:3.12-slim
WORKDIR /relay
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && mkdir /spool && chown 10002:10002 /spool && chmod 700 /spool
COPY journal.py relay.py relay_service.py ./
USER 10002:10002
ENV BIND=0.0.0.0 PORT=8765 SPOOL_DIR=/spool
EXPOSE 8765
ENTRYPOINT ["python","-B","relay_service.py"]
