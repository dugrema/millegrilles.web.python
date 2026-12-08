FROM nexus.maple.maceroc.com/docker_millegrilles/millegrilles/messages_python:2026.8.39 AS stage1

ARG PIP_INDEX_URL=https://pypi.org/simple/
ARG PIP_TRUSTED_HOST=pypi.org

ENV KEY_PATH=/run/secrets/key_cert.pem \
    XKEY_PATH=/run/secrets/xkey.pem \
    CA_PATH=/run/secrets/millegrille.cert.pem \
    MQ_HOSTNAME=mq \
    MQ_PORT=5673 \
    REDIS_HOSTNAME=redis \
    REDIS_PASSWORD_PATH=/run/secrets/redis.txt \
    WEB_PORT=1443

# Install pip requirements
COPY requirements.txt $BUILD_FOLDER/requirements.txt
RUN pip3 install --no-cache-dir -r $BUILD_FOLDER/requirements.txt

FROM stage1

ARG VBUILD=2026.7.0
ARG PIP_INDEX_URL=https://pypi.org/simple/
ARG PIP_TRUSTED_HOST=pypi.org

EXPOSE 80 443

# Creer repertoire app, copier fichiers
COPY . $BUILD_FOLDER

# Pour offline build
#ENV PIP_FIND_LINKS=$BUILD_FOLDER/pip \
#    PIP_RETRIES=0 \
#    PIP_NO_INDEX=true

RUN cd $BUILD_FOLDER/  && \
    python3 ./setup.py install

CMD ["-m", "server", "--verbose"]
