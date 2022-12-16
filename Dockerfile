FROM image.cestc.cn/baseos/java:1.8.0-0.0.3-centos8.4.2105-0.0.1
LABEL maintainer ="wubing <wubing@cestc.cn>"
ARG kafka_version=2.8.2
ARG scala_version=2.13
LABEL maintainer = "Bitnami <containers@bitnami.com>"
COPY certs /
COPY prebuildfs /
COPY rootfs /

# Install required system packages and dependencies
RUN dnf install -y --nodocs  socat openssl nc krb5-workstation net-tools\
    && dnf clean all

COPY kafka-${kafka_version}/kafka_${scala_version}-${kafka_version}-SNAPSHOT /opt/bitnami/kafka
ENV BITNAMI_APP_NAME="kafka" \
    BITNAMI_IMAGE_VERSION="${kafka_version}"
RUN ln -s /opt/bitnami/scripts/kafka/entrypoint.sh /entrypoint.sh \
    && ln -s /opt/bitnami/scripts/kafka/run.sh /run.sh \
    && chmod 777 /run.sh /entrypoint.sh \
    && mkdir -p /opt/bitnami/kafka/logs && chown 777 /opt/bitnami/kafka/logs -R

#USER 1001
EXPOSE 9092
ENTRYPOINT [ "/entrypoint.sh" ]
CMD [ "/run.sh" ]
