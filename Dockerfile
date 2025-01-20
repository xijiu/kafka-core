ARG GLOBAL_BUILD_BASEIMAGE=image.cestc.cn/release/cclinux2209:22.09.2-master-15-1
FROM ${GLOBAL_BUILD_BASEIMAGE}
LABEL maintainer ="jinmancang <jinmancang@cestc.cn>"
ARG kafka_version=2.8.2
ARG scala_version=${SCALA_VERSION:-2.12}
LABEL maintainer = "Bitnami <containers@bitnami.com>"
COPY certs /
COPY prebuildfs /
COPY rootfs /

# Install required system packages and dependencies
RUN dnf install -y --nodocs java-11-openjdk socat openssl nc krb5-workstation net-tools iputils\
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
