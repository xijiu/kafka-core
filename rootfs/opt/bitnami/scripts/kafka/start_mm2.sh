#!/bin/bash
set -x
sed  "s/\${LOCAL_KAFKA}/$LOCAL_KAFKA/g" /opt/bitnami/kafka/config/mm2.properties -i
sed  "s/\${REMOTE_KAFKA}/$REMOTE_KAFKA/g" /opt/bitnami/kafka/config/mm2.properties -i
/opt/bitnami/kafka/bin/connect-mirror-maker.sh /opt/bitnami/kafka/config/mm2.properties --clusters $CLUSTER_KAFKA