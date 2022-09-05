REPO?=image.cestc.cn/cmq/kafka
KAFKA_VERSION:=2.8.2
SCALA_VERSION:=2.10
TAG:=${KAFKA_VERSION}-latest
ARCH=amd64
#amd64/arm64


buildx: clean preBuildx
	@echo "it will buildx multiarch docker image"
	docker buildx build --no-cache --platform 'linux/arm64,linux/amd64'  -t $(REPO):$(TAG) -f Dockerfile --build-arg kafka_version=${KAFKA_VERSION} --build-arg scala_version=${SCALA_VERSION} ./ --push

preBuildx: compileAndTgzKafka
	@echo "The preparation of the image"
	if [ ! -d core/build/distributions ]; then echo "no compile kafka" && exit 1; fi
	if [ ! -d kafka-$(KAFKA_VERSION) ]; then mkdir kafka-$(KAFKA_VERSION); fi
	tar -zxvf core/build/distributions/kafka_$(SCALA_VERSION)-$(KAFKA_VERSION)-SNAPSHOT.tgz -C kafka-$(KAFKA_VERSION)
	chmod 777 -R kafka-$(KAFKA_VERSION) rootfs prebuildfs

compileAndTgzKafka:
	@echo "Compile Kafka Code and tgz "
	./gradlew -PscalaVersion=$(SCALA_VERSION) releaseTarGz

clean:
	rm -rf kafka-$(KAFKA_VERSION)
	./gradlew clean