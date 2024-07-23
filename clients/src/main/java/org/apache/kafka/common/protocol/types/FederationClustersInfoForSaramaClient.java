package org.apache.kafka.common.protocol.types;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.*;

public class FederationClustersInfoForSaramaClient {
	private String originClusterId;
	private String localCluster;
	private String remoteCluster;
	private int clusterSeq;

	public FederationClustersInfoForSaramaClient setOriginClusterId(String clusterId) {
		this.originClusterId = clusterId;
		return this;
	}

	public FederationClustersInfoForSaramaClient setLocalCluster(String localCluster) {
		this.localCluster = localCluster;
		return this;
	}

	public FederationClustersInfoForSaramaClient setRemoteCluster(String remoteCluster) {
		this.remoteCluster = remoteCluster;
		return this;
	}

	public FederationClustersInfoForSaramaClient setClusterSeq(int clusterSeq) {
		this.clusterSeq = clusterSeq;
		return this;
	}

	public String getLocalCluster() {
		return localCluster;
	}

	public String getRemoteCluster() {
		return remoteCluster;
	}

	public int getClusterSeq() {
		return clusterSeq;
	}

	public String getOriginClusterId() {
		return originClusterId;
	}

	public String toJsonString() throws JsonProcessingException {
		return new ObjectMapper().writeValueAsString(this);
	}
}
