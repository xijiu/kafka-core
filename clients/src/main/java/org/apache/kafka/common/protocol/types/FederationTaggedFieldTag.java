package org.apache.kafka.common.protocol.types;

public class FederationTaggedFieldTag {
	public static final int METADATA_TAG = 101;
	public static final String METADATA_TAG_DOC = "This tag is placed in the unknowTaggedFields of a MetadataRequest, which is used to tell whether the request is sent by a client that supports federation mode";
	public static final int LIST_OFFSETS_TAG = 1;
	public static final String LIST_OFFSETS_TAG_DOC = "This tag is placed in the unknowTaggedFields of a ListOffsetsRequest, whose value, if present, indicates the source offset of a partition sent by client(this value is -1 if the partition is not a mirror partition)";
	public static final int OFFSET_COMMIT_IS_MM2_TAG = 10;
	public static final String OFFSET_COMMIT_IS_MM2_TAG_DOC = "This tag is placed in the unknowTaggedFields of a OffsetCommitRequest sent by MM2, which is a flag to indicate the request comes from MM2 and asks the broker to commit offsets for MM2";
	public static final int JOIN_GROUP_IS_MM2_TAG = 1;
	public static final String JOIN_GROUP_IS_MM2_TAG_DOC = "This tag is placed in the unknowTaggedFields of a JoinGroupRequest sent by MM2, which is a flag to notify the broker MM2 is about to consumer messages and broker cannot stop MM2 from joining group";

	public static final String SARAMA_CLIENT_MULTI_ACTIVE_INDICATOR = "__sarama_multi_active_indicator_topic";
}
