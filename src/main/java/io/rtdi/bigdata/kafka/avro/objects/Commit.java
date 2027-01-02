package io.rtdi.bigdata.kafka.avro.objects;

import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import org.apache.avro.AvroTypeException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.rtdi.bigdata.kafka.avro.AvroUtils;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroArray;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroBoolean;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroInt;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroLong;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroMap;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroString;
import io.rtdi.bigdata.kafka.avro.datatypes.RecordSchema;
import io.rtdi.bigdata.kafka.avro.recordbuilders.ValueSchema;

/**
 * Schema for a commit message, confirming that a table was loaded with 0..n rows.
 */
public class Commit extends GenericData.Record {

    /**
     * The value schema for a commit message.
     */
    public static ValueSchema commit_schema = new ValueSchema("commit", "A commit for a function to be called when certain events occur");
    /**
     * The Avro schema for a commit message.
     */
    public static final Schema avro_schema;
    private static final Schema avro_schema_topics;
    private static final Schema avro_schema_offset;
    static {
        RecordSchema offset = new RecordSchema("min_max_offsets", "the min/max offsets for a partition");
        offset.add("min_offset", AvroLong.create(), "the minimum offset for this partition", false);
        offset.add("max_offset", AvroLong.create(), "the maximum offset for this partition", false);
        offset.add("partition", AvroInt.create(), "the partition number", false);

        RecordSchema topics = new RecordSchema("topic_offsets", "the topic offsets for a commit");
        topics.add("topic_name", AvroString.create(), "the topic name", false);
        topics.add("schema_names", AvroArray.create(AvroString.create()), "the schema names for this topic", false);
        topics.add("offsets", new AvroMap(offset), "the offsets for this topic", false);

        commit_schema.add("commit_id", AvroString.create(), "the commit id", false);
        commit_schema.add("producer_name", AvroString.create(), "the producer name", false);
        commit_schema.add("commit_epoch_ns", AvroLong.create(), "the epoch timestamp in nanoseconds when the commit was issued", false);
        commit_schema.add("record_count", AvroInt.create(), "the number of records in this commit", true);
        commit_schema.add("rollback", AvroBoolean.create(), "if true, this commit is a rollback of this transaction", true);
        commit_schema.add("topics", new AvroMap(topics), "the topics and their offsets for this commit", true);
        commit_schema.setPrimaryKeys("commit_id", "producer_name");
        avro_schema = commit_schema.createSchema();
        avro_schema_topics = AvroUtils.getBaseSchema(avro_schema.getField("topics").schema()).getValueType();
        avro_schema_offset = AvroUtils.getBaseSchema(avro_schema_topics.getField("offsets").schema()).getValueType();
    }

    /**
     * Creates a new instance of this class.
     */
    public Commit() {
        super(avro_schema);
    }

    /**
     * Creates a new instance of this class.
     * @param commit_id the commit id
     * @param producer_name the producer name
     * @param commit_epoch_ns the commit epoch in nanoseconds
     * @param record_count the record count
     * @param rollback the rollback flag
     */
    public Commit(String commit_id, String producer_name, long commit_epoch_ns, Integer record_count, Boolean rollback) {
        this();
        this.put("commit_id", commit_id);
        this.put("producer_name", producer_name);
        this.put("commit_epoch_ns", commit_epoch_ns);
        this.put("record_count", record_count);
        this.put("rollback", rollback);
    }

    /**
     * Create a Commit instance from the Avro record data
     * 
     * @param data Avro record
     * @return the Commit instance
     * @throws AvroTypeException in case the record does not match the structure
     */
    public static Commit from(GenericData.Record data) throws AvroTypeException {
        if (data == null) {
            return null;
        } else if (data instanceof Commit c) {
            return c;
        } else {
            Commit t = new Commit();
            t.setCommit_id(AvroUtils.getAvroValue(data, "commit_id", String.class));
            t.setProducer_name(AvroUtils.getAvroValue(data, "producer_name", String.class));
            t.setCommit_epoch_ns(AvroUtils.getAvroValue(data, "commit_epoch_ns", Long.class));
            t.setRecord_count(AvroUtils.getAvroValue(data, "record_count", Integer.class));
            t.setRollback(AvroUtils.getAvroValue(data, "rollback", Boolean.class));
            t.setTopics(TopicOffsets.from(AvroUtils.getAvroMapOfRecords(data, "topics")));
            return t;
        }
    }
    
    /**
     * Serialize the record values into Json
     * @return the Commit values as string
     * @throws JsonProcessingException in case the object cannot be serialized
     */
    public String toRecordJson() throws JsonProcessingException {
		ObjectMapper om = AvroUtils.createJacksonOM();
		return om.writeValueAsString(this);
    }

	/**
	 * Deserializes a JSON payload into a {@link Commit} instance.
	 *
	 * @param json the JSON payload
	 * @return the parsed Commit instance
	 * @throws JsonMappingException if the JSON structure cannot be mapped
	 * @throws JsonProcessingException if the JSON payload cannot be read
	 */
	public static Commit fromRecordJson(String json) throws JsonMappingException, JsonProcessingException {
		ObjectMapper om = AvroUtils.createJacksonOM();
		return om.readValue(json, Commit.class);
	}

    @JsonIgnore
    public Schema getSchema() {
        return super.getSchema();
    }

    /**
     * Gets the commit id.
     * @return the commit id
     */
    @JsonProperty("commit_id")
    public String getCommit_id() {
        return AvroUtils.getAvroValue(this, "commit_id", String.class);
    }

    /**
     * Sets the commit id.
     * @param commit_id the commit id to set
     */
    public void setCommit_id(String commit_id) {
        this.put("commit_id", commit_id);
    }

    /**
     * Gets the producer name.
     * @return the producer name
     */
    public String getProducer_name() {
        return AvroUtils.getAvroValue(this, "producer_name", String.class);
    }
    /**
     * Sets the producer name.
     * @param producer_name the producer name to set
     */
    public void setProducer_name(String producer_name) {
        this.put("producer_name", producer_name);
    }

    /**
     * Gets the commit epoch in nanoseconds.
     * @return the commit epoch in nanoseconds
     */
    @JsonProperty("commit_epoch_ns")
    public long getCommit_epoch_ns() {
        return AvroUtils.getAvroValue(this, "commit_epoch_ns", Long.class);
    }

    /**
     * Sets the commit epoch in nanoseconds.
     * @param commit_epoch_ns the commit epoch in nanoseconds to set
     */
    public void setCommit_epoch_ns(long commit_epoch_ns) {
        this.put("commit_epoch_ns", commit_epoch_ns);
    }

    /**
     * Gets the record count.
     * @return the record count
     */
    @JsonProperty("record_count")
    public Integer getRecord_count() {
        return AvroUtils.getAvroValue(this, "record_count", Integer.class);
    }

    /**
     * Sets the record count.
     * @param record_count the record count to set
     */
    public void setRecord_count(Integer record_count) {
        this.put("record_count", record_count);
    }

    /**
     * Gets the rollback flag.
     * @return if true this message is a rollback of this transaction
     */
    @JsonProperty("rollback")
    public Boolean getRollback() {
        return AvroUtils.getAvroValue(this, "rollback", Boolean.class);
    }

    /**
     * Sets the rollback flag.
     * @param rollback the rollback flag to set
     */
    public void setRollback(Boolean rollback) {
        this.put("rollback", rollback);
    }

    @SuppressWarnings("unchecked")
	public static Map<String, TopicOffsets> castMapOfTopicOffsets(Object o) {
		if (o == null) {
			return null;
		} else if (o instanceof Map<?, ?> l) {
			for ( Entry<?, ?> obj : l.entrySet()) {
				if (!(obj.getValue() instanceof TopicOffsets)) {
					throw new AvroTypeException("The provided map value contains elements other than a TopicOffsets");
				} else if (!(obj.getKey() instanceof String)) {
					throw new AvroTypeException("The provided map key contains elements other than a String");
				}
			}
			return (Map<String, TopicOffsets>) o;
		} else {
			throw new AvroTypeException("The provided object is not a map");
		}
	}

    /**
     * Gets the topics and their offsets for this commit.
     * @return the topics and their offsets
     */
    @JsonProperty("topics")
    public java.util.Map<String, TopicOffsets> getTopics() {
        return castMapOfTopicOffsets(this.get("topics"));
    }

    /**
     * Sets the topics and their offsets for this commit.
     * @param topics the topics and their offsets to set
     */
    public void setTopics(java.util.Map<String, TopicOffsets> topics) {
        this.put("topics", topics);
    }


    /**
     * For each topic the list of schema names loaded and the min/max offsets for each partition is stored.
     */
    public static class TopicOffsets extends GenericData.Record {

        /**
         * Creates a new instance of this class.
         */
        public TopicOffsets() {
            super(avro_schema_topics);
        }

        /**
         * Creates a new instance of this class.
         * @param topic_name the parameter value
         */
        public TopicOffsets(String topic_name) {
            this();
            this.put("topic_name", topic_name);
        }

        private static Map<String, TopicOffsets> from(Map<String, GenericRecord> data) throws AvroTypeException {
            if (data == null) {
                return null;
            } else {
                Map<String, TopicOffsets> m = new HashMap<>();
                for(Entry<String, GenericRecord> e : data.entrySet()) {
                    m.put(e.getKey(), TopicOffsets.from(e.getValue()));
                }
                return m;
            }
        }

        private static TopicOffsets from(GenericRecord data) {
            if (data == null) {
                return null;
            } else if (data instanceof TopicOffsets t) {
                return t;
            } else {
                TopicOffsets t = new TopicOffsets();
                t.setTopicName(AvroUtils.getAvroValue(data, "topic_name", String.class));
                t.setSchemaNames(AvroUtils.getAvroListOfString(data, "schema_names"));
                t.setOffsets(MinMaxOffsets.from(AvroUtils.getAvroMapOfRecords(data, "offsets")));
                return t;
            }
        }

        @JsonIgnore
        public Schema getSchema() {
            return super.getSchema();
        }

        /**
         * Gets the topic name.
         * @return the topic name
         */
        @JsonProperty("topic_name")
        public String getTopic_name() {
            return AvroUtils.getAvroValue(this, "topic_name", String.class);
        }

        /**
         * Sets the topic name.
         * @param topic_name the topic name to set
         */
        @JsonProperty("topic_name")
        public void setTopicName(String topic_name) {
            this.put("topic_name", topic_name);
        }

        /**
         * Gets the list of schema names loaded for this topic.
         * @return the list of schema names
         */
        @JsonProperty("schema_names")
        public java.util.List<String> getSchemaNames() {
            return AvroUtils.getAvroListOfString(this, "schema_names");
        }

        /**
         * Sets the list of schema names loaded for this topic.
         * @param schema_names the list of schema names to set
         */
        public void setSchemaNames(java.util.List<String> schema_names) {
            this.put("schema_names", schema_names);
        }

        /**
         * Gets the offsets for this topic.
         * @return the offsets
         */
        @JsonProperty("offsets")
        public java.util.Map<String, MinMaxOffsets> getOffsets() {
            return MinMaxOffsets.from(AvroUtils.getAvroMapOfRecords(this, "offsets"));
        }

        /**
         * Sets the offsets for this topic.
         * @param offsets the offsets to set
         */
        public void setOffsets(java.util.Map<String, MinMaxOffsets> offsets) {
            this.put("offsets", offsets);
        }

    }

    /**
     * Represents the minimum and maximum offsets for a partition.
     */
    public static class MinMaxOffsets extends GenericData.Record {

        /**
         * Creates a new instance of this class.
         */
        public MinMaxOffsets() {
            super(avro_schema_offset);
        }

        /**
         * Creates a new instance of this class.
         * @param min_offset the minimum offset
         * @param max_offset the maximum offset
         * @param partition the partition
         */
        public MinMaxOffsets(long min_offset, long max_offset, int partition) {
            this();
            this.put("min_offset", min_offset);
            this.put("max_offset", max_offset);
            this.put("partition", partition);
        }
        
        @JsonIgnore
        public Schema getSchema() {
            return super.getSchema();
        }

        private static Map<String, MinMaxOffsets> from(Map<String, GenericRecord> data) throws AvroTypeException {
            if (data == null) {
                return null;
            } else {
                Map<String, MinMaxOffsets> m = new HashMap<>();
                for(Entry<String, GenericRecord> e : data.entrySet()) {
                    m.put(e.getKey(), MinMaxOffsets.from(e.getValue()));
                }
                return m;
            }
        }

        private static MinMaxOffsets from(GenericRecord data) {
            MinMaxOffsets t = new MinMaxOffsets();
            t.setMin_offset(AvroUtils.getAvroValue(data, "min_offset", Long.class));
            t.setMax_offset(AvroUtils.getAvroValue(data, "max_offset", Long.class));
            t.setPartition(AvroUtils.getAvroValue(data, "partition", Integer.class));
            return t;
        }


        /**
         * Gets the minimum offset.
         * @return the minimum offset
         */
        public long getMin_offset() {
            return AvroUtils.getAvroValue(this, "min_offset", Long.class);
        }

        /**
         * Sets the minimum offset.
         * @param min_offset the minimum offset to set
         */
        public void setMin_offset(long min_offset) {
            this.put("min_offset", min_offset);
        }

        /**
         * Gets the maximum offset.
         * @return the maximum offset
         */
        public long getMax_offset() {
            return AvroUtils.getAvroValue(this, "max_offset", Long.class);
        }

        /**
         * Sets the maximum offset.
         * @param max_offset the maximum offset to set
         */
        public void setMax_offset(long max_offset) {
            this.put("max_offset", max_offset);
        }

        /**
         * Gets the partition.
         * @return the partition
         */
        public int getPartition() {
            return AvroUtils.getAvroValue(this, "partition", Integer.class);
        }

        /**
         * Sets the partition.
         * @param partition the partition to set
         */
        public void setPartition(int partition) {
            this.put("partition", partition);
        }

    }

}

