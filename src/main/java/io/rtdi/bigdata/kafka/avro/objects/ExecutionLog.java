package io.rtdi.bigdata.kafka.avro.objects;

import io.rtdi.bigdata.kafka.avro.datatypes.AvroInt;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroMap;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroString;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroTimestampMicros;
import io.rtdi.bigdata.kafka.avro.recordbuilders.ValueSchema;

import java.time.Instant;
import java.util.Map;

import org.apache.avro.generic.GenericData;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * Execution metadata for a dataflow invocation.
 * <p>
 * Instances can be converted to the Avro {@link GenericData.Record} defined by
 * {@link #avro_schema}.
 */
@Schema(description = "Execution metadata for a dataflow invocation.")
public class ExecutionLog extends GenericData.Record {

    /**
     * The logical value schema used for execution log records.
     */
    public static final ValueSchema SCHEMA = new ValueSchema("execution_log", null);

    /**
     * The Avro schema generated from {@link #SCHEMA}.
     */
    public static final org.apache.avro.Schema avro_schema = SCHEMA.createSchema();

    static {
        SCHEMA.add("function_name", AvroString.create(), "Function name executed", false);
        SCHEMA.add("dataflow_name", AvroString.create(), "Dataflow name executed", false);
        SCHEMA.add("partition", AvroInt.create(), "Partition", true);
        SCHEMA.add("source_pointer", AvroString.create(), "Source delta pointer", true);
        SCHEMA.add("commit_id", AvroString.create(), "Transaction id of the last commit", true);
        SCHEMA.add("load_type", AvroString.create(), "Load type", true);
        SCHEMA.add("id", AvroString.create(), "Execution id", false);
        SCHEMA.add("called_by", AvroString.create(), "Called by", true);
        SCHEMA.add("called_reason", AvroString.create(), "Called reason", true);
        SCHEMA.add("start_ts", AvroTimestampMicros.create(), "Start timestamp", false, 0);
        SCHEMA.add("completed_ts", AvroTimestampMicros.create(), "Completed timestamp", true);
        SCHEMA.add("queue_msg_id", AvroString.create(), "Queue message id", true);
        SCHEMA.add("row_count", AvroInt.create(), "Row count", true);
        SCHEMA.add("table_row_counts", AvroMap.create(AvroInt.create()), "The row counts per table/schema_name", true);
        SCHEMA.add("state", AvroString.create(), "Execution state", false);
        SCHEMA.setPrimaryKeys("id");
    }

    /**
     * Creates an execution log with the identifying and primary execution fields.
     *
     * @param functionName name of the function that was executed
     * @param dataflowName name of the dataflow that was executed
     * @param partition optional partition associated with the execution
     * @param id unique identifier of the execution
     */
    public ExecutionLog(String functionName, String dataflowName, Integer partition, String id) {
        super(avro_schema);
        this.put("function_name", functionName);
        this.put("dataflow_name", dataflowName);
        this.put("partition", partition);
        this.put("id", id);
    }

    /**
     * Creates an empty execution log.
     */
    public ExecutionLog() {
        super(avro_schema);
    }

    /**
     * Gets the name of the function that was executed.
     *
     * @return the function name
     */
    @Schema(description = "Name of the function that was executed.")
    public String getFunctionName() {
        return (String) this.get("function_name");
    }

    /**
     * Sets the name of the function that was executed.
     *
     * @param functionName the function name
     */
    public void setFunctionName(String functionName) {
        this.put("function_name", functionName);
    }

    /**
     * Gets the name of the dataflow that was executed.
     *
     * @return the dataflow name
     */
    @Schema(description = "Name of the dataflow that was executed.")
    public String getDataflowName() {
        return (String) this.get("dataflow_name");
    }

    /**
     * Sets the name of the dataflow that was executed.
     *
     * @param dataflowName the dataflow name
     */
    public void setDataflowName(String dataflowName) {
        this.put("dataflow_name", dataflowName);
    }

    /**
     * Gets the partition associated with this execution.
     *
     * @return the partition, or {@code null} if none is associated
     */
    @Schema(description = "Optional partition associated with this execution.")
    public Integer getPartition() {
        return (Integer) this.get("partition");
    }

    /**
     * Sets the partition associated with this execution.
     *
     * @param partition the partition, or {@code null} if none applies
     */
    public void setPartition(Integer partition) {
        this.put("partition", partition);
    }

    /**
     * Gets the source delta pointer used by this execution.
     *
     * @return the source pointer
     */
    @Schema(description = "Source delta pointer used by this execution.")
    public String getSourcePointer() {
        return (String) this.get("source_pointer");
    }

    /**
     * Sets the source delta pointer used by this execution.
     *
     * @param sourcePointer the source pointer
     */
    public void setSourcePointer(String sourcePointer) {
        this.put("source_pointer", sourcePointer);
    }

    /**
     * Gets the transaction identifier of the last commit.
     *
     * @return the commit identifier
     */
    @Schema(description = "Transaction identifier of the last commit.")
    public String getCommitId() {
        return (String) this.get("commit_id");
    }

    /**
     * Sets the transaction identifier of the last commit.
     *
     * @param commitId the commit identifier
     */
    public void setCommitId(String commitId) {
        this.put("commit_id", commitId);
    }

    /**
     * Gets the type of load performed.
     *
     * @return the load type
     */
    @Schema(description = "Type of load performed, initial or delta.")
    public String getLoadType() {
        return (String) this.get("load_type");
    }

    /**
     * Sets the type of load performed.
     *
     * @param loadType the load type
     */
    public void setLoadType(String loadType) {
        this.put("load_type", loadType);
    }

        /**
     * Sets the type of load performed.
     *
     * @param loadType the load type
     */
    public void setLoadType(LoadType loadType) {
        if (loadType == null) {
            this.put("load_type", null);
        } else {
            this.put("load_type", loadType.name());
        }
    }

    /**
     * Gets the unique execution identifier.
     *
     * @return the execution identifier
     */
    @Schema(description = "Unique identifier of this execution.")
    public String getId() {
        return (String) this.get("id");
    }

    /**
     * Sets the unique execution identifier.
     *
     * @param id the execution identifier
     */
    public void setId(String id) {
        this.put("id", id);
    }

    /**
     * Gets the entity or process that initiated this execution.
     *
     * @return the initiator
     */
    @Schema(description = "Entity or process that initiated this execution.")
    public String getCalledBy() {
        return (String) this.get("called_by");
    }

    /**
     * Sets the entity or process that initiated this execution.
     *
     * @param calledBy the initiator
     */
    public void setCalledBy(String calledBy) {
        this.put("called_by", calledBy);
    }

    /**
     * Gets the reason this execution was initiated.
     *
     * @return the call reason
     */
    @Schema(description = "Reason this execution was initiated.")
    public String getCalledReason() {
        return (String) this.get("called_reason");
    }

    /**
     * Sets the reason this execution was initiated.
     *
     * @param calledReason the call reason
     */
    public void setCalledReason(String calledReason) {
        this.put("called_reason", calledReason);
    }

    /**
     * Gets the execution start time.
     *
     * @return the start time
     */
    @Schema(description = "Execution start time as a Unix timestamp in microseconds.")
    public Instant getStartTs() {
        Object ts = this.get("start_ts");
        if (ts == null) {
            return null;
        } else if (ts instanceof Instant t) {
            return t;
        } else if (ts instanceof Long l) {
            return Instant.ofEpochSecond(0, l * 1000); // microsecond
        }
        return null;
    }

    /**
     * Sets the execution start time.
     *
     * @param startTs the start time
     */
    public void setStartTs(Instant startTs) {
        this.put("start_ts", startTs);
    }

    /**
     * Gets the execution completion time.
     *
     * @return the completion time
     */
    @Schema(description = "Execution completion time as a Unix timestamp in microseconds.")
    public Instant getCompletedTs() {
        Object ts = this.get("completed_ts");
        if (ts == null) {
            return null;
        } else if (ts instanceof Instant t) {
            return t;
        } else if (ts instanceof Long l) {
            return Instant.ofEpochSecond(0, l * 1000); // microsecond
        }
        return null;
    }

    /**
     * Sets the execution completion time.
     *
     * @param completedTs the completion time
     */
    public void setCompletedTs(Instant completedTs) {
        this.put("completed_ts", completedTs);
    }

    /**
     * Gets the identifier of the queue message that triggered this execution.
     *
     * @return the queue message identifier
     */
    @Schema(description = "Identifier of the queue message that triggered this execution.")
    public String getQueueMsgId() {
        return (String) this.get("queue_msg_id");
    }

    /**
     * Sets the identifier of the queue message that triggered this execution.
     *
     * @param queueMsgId the queue message identifier
     */
    public void setQueueMsgId(String queueMsgId) {
        this.put("queue_msg_id", queueMsgId);
    }

    /**
     * Gets the number of rows processed by this execution.
     *
     * @return the row count
     */
    @Schema(description = "Number of rows processed by this execution.")
    public Integer getRowCount() {
        return (Integer) this.get("row_count");
    }

    /**
     * Sets the number of rows processed by this execution.
     *
     * @param rowCount the row count
     */
    public void setRowCount(Integer rowCount) {
        this.put("row_count", rowCount);
    }

    /**
     * Gets the row counts keyed by table or schema name.
     *
     * @return the table or schema row counts
     */
    @SuppressWarnings("unchecked")
    @Schema(description = "Number of rows processed, keyed by table or schema name.")
    public Map<String, Integer> getTableRowCounts() {
        return (Map<String, Integer>) this.get("table_row_counts");
    }

    /**
     * Sets the row counts keyed by table or schema name.
     *
     * @param tableRowCounts the table or schema row counts
     */
    public void setTableRowCounts(Map<String, Integer> tableRowCounts) {
        this.put("table_row_counts", tableRowCounts);
    }

    /**
     * Gets the logical value schema for execution log records.
     *
     * @return the execution log value schema
     */
    public static ValueSchema getValueSchema() {
        return SCHEMA;
    }

    /**
     * Gets the execution state.
     *
     * @return the execution state
     */
    @Schema(description = "Execution state.")
    public String getState() {
        return (String) this.get("state");
    }
    
    /**
     * Sets the execution state.
     *
     * @param state the execution state
     */
    public void setState(String state) {
        this.put("state", state);
    }

    /**
     * Sets the execution state using the ExecutionLogState enum.
     *
     * @param state the execution state
     */
    public void setState(ExecutionLogState state) {
        if (state == null) {
            this.put("state", null);
        } else {
            this.put("state", state.name());
        }
    }
}