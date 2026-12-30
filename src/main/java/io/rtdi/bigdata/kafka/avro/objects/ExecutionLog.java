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
public class ExecutionLog {
    private String functionName;
    private String dataflowName;
    private Integer partition;
    private String sourcePointer;
    private String commitId;
    private String loadType;
    private String id;
    private String calledBy;
    private String calledReason;
    private Instant startTs;
    private Instant completedTs;
    private String queueMsgId;
    private Integer rowCount;
    private Map<String, Integer> tableRowCounts;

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
        this.functionName = functionName;
        this.dataflowName = dataflowName;
        this.partition = partition;
        this.id = id;
    }

    /**
     * Creates an empty execution log.
     */
    public ExecutionLog() {
    }

    /**
     * Converts this execution log into an Avro generic record.
     *
     * @return a generic record containing the execution log fields
     */
    public GenericData.Record toRecord() {
        GenericData.Record r = new GenericData.Record(avro_schema);
        r.put("function_name", this.functionName);
        r.put("dataflow_name", this.dataflowName);
        r.put("partition", this.partition);
        r.put("source_pointer", this.sourcePointer);
        r.put("commit_id", this.commitId);
        r.put("load_type", this.loadType);
        r.put("id", this.id);
        r.put("called_by", this.calledBy);
        r.put("called_reason", this.calledReason);
        r.put("start_ts", this.startTs);
        r.put("completed_ts", this.completedTs);
        r.put("queue_msg_id", this.queueMsgId);
        r.put("row_count", this.rowCount);
        r.put("table_row_counts", this.tableRowCounts);
        return r;
    }

    /**
     * Gets the name of the function that was executed.
     *
     * @return the function name
     */
    @Schema(description = "Name of the function that was executed.")
    public String getFunctionName() {
        return functionName;
    }

    /**
     * Sets the name of the function that was executed.
     *
     * @param functionName the function name
     */
    public void setFunctionName(String functionName) {
        this.functionName = functionName;
    }

    /**
     * Gets the name of the dataflow that was executed.
     *
     * @return the dataflow name
     */
    @Schema(description = "Name of the dataflow that was executed.")
    public String getDataflowName() {
        return dataflowName;
    }

    /**
     * Sets the name of the dataflow that was executed.
     *
     * @param dataflowName the dataflow name
     */
    public void setDataflowName(String dataflowName) {
        this.dataflowName = dataflowName;
    }

    /**
     * Gets the partition associated with this execution.
     *
     * @return the partition, or {@code null} if none is associated
     */
    @Schema(description = "Optional partition associated with this execution.")
    public Integer getPartition() {
        return partition;
    }

    /**
     * Sets the partition associated with this execution.
     *
     * @param partition the partition, or {@code null} if none applies
     */
    public void setPartition(Integer partition) {
        this.partition = partition;
    }

    /**
     * Gets the source delta pointer used by this execution.
     *
     * @return the source pointer
     */
    @Schema(description = "Source delta pointer used by this execution.")
    public String getSourcePointer() {
        return sourcePointer;
    }

    /**
     * Sets the source delta pointer used by this execution.
     *
     * @param sourcePointer the source pointer
     */
    public void setSourcePointer(String sourcePointer) {
        this.sourcePointer = sourcePointer;
    }

    /**
     * Gets the transaction identifier of the last commit.
     *
     * @return the commit identifier
     */
    @Schema(description = "Transaction identifier of the last commit.")
    public String getCommitId() {
        return commitId;
    }

    /**
     * Sets the transaction identifier of the last commit.
     *
     * @param commitId the commit identifier
     */
    public void setCommitId(String commitId) {
        this.commitId = commitId;
    }

    /**
     * Gets the type of load performed.
     *
     * @return the load type
     */
    @Schema(description = "Type of load performed, initial or delta.")
    public String getLoadType() {
        return loadType;
    }

    /**
     * Sets the type of load performed.
     *
     * @param loadType the load type
     */
    public void setLoadType(String loadType) {
        this.loadType = loadType;
    }

    /**
     * Gets the unique execution identifier.
     *
     * @return the execution identifier
     */
    @Schema(description = "Unique identifier of this execution.")
    public String getId() {
        return id;
    }

    /**
     * Sets the unique execution identifier.
     *
     * @param id the execution identifier
     */
    public void setId(String id) {
        this.id = id;
    }

    /**
     * Gets the entity or process that initiated this execution.
     *
     * @return the initiator
     */
    @Schema(description = "Entity or process that initiated this execution.")
    public String getCalledBy() {
        return calledBy;
    }

    /**
     * Sets the entity or process that initiated this execution.
     *
     * @param calledBy the initiator
     */
    public void setCalledBy(String calledBy) {
        this.calledBy = calledBy;
    }

    /**
     * Gets the reason this execution was initiated.
     *
     * @return the call reason
     */
    @Schema(description = "Reason this execution was initiated.")
    public String getCalledReason() {
        return calledReason;
    }

    /**
     * Sets the reason this execution was initiated.
     *
     * @param calledReason the call reason
     */
    public void setCalledReason(String calledReason) {
        this.calledReason = calledReason;
    }

    /**
     * Gets the execution start time.
     *
     * @return the start time
     */
    @Schema(description = "Execution start time as a Unix timestamp in microseconds.")
    public Instant getStartTs() {
        return startTs;
    }

    /**
     * Sets the execution start time.
     *
     * @param startTs the start time
     */
    public void setStartTs(Instant startTs) {
        this.startTs = startTs;
    }

    /**
     * Gets the execution completion time.
     *
     * @return the completion time
     */
    @Schema(description = "Execution completion time as a Unix timestamp in microseconds.")
    public Instant getCompletedTs() {
        return completedTs;
    }

    /**
     * Sets the execution completion time.
     *
     * @param completedTs the completion time
     */
    public void setCompletedTs(Instant completedTs) {
        this.completedTs = completedTs;
    }

    /**
     * Gets the identifier of the queue message that triggered this execution.
     *
     * @return the queue message identifier
     */
    @Schema(description = "Identifier of the queue message that triggered this execution.")
    public String getQueueMsgId() {
        return queueMsgId;
    }

    /**
     * Sets the identifier of the queue message that triggered this execution.
     *
     * @param queueMsgId the queue message identifier
     */
    public void setQueueMsgId(String queueMsgId) {
        this.queueMsgId = queueMsgId;
    }

    /**
     * Gets the number of rows processed by this execution.
     *
     * @return the row count
     */
    @Schema(description = "Number of rows processed by this execution.")
    public Integer getRowCount() {
        return rowCount;
    }

    /**
     * Sets the number of rows processed by this execution.
     *
     * @param rowCount the row count
     */
    public void setRowCount(Integer rowCount) {
        this.rowCount = rowCount;
    }

    /**
     * Gets the row counts keyed by table or schema name.
     *
     * @return the table or schema row counts
     */
    @Schema(description = "Number of rows processed, keyed by table or schema name.")
    public Map<String, Integer> getTableRowCounts() {
        return tableRowCounts;
    }

    /**
     * Sets the row counts keyed by table or schema name.
     *
     * @param tableRowCounts the table or schema row counts
     */
    public void setTableRowCounts(Map<String, Integer> tableRowCounts) {
        this.tableRowCounts = tableRowCounts;
    }

    /**
     * Gets the logical value schema for execution log records.
     *
     * @return the execution log value schema
     */
    public static ValueSchema getSchema() {
        return SCHEMA;
    }

}
