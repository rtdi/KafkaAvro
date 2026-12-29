package io.rtdi.bigdata.kafka.avro.objects;

import io.rtdi.bigdata.kafka.avro.datatypes.AvroInt;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroMap;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroString;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroTimestampMicros;
import io.rtdi.bigdata.kafka.avro.recordbuilders.ValueSchema;

import java.time.Instant;
import java.util.Map;
import io.swagger.v3.oas.annotations.media.Schema;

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

    public static final ValueSchema SCHEMA = new ValueSchema("execution_log", null);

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

    public ExecutionLog(String functionName, String dataflowName, Integer partition, String id) {
        this.functionName = functionName;
        this.dataflowName = dataflowName;
        this.partition = partition;
        this.id = id;
    }

    public ExecutionLog() {
    }

    @Schema(description = "Name of the function that was executed.")
    public String getFunctionName() {
        return functionName;
    }

    public void setFunctionName(String functionName) {
        this.functionName = functionName;
    }

    @Schema(description = "Name of the dataflow that was executed.")
    public String getDataflowName() {
        return dataflowName;
    }

    public void setDataflowName(String dataflowName) {
        this.dataflowName = dataflowName;
    }

    @Schema(description = "Optional partition associated with this execution.")
    public Integer getPartition() {
        return partition;
    }

    public void setPartition(Integer partition) {
        this.partition = partition;
    }

    @Schema(description = "Source delta pointer used by this execution.")
    public String getSourcePointer() {
        return sourcePointer;
    }

    public void setSourcePointer(String sourcePointer) {
        this.sourcePointer = sourcePointer;
    }

    @Schema(description = "Transaction identifier of the last commit.")
    public String getCommitId() {
        return commitId;
    }

    public void setCommitId(String commitId) {
        this.commitId = commitId;
    }

    @Schema(description = "Type of load performed, initial or delta.")
    public String getLoadType() {
        return loadType;
    }

    public void setLoadType(String loadType) {
        this.loadType = loadType;
    }

    @Schema(description = "Unique identifier of this execution.")
    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    @Schema(description = "Entity or process that initiated this execution.")
    public String getCalledBy() {
        return calledBy;
    }

    public void setCalledBy(String calledBy) {
        this.calledBy = calledBy;
    }

    @Schema(description = "Reason this execution was initiated.")
    public String getCalledReason() {
        return calledReason;
    }

    public void setCalledReason(String calledReason) {
        this.calledReason = calledReason;
    }

    @Schema(description = "Execution start time as a Unix timestamp in microseconds.")
    public Instant getStartTs() {
        return startTs;
    }

    public void setStartTs(Instant startTs) {
        this.startTs = startTs;
    }

    @Schema(description = "Execution completion time as a Unix timestamp in microseconds.")
    public Instant getCompletedTs() {
        return completedTs;
    }

    public void setCompletedTs(Instant completedTs) {
        this.completedTs = completedTs;
    }

    @Schema(description = "Identifier of the queue message that triggered this execution.")
    public String getQueueMsgId() {
        return queueMsgId;
    }

    public void setQueueMsgId(String queueMsgId) {
        this.queueMsgId = queueMsgId;
    }

    @Schema(description = "Number of rows processed by this execution.")
    public Integer getRowCount() {
        return rowCount;
    }

    public void setRowCount(Integer rowCount) {
        this.rowCount = rowCount;
    }

    @Schema(description = "Number of rows processed, keyed by table or schema name.")
    public Map<String, Integer> getTableRowCounts() {
        return tableRowCounts;
    }

    public void setTableRowCounts(Map<String, Integer> tableRowCounts) {
        this.tableRowCounts = tableRowCounts;
    }

    public static ValueSchema getSchema() {
        return SCHEMA;
    }

}
