package io.rtdi.bigdata.kafka.avro.objects;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.UUID;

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
import io.rtdi.bigdata.kafka.avro.datatypes.AvroMap;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroString;
import io.rtdi.bigdata.kafka.avro.datatypes.RecordSchema;
import io.rtdi.bigdata.kafka.avro.recordbuilders.ValueSchema;


/**
 * ImpactLineage
 */
@io.swagger.v3.oas.annotations.media.Schema(description = "Describes the dataflow impact lineage for a producer.")
public class ImpactLineage extends GenericData.Record {

    /**
     * The value schema used to describe impact-lineage records.
     */
    public static final ValueSchema impact_lineage_value_schema = new ValueSchema("impact_lineage", null);
    /**
     * The Avro schema for impact-lineage records. 
    */
    public static final Schema avro_schema;
    private static final Schema avro_schema_targettable;
    private static final Schema avro_schema_sourcetable;
    private static final Schema avro_schema_columnsource;
    private static final Schema avro_schema_targettablecolumn;
    static {
        RecordSchema column_source_record = new RecordSchema("column_source", "Table/column information of the source");
        column_source_record.add("source_column_name", AvroString.create(),
                "The source column name used in the mapping", false);

        RecordSchema target_column_record = new RecordSchema("target_table_column", "The column level mapping for each target column");
        target_column_record.add("column_name", AvroString.create(),
                "The column name of the target table", false);
        target_column_record.add("mapping_formula", AvroString.create(),
                "An approximation of the column mapping formula", true);
        target_column_record.add("mapping_description", AvroString.create(),
                "Optional free form text describing the column mapping", true);
        target_column_record.add("column_sources", new AvroMap(column_source_record),
                "All source table/columns impacting this target column", true);

        RecordSchema source_table_record = new RecordSchema("source_table", "Information about the source table");
        source_table_record.add("source_table_name", AvroString.create(),
                "The fully qualified source table name", false);
        source_table_record.add("source_connection", AvroString.create(),
                "The technical connection information of the target system, e.g. connection URL",
                false);
        source_table_record.add("mapping_formula", AvroString.create(),
                "An approximation of the mapping, e.g. output=input or output=scd2(input)", true);
        source_table_record.add("mapping_description", AvroString.create(),
                "Optional free form text describing the mapping", true);
        
        RecordSchema table_mapping_record = new RecordSchema("target_table", "Contains the target table info and how it is loaded");
        table_mapping_record.add("target_table_name", AvroString.create(),
                "The fully qualified target table name", false);
        table_mapping_record.add("target_connection", AvroString.create(),
                "The technical connection information of the target system, e.g. connection URL",
                false);
        table_mapping_record.add("source_tables", new AvroMap(source_table_record),
                "The list of source tables providing information for this target table", true);
        table_mapping_record.add("target_columns", new AvroMap(target_column_record),
                "The list of target table columns", true);

        impact_lineage_value_schema.setPrimaryKeys("producer_name", "dataflow_name");
        impact_lineage_value_schema.add("producer_name", AvroString.create(),
                "Producer name is the process name, e.g. a container "
                        + "name, a lambda name, a batch process", false);
        impact_lineage_value_schema.add("dataflow_name", AvroString.create(),
                "Within a process name can be multiple sequential or parallel flows",
                true);
        impact_lineage_value_schema.add("target_tables", new AvroMap(table_mapping_record),
                "The list of source tables providing information for this target table", true);
        avro_schema = impact_lineage_value_schema.createSchema();
        avro_schema_targettable = AvroUtils.getBaseSchema(avro_schema.getField("target_tables").schema()).getValueType();
        avro_schema_sourcetable = AvroUtils.getBaseSchema(avro_schema_targettable.getField("source_tables").schema()).getValueType();
        avro_schema_targettablecolumn = AvroUtils.getBaseSchema(avro_schema_targettable.getField("target_columns").schema()).getValueType();
        avro_schema_columnsource = AvroUtils.getBaseSchema(avro_schema_targettablecolumn.getField("column_sources").schema()).getValueType();
    }


    /**
     * Creates an empty impact-lineage instance.
     */
    public ImpactLineage() {
        super(avro_schema);
    }

    /**
     * Creates an impact-lineage entry for a producer and dataflow.
     *
     * @param producerName the producer process name
     * @param dataflowName the dataflow name
     */
    public ImpactLineage(String producerName, String dataflowName) {
        this();
        this.put("producer_name", producerName);
        this.put("dataflow_name", dataflowName);
    }
        
    @JsonIgnore
    public Schema getSchema() {
        return super.getSchema();
    }

    /**
     * Create a ImpactLineage instance from the Avro record data
     * 
     * @param data Avro record
     * @return the ImpactLineage instance
     * @throws AvroTypeException in case the record does not match the structure
     */
    public static ImpactLineage from(GenericData.Record data) throws AvroTypeException {
        if (data == null) {
            return null;
        } else if (data instanceof ImpactLineage i) {
            return i;
        } else {
            ImpactLineage t = new ImpactLineage();
            t.setDataflowName(AvroUtils.getAvroValue(data, "dataflow_name", String.class));
            t.setProducerName(AvroUtils.getAvroValue(data, "producer_name", String.class));
            t.setTargetTables(TargetTable.from(AvroUtils.getAvroMapOfRecords(data, "target_tables")));
            return t;
        }
    }
    
	/**
	 * Deserializes a JSON payload into a {@link ImpactLineage} instance.
	 *
	 * @param json the JSON payload
	 * @return the parsed value schema
	 * @throws JsonMappingException if the JSON structure cannot be mapped
	 * @throws JsonProcessingException if the JSON payload cannot be read
	 */
	public static ImpactLineage fromRecordJson(String json) throws JsonMappingException, JsonProcessingException {
		ObjectMapper om = AvroUtils.createJacksonOM();
		return om.readValue(json, ImpactLineage.class);
	}

    /**
     * Serialize the record values into Json
     * @return the Trigger values as string
     * @throws JsonProcessingException in case the object cannot be serialized
     */
    public String toRecordJson() throws JsonProcessingException {
		ObjectMapper om = AvroUtils.createJacksonOM();
		return om.writeValueAsString(this);
    }

    @SuppressWarnings("unchecked")
	public static Map<String, TargetTable> castMapOfTargetTable(Object o) {
		if (o == null) {
			return null;
		} else if (o instanceof Map<?, ?> l) {
			for ( Entry<?, ?> obj : l.entrySet()) {
				if (!(obj.getValue() instanceof GenericRecord)) {
					throw new AvroTypeException("The provided map value contains elements other than an Avro Record");
				} else if (!(obj.getKey() instanceof String)) {
					throw new AvroTypeException("The provided map key contains elements other than a String");
				}
			}
			return (Map<String, TargetTable>) o;
		} else {
			throw new AvroTypeException("The provided object is not a map");
		}
	}

    /**
     * Gets the target-table mapping collection.
     * @return the target-table map
     */
    @JsonProperty("target_tables")
    @io.swagger.v3.oas.annotations.media.Schema(description = "Target-table mappings produced by this lineage entry.")
    public Map<String, TargetTable> getTargetTables() {
        return castMapOfTargetTable(this.get("target_tables"));
    }

    /**
     * Gets the producer name associated with the lineage entry.
     *
     * @return the producer name
     */
    @JsonProperty("producer_name")
    @io.swagger.v3.oas.annotations.media.Schema(description = "Producer process name, such as a container or batch-process name.")
    public String getProducerName() {
        return AvroUtils.getAvroValue(this, "producer_name", String.class);
    }

    /**
     * Sets the producer name associated with the lineage entry.
     *
     * @param producerName the producer name
     */
    public void setProducerName(String producerName) {
        this.put("producer_name", producerName);
    }

    /**
     * Gets the dataflow name associated with the lineage entry.
     *
     * @return the dataflow name
     */
    @JsonProperty("dataflow_name")
    @io.swagger.v3.oas.annotations.media.Schema(description = "Name of the dataflow within the producer.")
    public String getDataflowName() {
        return AvroUtils.getAvroValue(this, "dataflow_name", String.class);
    }

    /**
     * Sets the dataflow name associated with the lineage entry.
     *
     * @param dataflowName the dataflow name
     */
    public void setDataflowName(String dataflowName) {
        this.put("dataflow_name", dataflowName);
    }

    /**
     * Replaces the target-table mapping collection.
     *
     * @param targetTables the target-table map
     */
    public void setTargetTables(Map<String, TargetTable> targetTables) {
        this.put("target_tables", targetTables);
    }

    /**
     * Adds a target table to the lineage model.
     *
     * @param targetTableName the fully qualified target table name
     * @param targetConnection the target connection name
     * @return the created target-table mapping
     */
    public TargetTable addTargetTable(String targetTableName, String targetConnection) {
        TargetTable targetTable = new TargetTable(targetTableName, targetConnection);
        Map<String, TargetTable> targetTables = getTargetTables();
        if (targetTables == null) {
            targetTables = new HashMap<>();
            this.put("target_tables", targetTables);
        } else if (targetTables.containsKey(targetTable.getKey())) {
            throw new RuntimeException("Table of that name exists already as target");
        }
        targetTables.put(targetTable.getKey(), targetTable);
        return targetTable;
    }

    /**
     * A SourceTable represents a source table and has a unique, random key.
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Source-table mapping and its connection metadata.")
    public static class SourceTable extends GenericData.Record {
        private String key;

        /**
         * Creates an empty source-table mapping.
         */
        public SourceTable() {
            super(ImpactLineage.avro_schema_sourcetable);
        }

        /**
         * Creates a source-table mapping with its connection and mapping metadata.
         *
         * @param sourceTableName the fully qualified source table name
         * @param sourceConnection the connection metadata for the source system
         * @param mappingFormula the mapping formula used for the source table
         * @param mappingDescription the descriptive text for the mapping
         */
        public SourceTable(String sourceTableName, String sourceConnection, String mappingFormula, String mappingDescription) {
            this();
            this.put("source_table_name", sourceTableName);
            this.put("source_connection", sourceConnection);
            this.put("mapping_formula", mappingFormula);
            this.put("mapping_description", mappingDescription);
        }

        private static Map<String, SourceTable> from(Map<String, ? extends GenericRecord> data) throws AvroTypeException {
            if (data == null) {
                return null;
            } else {
                Map<String, SourceTable> m = new HashMap<>();
                for(Entry<String, ? extends GenericRecord> e : data.entrySet()) {
                    m.put(e.getKey(), SourceTable.from((GenericRecord) e.getValue()));
                }
                return m;
            }
        }

        private static SourceTable from(GenericRecord data) {
            if (data == null) {
                return null;
            } else if (data instanceof SourceTable s) {
                return s;
            } else {
                SourceTable t = new SourceTable();
                t.setSourceTableName(AvroUtils.getAvroValue(data, "source_table_name", String.class));
                t.setSourceConnection(AvroUtils.getAvroValue(data, "source_connection", String.class));
                t.setMappingFormula(AvroUtils.getAvroValue(data, "mapping_formula", String.class));
                t.setMappingDescription(AvroUtils.getAvroValue(data, "mapping_description", String.class));
                return t;
            }
        }
        
        @JsonIgnore
        public Schema getSchema() {
            return super.getSchema();
        }

        /**
         * Gets the fully qualified source table name.
         *
         * @return the source table name
         */
        @JsonProperty("source_table_name")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Fully qualified source table name.")
        public String getSourceTableName() {
            return AvroUtils.getAvroValue(this, "source_table_name", String.class);
        }

        /**
         * Sets the fully qualified source table name.
         *
         * @param sourceTableName the source table name
         */
        public void setSourceTableName(String sourceTableName) {
            this.put("source_table_name", sourceTableName);
        }

        /**
         * Gets the connection metadata for the source system.
         *
         * @return the source connection information
         */
        @JsonProperty("source_connection")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Technical connection information for the source system.")
        public String getSourceConnection() {
            return AvroUtils.getAvroValue(this, "source_connection", String.class);
        }

        /**
         * Sets the connection metadata for the source system.
         *
         * @param sourceConnection the source connection information
         */
        public void setSourceConnection(String sourceConnection) {
            this.put("source_connection", sourceConnection);
        }

        /**
         * Gets the mapping formula for the source table.
         *
         * @return the mapping formula
         */
        @JsonProperty("mapping_formula")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Approximation of the source-table mapping formula.")
        public String getMappingFormula() {
            return AvroUtils.getAvroValue(this, "mapping_formula", String.class);
        }

        /**
         * Sets the mapping formula for the source table.
         *
         * @param mappingFormula the mapping formula
         */
        public void setMappingFormula(String mappingFormula) {
            this.put("mapping_formula", mappingFormula);
        }

        /**
         * Gets the descriptive text for the source-table mapping.
         *
         * @return the mapping description
         */
        @JsonProperty("mapping_description")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Optional descriptive text for the source-table mapping.")
        public String getMappingDescription() {
            return AvroUtils.getAvroValue(this, "mapping_description", String.class);
        }

        /**
         * Sets the descriptive text for the source-table mapping.
         *
         * @param mappingDescription the mapping description
         */
        public void setMappingDescription(String mappingDescription) {
            this.put("mapping_description", mappingDescription);
        }

        /**
         * Gets the unique key identifying the source-table mapping.
         *
         * @return the mapping key
         */
        @JsonIgnore
        public String getKey() {
            if (this.key == null) {
                key = UUID.randomUUID().toString();
                setKey(key);
            }
            return key;
        }

        /**
         * Sets the unique key for the source-table mapping.
         *
         * @param key the mapping key
         */
        public void setKey(String key) {
            this.key = key;
        }
    }

    /**
     * A ColumnSource represents a source table column.
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Source-table column used by a target column.")
    public static class ColumnSource extends GenericData.Record {

        /**
         * Creates an empty source-column mapping.
         */
        public ColumnSource() {
            super(avro_schema_columnsource);
        }

        /**
         * Creates a source-column mapping with the source column name.
         *
         * @param sourceColumnName the source column name
         */
        public ColumnSource(String sourceColumnName) {
            this();
            this.put("source_column_name", sourceColumnName);
        }

        @SuppressWarnings("rawtypes")
        private static Map<String, List<ColumnSource>> from(Map<String, List> data) throws AvroTypeException {
            if (data == null) {
                return null;
            } else {
                Map<String, List<ColumnSource>> m = new HashMap<>();
                for(Entry<String, List> e : data.entrySet()) {
                    m.put(e.getKey(), ColumnSource.from(e.getValue()));
                }
                return m;
            }
        }

        @SuppressWarnings("rawtypes")
        private static List<ColumnSource> from(List data) throws AvroTypeException {
            if (data == null) {
                return null;
            } else {
                List<ColumnSource> m = new ArrayList<>();
                for(Object e : data) {
                    if (e instanceof GenericData.Record r) {
                        m.add(ColumnSource.from(r));
                    } else {

                    }
                }
                return m;
            }
        }

        private static ColumnSource from(GenericData.Record data) {
            if (data == null) {
                return null;
            } else if (data instanceof ColumnSource) {
                return (ColumnSource) data;
            } else {
                ColumnSource t = new ColumnSource();
                t.put("source_column_name", AvroUtils.getAvroValue(data, "source_column_name", String.class));
                return t;
            }
        }
        
        @JsonIgnore
        public Schema getSchema() {
            return super.getSchema();
        }

        /**
         * Gets the source column name used in the mapping.
         *
         * @return the source column name
         */
        @JsonProperty("source_column_name")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Source column name used in the mapping.")
        public String getSourceColumnName() {
            return AvroUtils.getAvroValue(this, "source_column_name", String.class);
        }

        /**
         * Sets the source column name used in the mapping.
         *
         * @param sourceColumnName the source column name
         */
        public void setSourceColumnName(String sourceColumnName) {
            this.put("source_column_name", sourceColumnName);
        }

    }

    /**
     * A TargetTableColumn represents a target table column and contains the column level mapping.
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Target-table column mapping and its source-column dependencies.")
    public static class TargetTableColumn extends GenericData.Record {

        /**
         * Creates an empty target-table column mapping.
         */
        public TargetTableColumn() {
            super(avro_schema_targettablecolumn);
        }

        /**
         * Creates a target-table column mapping with the column name and mapping metadata.
         *
         * @param columnName the target column name
         * @param mappingFormula the mapping formula for the column
         * @param mappingDescription the descriptive text for the mapping
         */
        public TargetTableColumn(String columnName, String mappingFormula, String mappingDescription) {
            this();
            this.put("column_name", columnName);
            this.put("mapping_formula", mappingFormula);
            this.put("mapping_description", mappingDescription);
        }

        private static Map<String, TargetTableColumn> from(Map<String, GenericRecord> data) throws AvroTypeException {
            if (data == null) {
                return null;
            } else {
                Map<String, TargetTableColumn> m = new HashMap<>();
                for(Entry<String, GenericRecord> e : data.entrySet()) {
                    m.put(e.getKey(), TargetTableColumn.from(e.getValue()));
                }
                return m;
            }
        }

        private static TargetTableColumn from(GenericRecord data) {
            if (data == null) {
                return null;
            } else if (data instanceof TargetTableColumn t) {
                return t;
            } else {
                TargetTableColumn t = new TargetTableColumn();
                t.setColumnName(AvroUtils.getAvroValue(data, "column_name", String.class));
                t.setMappingFormula(AvroUtils.getAvroValue(data, "mapping_formula", String.class));
                t.setMappingDescription(AvroUtils.getAvroValue(data, "mapping_description", String.class));
                t.setColumnSources(ColumnSource.from(AvroUtils.getAvroMap(data, "column_sources", List.class)));
                return t;
            }
        }

        @JsonIgnore
        public Schema getSchema() {
            return super.getSchema();
        }
        
        /**
         * Gets the target column name.
         *
         * @return the target column name
         */
        @JsonProperty("column_name")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Target table column name.")
        public String getColumnName() {
            return AvroUtils.getAvroValue(this, "column_name", String.class);
        }

        /**
         * Sets the target column name.
         *
         * @param columnName the target column name
         */
        public void setColumnName(String columnName) {
            this.put("column_name", columnName);
        }

        /**
         * Gets the mapping formula for the target column.
         *
         * @return the mapping formula
         */
        @JsonProperty("mapping_formula")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Approximation of the target-column mapping formula.")
        public String getMappingFormula() {
            return AvroUtils.getAvroValue(this, "mapping_formula", String.class);
        }

        /**
         * Sets the mapping formula for the target column.
         *
         * @param mappingFormula the mapping formula
         */
        public void setMappingFormula(String mappingFormula) {
            this.put("mapping_formula", mappingFormula);
        }

        /**
         * Gets the descriptive text for the target column mapping.
         *
         * @return the mapping description
         */
        @JsonProperty("mapping_description")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Optional descriptive text for the target-column mapping.")
        public String getMappingDescription() {
            return AvroUtils.getAvroValue(this, "mapping_description", String.class);
        }

        /**
         * Sets the descriptive text for the target column mapping.
         *
         * @param mappingDescription the mapping description
         */
        public void setMappingDescription(String mappingDescription) {
            this.put("mapping_description", mappingDescription);
        }

    @SuppressWarnings("unchecked")
	public static Map<String, List<ColumnSource>> castMapOfTargetTable(Object o) {
		if (o == null) {
			return null;
		} else if (o instanceof Map<?, ?> m) {
			for ( Entry<?, ?> obj : m.entrySet()) {
				if (!(obj.getValue() instanceof List<?> l)) {
					throw new AvroTypeException("The provided map value contains elements other than a List");
				} else if (!(obj.getKey() instanceof String)) {
					throw new AvroTypeException("The provided map key contains elements other than a String");
				} else {
					for (Object item : l) {
						if (!(item instanceof ColumnSource)) {
							throw new AvroTypeException("The provided map value contains elements other than a ColumnSource");
						}
					}
				}
			}
			return (Map<String, List<ColumnSource>>) o;
		} else {
			throw new AvroTypeException("The provided object is not a map");
		}
	}

        /**
         * Gets the source-column mapping collection for the target column.
         * @return the source-column map
         */
        @JsonProperty("column_sources")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Source-column mappings by source-table key.")
        public Map<String, List<ColumnSource>> getColumnSources() {
            return castMapOfTargetTable(this.get("column_sources"));
        }

        /**
         * Adds a source-column dependency to the target column mapping.
         *
         * @param sourceTable the source table that contributes the column
         * @param sourceColumnName the source column name
         */
        public void addColumnSource(SourceTable sourceTable, String sourceColumnName) {
            Map<String, List<ColumnSource>> columnSources = getColumnSources();
            if (columnSources == null) {
                columnSources = new HashMap<>();
                this.put("column_sources", columnSources);
            }
            List<ColumnSource> list = columnSources.get(sourceTable.getKey());
            if (list == null) {
                list = new ArrayList<>();
                columnSources.put(sourceTable.getKey(), list);
            }
            list.add(new ColumnSource(sourceColumnName));
        }

        /**
         * Replaces the source-column mapping collection for the target column.
         *
         * @param columnSources the source-column map
         */
        public void setColumnSources(Map<String, List<ColumnSource>> columnSources) {
            this.put("column_sources", columnSources);
        }

    }

    /**
     * A TargetTable holds all information about which source tables contribute to it and the column level mapping for each target column.
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Target-table mapping and the source tables and columns that contribute to it.")
    public static class TargetTable extends GenericData.Record {

        /**
         * Creates an empty target-table mapping.
         */
        public TargetTable() {
            super(ImpactLineage.avro_schema_targettable);
        }

        /**
         * Creates a target-table mapping with a table name and connection.
         *
         * @param targetTableName the fully qualified target table name
         * @param targetConnection the target connection information
         */
        public TargetTable(String targetTableName, String targetConnection) {
            this();
            this.put("target_table_name", targetTableName);
            this.put("target_connection", targetConnection);
        }

        private static Map<String, TargetTable> from(Map<String, GenericRecord> data) throws AvroTypeException {
            if (data == null) {
                return null;
            } else {
                Map<String, TargetTable> m = new HashMap<>();
                for(Entry<String, GenericRecord> e : data.entrySet()) {
                    m.put(e.getKey(), TargetTable.from(e.getValue()));
                }
                return m;
            }
        }

        private static TargetTable from(GenericRecord data) {
            TargetTable t = new TargetTable();
            t.setTargetTableName(AvroUtils.getAvroValue(data, "target_table_name", String.class));
            t.setTargetConnection(AvroUtils.getAvroValue(data, "target_connection", String.class));
            t.setSourceTables(SourceTable.from(AvroUtils.getAvroMapOfRecords(data, "source_tables")));
            t.setTargetColumns(TargetTableColumn.from(AvroUtils.getAvroMapOfRecords(data, "target_columns")));
            return t;
        }

        @JsonIgnore
        public Schema getSchema() {
            return super.getSchema();
        }

        @SuppressWarnings("unchecked")
        public static Map<String, SourceTable> castMapOfSourceTable(Object o) {
            if (o == null) {
                return null;
            } else if (o instanceof Map<?, ?> l) {
                for ( Entry<?, ?> obj : l.entrySet()) {
                    if (!(obj.getValue() instanceof GenericRecord)) {
                        throw new AvroTypeException("The provided map value contains elements other than an Avro Record");
                    } else if (!(obj.getKey() instanceof String)) {
                        throw new AvroTypeException("The provided map key contains elements other than a String");
                    }
                }
                return (Map<String, SourceTable>) o;
            } else {
                throw new AvroTypeException("The provided object is not a map");
            }
        }

        /**
         * Gets the source-table mapping collection for the target table.
         * @return the source-table map
         */
        @JsonProperty("source_tables")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Source-table mappings keyed by source-table mapping key.")
        public Map<String, SourceTable> getSourceTables() {
            return castMapOfSourceTable(this.get("source_tables"));
        }

        /**
         * Gets the fully qualified target table name.
         *
         * @return the target table name
         */
        @JsonProperty("target_table_name")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Fully qualified target table name.")
        public String getTargetTableName() {
            return AvroUtils.getAvroValue(this, "target_table_name", String.class);
        }

        /**
         * Sets the fully qualified target table name.
         *
         * @param targetTableName the target table name
         */
        public void setTargetTableName(String targetTableName) {
            this.put("target_table_name", targetTableName);
        }

        /**
         * Gets the target connection information.
         *
         * @return the target connection information
         */
        @JsonProperty("target_connection")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Technical connection information for the target system.")
        public String getTargetConnection() {
            return AvroUtils.getAvroValue(this, "target_connection", String.class);
        }

        /**
         * Sets the target connection information.
         *
         * @param targetConnection the target connection information
         */
        public void setTargetConnection(String targetConnection) {
            this.put("target_connection", targetConnection);
        }

        @SuppressWarnings("unchecked")
        public static Map<String, TargetTableColumn> castMapOfTargetTableColumn(Object o) {
            if (o == null) {
                return null;
            } else if (o instanceof Map<?, ?> l) {
                for ( Entry<?, ?> obj : l.entrySet()) {
                    if (!(obj.getValue() instanceof GenericRecord)) {
                        throw new AvroTypeException("The provided map value contains elements other than an Avro Record");
                    } else if (!(obj.getKey() instanceof String)) {
                        throw new AvroTypeException("The provided map key contains elements other than a String");
                    }
                }
                return (Map<String, TargetTableColumn>) o;
            } else {
                throw new AvroTypeException("The provided object is not a map");
            }
        }

        /**
         * Adds a source-table mapping to the target table.
         * @return the added source-table mapping
         */
        @JsonProperty("target_columns")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Target-column mappings keyed by target column name.")
        public Map<String, TargetTableColumn> getTargetColumns() {
            return castMapOfTargetTableColumn(this.get("target_columns"));
        }

        /**
         * Gets the unique key used to identify the target table mapping.
         *
         * @return the target table key
         */
        @JsonIgnore
        public String getKey() {
            return AvroUtils.getAvroValue(this, "target_table_name", String.class) + "_" + AvroUtils.getAvroValue(this, "target_connection", String.class);
        }

        /**
         * Replaces the source-table mapping collection.
         *
         * @param sourceTables the source-table map
         */
        public void setSourceTables(Map<String, SourceTable> sourceTables) {
            this.put("source_tables", sourceTables);
        }

        /**
         * Replaces the target-column mapping collection.
         *
         * @param targetColumns the target-column map
         */
        public void setTargetColumns(Map<String, TargetTableColumn> targetColumns) {
            this.put("target_columns", targetColumns);
        }

        /**
         * Adds a source-table mapping to the target table.
         *
         * @param table the source table mapping
         * @return the added source-table mapping
         */
        public SourceTable addSourceTable(SourceTable table) {
            Map<String, SourceTable> sourceTables = getSourceTables();
            if (sourceTables == null) {
                sourceTables = new HashMap<>();
                setSourceTables(sourceTables);
            } else if (sourceTables.containsKey(table.getKey())) {
                throw new RuntimeException("Such a table exists already");
            }
            sourceTables.put(table.getKey(), table);
            return table;
        }

        /**
         * Add a target column mapping to the target table.
         * 
         * @param column the target column mapping to add
         */
        public void addTargetColumn(TargetTableColumn column) {
            Map<String, TargetTableColumn> targetcolumns = getTargetColumns();
            if (targetcolumns == null) {
                targetcolumns = new HashMap<>();
                setTargetColumns(targetcolumns);
            }
            targetcolumns.put(column.getColumnName(), column);
        }

        /**
         * Adds a one-to-one source-to-target column mapping.
         *
         * @param source the source table mapping
         * @param sourceColumnName the source column name
         * @param targetColumnName the target column name
         * @param mappingDescription the descriptive text for the mapping
         */
        public void addOneToOneMapping(SourceTable source, String sourceColumnName, String targetColumnName, String mappingDescription) {
            TargetTableColumn column = new TargetTableColumn(targetColumnName,
                    "= " + source.getSourceTableName() + "." + sourceColumnName,
                    mappingDescription);
            addTargetColumn(column);
            column.addColumnSource(source, sourceColumnName);
        }

        /**
         * Adds a mapping that derives a target column from a single source column.
         *
         * @param source the source table mapping
         * @param sourceColumnName the source column name
         * @param targetColumnName the target column name
         * @param formula the mapping formula
         * @param mappingDescription the descriptive text for the mapping
         */
        public void addSingleSourceColumnMapping(SourceTable source, String sourceColumnName, String targetColumnName, String formula, String mappingDescription) {
            TargetTableColumn column = new TargetTableColumn(targetColumnName, formula, mappingDescription);
            addTargetColumn(column);
            column.addColumnSource(source, sourceColumnName);
        }

        /**
         * Adds a constant-valued mapping for a target column.
         *
         * @param targetColumnName the target column name
         * @param formula the constant expression or formula
         * @param mappingDescription the descriptive text for the mapping
         */
        public void addConstantMapping(String targetColumnName, String formula, String mappingDescription) {
            TargetTableColumn column = new TargetTableColumn(targetColumnName, formula, mappingDescription);
            addTargetColumn(column);
        }
    }
}
