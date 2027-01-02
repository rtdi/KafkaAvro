package io.rtdi.bigdata.kafka.avro.objects;

import java.time.DayOfWeek;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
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
import io.rtdi.bigdata.kafka.avro.datatypes.AvroNVarchar;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroString;
import io.rtdi.bigdata.kafka.avro.datatypes.AvroType;
import io.rtdi.bigdata.kafka.avro.datatypes.RecordSchema;
import io.rtdi.bigdata.kafka.avro.recordbuilders.RowType;
import io.rtdi.bigdata.kafka.avro.recordbuilders.SchemaConstants;
import io.rtdi.bigdata.kafka.avro.recordbuilders.ValueSchema;

/**
 * Stores the information when to call a function.
 */
@io.swagger.v3.oas.annotations.media.Schema(description = "Defines when and how a function is called.")
public class Trigger extends GenericData.Record {
    /**
     * The value schema for the trigger definition.
     */
    public static final ValueSchema SCHEMA = new ValueSchema("trigger", "Trigger for a function to be called when certain events occur");
    /**
     * The Avro schema for the trigger definition.
     */
    public static final Schema avro_schema;
    private static final Schema avro_schema_eventset;
    private static final Schema avro_schema_commit_event;
    private static final Schema avro_schema_schedule;
    private static final Schema avro_schema_dataflow;
    private static final Schema avro_schema_functiondataflow;
    static {
        RecordSchema schedule = new RecordSchema("schedule", "all conditions within the fields must be met to run, they are AND conditions");
        schedule.add("weekdays", new AvroArray(AvroString.create()), "if provided, run only on these days, e.g. Mon-Fri", true);
        schedule.add("hours", new AvroArray(AvroInt.create()), "if provided, run only on these hours of the day", true);
        schedule.add("minutes", new AvroArray(AvroInt.create()), "if provided, run only on these minutes of the hours", true);
        schedule.add("days", new AvroArray(AvroInt.create()), "if provided, run only on these days of the month", true);
        schedule.add("last_day_of_month", AvroBoolean.create(), "an additional day to the days array", true);
        schedule.add("months", new AvroArray(AvroInt.create()), "if provided, run only on these months", true);

        RecordSchema commit_event = new RecordSchema("on_commit", "trigger if a commit of that type was issued");
        commit_event.add("schema_names", new AvroArray(AvroString.create()), "trigger when the table with this schema name has a commit", true);
        commit_event.add("topic_partitions", new AvroArray(AvroString.create()), "only trigger if data was in any of these topic/partitions", true);

        RecordSchema dataflow = new RecordSchema("dataflow", "the function should be called for all these dataflows");
        dataflow.add("dataflow_name", AvroString.create(), "the dataflow name to pass in as parameter", false);
        dataflow.add("delta_single_trigger", AvroBoolean.create(), "If true, ignore partition list for delta loads, use partitions for initial loads only.", true);
        dataflow.add("partitions", new AvroArray(AvroInt.create()), "the partition parameters to use for this dataflow", true);

        RecordSchema ondataflow = new RecordSchema("on_dataflows", "the function should be called for all these dataflows");
        ondataflow.add("function_name", AvroString.create(), "the function name triggering this event", false);
        ondataflow.add("dataflow_name", AvroString.create(), "the dataflow triggering this event", true);

        RecordSchema events = new RecordSchema("events", "a function can have different combinations of dataflows and events");
        events.add("on_commit", commit_event, "if provided, run only when a commit for this was found", true);
        events.add("on_dataflows", new AvroArray(ondataflow), "if provided, run when these dataflows completed", true);
        events.add("on_schedule", new AvroArray(schedule), "if provided, run only at the specified fixed times (in UTC); schedules and events are OR conditions", true);
        events.add("dataflows", new AvroArray(dataflow), "if provided, call the URL n times, once per dataflow or dataflow/partition", true);
        events.add("delay_seconds", AvroInt.create(), "if a first trigger event occured, wait this many seconds to collect more, thus avoiding frequent triggers", true);
        events.add("idle_seconds", AvroInt.create(), "wait until no trigger event occured for this many seconds and only then start, to avoid frequent triggers", true);
        events.add("on_schema", new AvroArray(AvroString.create()), "Trigger if that schema changed", true);

        SCHEMA.add("events", new AvroArray(events), "all combinations of dataflow and trigger events", true);
        SCHEMA.add("function_name", AvroString.create(), "an arbitrary name, often the function or container name", false);
        SCHEMA.add("endpoint", AvroString.create(), "the queue name of the function", false)
            .aliases("queuename");
        SCHEMA.add("function_text", AvroNVarchar.create(100), "the non-technical name of the function", true);
        SCHEMA.add("function_description", AvroString.create(), "a description of the function", true);
        SCHEMA.setPrimaryKeys("function_name");
        avro_schema = SCHEMA.createSchema();
        avro_schema_eventset = AvroUtils.getBaseSchema(avro_schema.getField("events").schema()).getElementType();
        avro_schema_commit_event = AvroUtils.getBaseSchema(avro_schema_eventset.getField("on_commit").schema());
        avro_schema_schedule = AvroUtils.getBaseSchema(avro_schema_eventset.getField("on_schedule").schema()).getElementType();
        avro_schema_dataflow = AvroUtils.getBaseSchema(avro_schema_eventset.getField("dataflows").schema()).getElementType();
        avro_schema_functiondataflow = AvroUtils.getBaseSchema(avro_schema_eventset.getField("on_dataflows").schema()).getElementType();
    }

    /**
     * Constructor for triggers
     */
    public Trigger() {
        super(avro_schema);
        AvroType.putRecordValue(this, SchemaConstants.SCHEMA_COLUMN_CHANGE_TYPE, RowType.UPSERT.getIdentifer());
        AvroType.putRecordValue(this, SchemaConstants.SCHEMA_COLUMN_CHANGE_TIME, 0L);
    }

    /**
     * Creates a trigger definition for a function name and queue name.
     *
     * @param functionName the function name
     * @param endpoint the queue name or other endpoints
     */
    public Trigger(String functionName, String endpoint) {
        this();
        this.put("function_name", functionName);
        this.put("endpoint", endpoint);
    }

    /**
     * Gets the function name for this trigger definition.
     *
     * @return the function name
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Name identifying the function to call.")
    public String getFunctionName() { 
        return AvroUtils.getAvroValue(this, "function_name", String.class);
    }

    /**
     * Sets the function name for this trigger definition.
     *
     * @param functionName the function name
     */
    public void setFunctionName(String functionName) { 
        this.put("function_name", functionName); 
    }

    /**
     * Gets the queue name associated with this trigger definition.
     *
     * @return the queue name
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Queue name or endpoint used to invoke the function.")
    public String getEndpoint() {
        return AvroUtils.getAvroValue(this, "endpoint", String.class);
    }

    /**
     * Sets the queue name associated with this trigger definition.
     *
     * @param endpoint the queue name
     */
    public void setEndpoint(String endpoint) { 
        this.put("endpoint", endpoint); 
    }
    
    /**
     * Gets the non-technical name of the function.
     *
     * @return the function text
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Non-technical name of the function.")
    public String getFunctionText() { 
        return AvroUtils.getAvroValue(this, "function_text", String.class);
    }

    /**
     * Sets the non-technical name of the function.
     *
     * @param functionText the function text
     */
    public void setFunctionText(String functionText) { 
        this.put("function_text", functionText); 
    }

    /**
     * Gets the description of the function.
     *
     * @return the function description
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Description of the function.")
    public String getFunctionDescription() { 
        return AvroUtils.getAvroValue(this, "function_description", String.class);
    }

    /**
     * Sets the description of the function.
     *
     * @param functionDescription the function description
     */
    public void setFunctionDescription(String functionDescription) { 
        this.put("function_description", functionDescription); 
    }

    /**
     * get all event sets
     * @return all event sets
     */
    @SuppressWarnings("unchecked")
    @io.swagger.v3.oas.annotations.media.Schema(description = "Alternative event configurations that can trigger the function.")
    public List<EventSet> getEvents() { 
        return (List<EventSet>) this.get("events"); 
    }

    /**
     * Creates and registers a new event set for this trigger definition.
     *
     * @return the newly created event set
     */
    public EventSet addEventSet() {
        EventSet e = new EventSet();

        List<EventSet> events = this.getEvents();
        if (events == null) {
            events = new ArrayList<>();
            this.put("events", events);
        }
        events.add(e);
        return e;
    }

    /**
     * Add this list as event set and update the parent trigger for each
     * @param eventsets list of all eventsets
     */
    public void setEvents(List<EventSet> eventsets) {
        if (eventsets == null) {
            this.put("events", null);
        } else {
            List<EventSet> events = new ArrayList<>();
            for (GenericData.Record r : eventsets) {
                if (r instanceof EventSet e) {
                    events.add(e);
                } else {
                    EventSet e = EventSet.from(r);
                    events.add(e);
                }
            }
            this.put("events", events);
        }
    }

   	/**
	 * Formats the current schema as pretty-printed Avro JSON.
	 *
	 * @return the schema formatted as Avro JSON
	 */
	public String toAvroJson() {
		return Trigger.SCHEMA.toAvroJson();
	}

    /**
     * Get the constant ValueSchema for the Trigger
     * @return the constant value schema
     */
    @JsonIgnore
    public ValueSchema getValueSchema() {
        return Trigger.SCHEMA;
    }

    /**
     * Get the constant Avro Schema for this record
     * @return the Avro schema
     */
    @JsonIgnore
    public Schema getSchema() {
        return super.getSchema();
    }

	/**
	 * Deserializes a JSON payload into a {@link Trigger} instance.
	 *
	 * @param json the JSON payload
	 * @return the parsed value schema
	 * @throws JsonMappingException if the JSON structure cannot be mapped
	 * @throws JsonProcessingException if the JSON payload cannot be read
	 */
	public static Trigger fromRecordJson(String json) throws JsonMappingException, JsonProcessingException {
		ObjectMapper om = AvroUtils.createJacksonOM();
		return om.readValue(json, Trigger.class);
	}

	/**
	 * Create the trigger instance from an Avro record.
	 *
	 * @param data the Avro record witht the data
	 * @return the Trigger instance
	 */
	public static Trigger fromRecord(GenericRecord data) {
        Trigger t = new Trigger();
        t.setFunctionName(AvroUtils.getAvroValue(data, "function_name", String.class));
        t.setEndpoint(AvroUtils.getAvroValue(data, "endpoint", String.class));
        t.setFunctionText(AvroUtils.getAvroValue(data, "function_text", String.class));
        t.setFunctionDescription(AvroUtils.getAvroValue(data, "function_description", String.class));
        t.setEvents(EventSet.from(AvroUtils.castListOfRecords(data.get("events"))));
        t.put(SchemaConstants.SCHEMA_COLUMN_CHANGE_TIME, data.get(SchemaConstants.SCHEMA_COLUMN_CHANGE_TIME));
        t.put(SchemaConstants.SCHEMA_COLUMN_CHANGE_TYPE, data.get(SchemaConstants.SCHEMA_COLUMN_CHANGE_TYPE));
        return t;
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

    /**
     * A trigger consists of 0..n event sets, which are different reasons to call the function.
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "A set of alternative conditions that can call the function.")
    public static class EventSet extends GenericData.Record {

        /**
         * Get the list of schema names that should trigger the function.
         * @return the list of schema names, or {@code null} if none are set
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Schema names whose changes trigger the function.")
        public List<String> getOnSchema() {
            return AvroUtils.getAvroListOfString(this, "on_schema");
        }

        /**
         * Sets the list of schema names that should trigger the function.
         * @param onSchema the list of schema names, or {@code null} if none are set
         */
        public void setOnSchema(List<String> onSchema) {
            this.put("on_schema", onSchema);
        }

       private static List<EventSet> from(List<? extends GenericRecord> data) {
            List<EventSet> l = new ArrayList<>();
            for (Object o : data) {
                if (o instanceof EventSet e) {
                    l.add(e);
                } else if (o instanceof GenericRecord r) {
                    l.add(EventSet.from(r));
                }
            }
            return l;
        }

        /**
         * Create the EventSet instance from an Avro record.
         *
         * @param data the Avro record witht the data
         * @return the EventSet instance
         * @throws AvroTypeException if the generic record and the type does not match
         */
        private static EventSet from(GenericRecord data) throws AvroTypeException {
            if (data == null ) {
                return null;
            } else if (data instanceof EventSet e) {
                return e;
            } else {
                EventSet t = new EventSet();
                t.setOnCommit(CommitEvent.from(AvroUtils.getAvroRecord(data, "on_commit")));
                t.setOnDataflows(FunctionDataflow.from(AvroUtils.getAvroListOfRecords(data, "on_dataflows")));
                t.setOnSchedule(Schedule.from(AvroUtils.getAvroListOfRecords(data, "on_schedule")));
                t.setDataflows(Dataflow.from(AvroUtils.getAvroListOfRecords(data, "dataflows")));
                t.setOnSchema(AvroUtils.castListType(data.get("on_schema"), String.class));
                t.setDelaySeconds(AvroUtils.getAvroValue(data, "delay_seconds", Integer.class));
                t.setIdleSeconds(AvroUtils.getAvroValue(data, "idle_seconds", Integer.class));
                return t;
            }
        }

        /**
         * Get the constant Avro Schema for this record
         * @return the Avro schema
         */
        @JsonIgnore
        public Schema getSchema() {
            return super.getSchema();
        }

        /**
         * Gets the list of schedules that should trigger the function.
         * @return the list of schedules, or {@code null} if none are set
         */
        @SuppressWarnings("unchecked")
        @JsonProperty("on_schedule")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Schedules that trigger the function; all specified schedule fields are combined with AND.")
        public List<Schedule> getOnSchedule() {
            return (List<Schedule>) this.get("on_schedule"); 
        }

        /**
         * Gets the commit event that should trigger the function.
         * @return the commit event configuration, or {@code null} if none is set
         */
        @JsonProperty("on_commit")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Commit conditions that trigger the function.")
        public CommitEvent getOnCommit() {
            return (CommitEvent) this.get("on_commit");
        }

        /**
         * Gets the list of dataflow names that should trigger the function.
         * @return the list of dataflow names, or {@code null} if none are set
         */
        @SuppressWarnings("unchecked")
        @JsonProperty("on_dataflows")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Dataflow completions that trigger the function.")
        public List<FunctionDataflow> getOnDataflows() {
            return (List<FunctionDataflow>) this.get("on_dataflows"); 
        }

        /**
         * Gets the list of dataflow trigger configurations.
         * @return the list of dataflow configurations, or {@code null} if none are set
         */
        @SuppressWarnings("unchecked")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Dataflow configurations for which to invoke the function.")
        public List<Dataflow> getDataflows() {
            return (List<Dataflow>) this.get("dataflows");
        }
        
        /**
         * Sets the list of schedules that should trigger the function.
         * @param onSchedule the list of schedules, or {@code null} if none are set
         */
        public void setOnSchedule(List<Schedule> onSchedule) {
            if (onSchedule == null) {
                this.put("on_schedule", null);
            } else if (onSchedule.isEmpty()) {
                this.put("on_schedule", null);
            } else {
                List<Schedule> list = new ArrayList<>();
                for (GenericData.Record r : onSchedule) {
                    list.add(Schedule.from(r));
                }
                this.put("on_schedule", list);
            }
        }

        /**
         * Sets the commit event that should trigger the function.
         * @param onCommit the commit event configuration, or {@code null} if none is set
         */
        public void setOnCommit(CommitEvent onCommit) {
            this.put("on_commit", onCommit);
        }

        /**
         * Sets the list of dataflow names that should trigger the function.
         * @param onDataflows the list of dataflow names, or {@code null} if none are set
         */
        public void setOnDataflows(List<FunctionDataflow> onDataflows) {
            if (onDataflows == null) {
                this.put("on_dataflows", null);
            } else if (onDataflows.isEmpty()) {
                this.put("on_dataflows", null);
            } else {
                List<FunctionDataflow> list = new ArrayList<>();
                for (GenericData.Record r : onDataflows) {
                    list.add(FunctionDataflow.from(r));
                }
                this.put("on_dataflows", list);
            }
        }

        /**
         * Sets the list of dataflow trigger configurations.
         * @param dataflows the list of dataflow configurations, or {@code null} if none are set
         */
        public void setDataflows(List<Dataflow> dataflows) {
            this.put("dataflows", dataflows);
        }

        /**
         * Gets the delay in seconds before collecting additional trigger events.
         *
         * @return the delay in seconds
         */
        @JsonProperty("delay_seconds")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Seconds to collect additional trigger events after the first event.")
        public Integer getDelaySeconds() { 
            return AvroUtils.getAvroValue(this, "delay_seconds", Integer.class); 
        }
        
        /**
         * Gets the idle time in seconds before starting the trigger.
         *
         * @return the idle time in seconds
         */
        @JsonProperty("idle_seconds")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Seconds without a trigger event to wait before starting.")
        public Integer getIdleSeconds() {
            return AvroUtils.getAvroValue(this, "idle_seconds", Integer.class); 
        }

        /**
         * set the delay of seconds
         * @param delaySeconds wait this many seconds
         */
        public void setDelaySeconds(Integer delaySeconds) {
            this.put("delay_seconds", delaySeconds);
        }

        /**
         * set the delay of seconds for which multiple commits are collected
         * @param idleSeconds collect for n seconds
         */
        public void setIdleSeconds(Integer idleSeconds) {
            this.put("idle_seconds", idleSeconds);
        }

        /**
         * Creates an empty event set.
         */
        public EventSet() {
            super(avro_schema_eventset);
        }

        /**
         * Adds a schedule to the event set with the specified parameters.
         * @param weekdays on which weekdays the dataflow should run
         * @param hours the hours to run
         * @param minutes the minutes to run
         * @param days the calendar days to run
         * @param months the months to run
         * @param lastDayOfMonth true if it should run on the last day of a month
         */
        public void addSchedule(List<DayOfWeek> weekdays, List<Integer> hours, List<Integer> minutes,
                                List<Integer> days, List<Integer> months, Boolean lastDayOfMonth) {
            Schedule s = new Schedule();
            if (weekdays != null) {
                s.setWeekdays(new ArrayList<>());
                for (DayOfWeek w : weekdays) s.getWeekdays().add(w.name());
            }
            s.setHours(hours);
            s.setMinutes(minutes);
            s.setDays(days);
            s.setLastDayOfMonth(lastDayOfMonth);
            s.setMonths(months);
            List<Schedule> onSchedule = getOnSchedule();
            if (onSchedule == null) {
                onSchedule = new ArrayList<>();
                this.put("on_schedule", onSchedule);
            }
            onSchedule.add(s);
        }

        /**
         * Adds a dataflow name that should trigger the function when that dataflow completes.
         *
         * @param functionName the function name
         * @param dataflowName the dataflow name
         */
        public void addDataflowEvent(String functionName, String dataflowName) {
            List<FunctionDataflow> onDataflows = getOnDataflows();
            if (onDataflows == null) {
                onDataflows = new ArrayList<>();
                this.put("on_dataflows", onDataflows);
            }
            onDataflows.add(new FunctionDataflow(functionName, dataflowName));
        }

        /**
         * Creates a commit event definition with schema names, topic partitions, and delay settings.
         *
         * @param schemaNames the schema names to watch for commits
          */
        public void addCommitEvent(String... schemaNames) {
            CommitEvent onCommit = getOnCommit();
            if (onCommit == null) {
                onCommit = new CommitEvent(Arrays.asList(schemaNames), null);
                this.put("on_commit", onCommit);
            } else {
                onCommit.addSchemaNames(schemaNames);
            }
        }

        /**
         * Sets the commit-based trigger event.
         *
         * @param schemaNames the schema names that should trigger the event
         * @param topicPartitions the topic partitions to monitor
         */
        public void setCommitEvent(List<String> schemaNames, List<String> topicPartitions) {
            CommitEvent onCommit = new CommitEvent(schemaNames, topicPartitions);
            this.put("on_commit", onCommit);
        }

        /**
         * Adds a dataflow trigger configuration for a given dataflow and partition list.
         *
         * @param dataflowName the dataflow name
         * @param partitions the partition numbers to use with the dataflow
         * @param delta_single_trigger true, if only the initial load should be triggered once per partition
         */
        public void addDataflow(String dataflowName, Boolean delta_single_trigger, List<Integer> partitions) {
            List<Dataflow> dataflows = getDataflows();
            if (dataflows == null) {
                dataflows = new ArrayList<>();
                this.put("dataflows", dataflows);
            }
            dataflows.add(new Dataflow(dataflowName, delta_single_trigger, partitions));
        }

    }


    /**
     * Schedule based triggers
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "UTC schedule conditions for triggering a function.")
    public static class Schedule extends GenericData.Record {

        /**
         * Creates an empty schedule.
         */
        public Schedule() {
            super(avro_schema_schedule);
        }

        /**
         * Create the Schedule instance from an Avro record.
         *
         * @param data the Avro record witht the data
         * @return the Trigger instance
         */
        private static Schedule from(GenericData.Record data) {
            if (data == null) {
                return null;
            } else if (data instanceof Schedule s) {
                return s;
            } else {
                Schedule t = new Schedule();
                t.setWeekdays(AvroUtils.castListType(data.get("weekdays"), String.class));
                t.setHours(AvroUtils.castListType(data.get("hours"), Integer.class));
                t.setMinutes(AvroUtils.castListType(data.get("minutes"), Integer.class));
                t.setDays(AvroUtils.castListType(data.get("days"), Integer.class));
                t.setMonths(AvroUtils.castListType(data.get("months"), Integer.class));
                t.setLastDayOfMonth(AvroUtils.castType(data.get("last_day_of_month"), Boolean.class));
                return t;
            }
        }

        private static List<Schedule> from(List<? extends GenericData.Record> data) {
            if (data == null) {
                return null;
            } else {
                List<Schedule> l = new ArrayList<>();
                for (GenericData.Record o : data) {
                    l.add(Schedule.from(o));
                }
                return l;
            }
        }

        /**
         * Get the constant Avro Schema for this record
         * @return the Avro schema
         */
        @JsonIgnore
        public Schema getSchema() {
            return super.getSchema();
        }

        /**
         * get all weeksdays for triger
         * @return list of weekdays
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Weekday names on which the function may run, for example MONDAY.")
        public List<String> getWeekdays() {
            return AvroUtils.getAvroListOfString(this, "weekdays");
        }

        /**
         * Sets the weekdays included in the schedule.
         *
         * @param weekdays the weekday names
         */
        public void setWeekdays(List<String> weekdays) {
            this.put("weekdays", weekdays);
        }

        /**
         * get all hours of the schedule
         * @return list of hours
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Hours of the day in which the function may run.")
        public List<Integer> getHours() {
            return AvroUtils.getAvroListOfInteger(this, "hours");
        }

        /**
         * Sets the hours included in the schedule.
         *
         * @param hours the hour values
         */
        public void setHours(List<Integer> hours) {
            this.put("hours", hours);
        }

        /**
         * get minutes of the schedule
         * @return list of minutes
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Minutes of each selected hour in which the function may run.")
        public List<Integer> getMinutes() {
            return AvroUtils.getAvroListOfInteger(this, "minutes");
        }

        /**
         * Sets the minutes included in the schedule.
         *
         * @param minutes the minute values
         */
        public void setMinutes(List<Integer> minutes) {
            this.put("minutes", minutes);
        }

        /**
         * get lsit of days of the schedule
         * @return list of calender days
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Days of the month in which the function may run.")
        public List<Integer> getDays() {
            return AvroUtils.getAvroListOfInteger(this, "days");
        }

        /**
         * Sets the day-of-month values included in the schedule.
         *
         * @param days the day values
         */
        public void setDays(List<Integer> days) {
            this.put("days", days);
        }
        /**
         * Gets whether the schedule should include the last day of the month.
         *
         * @return the last-day-of-month flag
         */
        @JsonProperty("last_day_of_month")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Whether to include the last day of each month.")
        public Boolean getLastDayOfMonth() {
            return (Boolean) this.get("last_day_of_month");
        }

        /**
         * Sets whether the schedule should include the last day of the month.
         *
         * @param lastDayOfMonth the last-day-of-month flag
         */
        public void setLastDayOfMonth(Boolean lastDayOfMonth) {
            this.put("last_day_of_month", lastDayOfMonth);
        }

        /**
         * get the list of months of the schedule
         * @return list of months
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Months in which the function may run.")
        public List<Integer> getMonths() {
            return AvroUtils.getAvroListOfInteger(this, "months");
        }

        /**
         * Sets the months included in the schedule.
         *
         * @param months the month values
         */
        public void setMonths(List<Integer> months) {
            this.put("months", months);
        }

    }

    /**
     * Commit event
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Filters for commit events that trigger a function.")
    public static class CommitEvent extends GenericData.Record {

        /**
         * Creates an empty commit event.
         */
        public CommitEvent() {
            super(avro_schema_commit_event);
        }

        /**
         * Create a CommitEvent instance from the Avro record
         * @param data avro record
         * @return new CommitEvent instance
         */
        public static CommitEvent from(GenericData.Record data) {
            if (data == null) {
                return null;
            } else if (data instanceof CommitEvent c) {
                return c;
            } else {
                CommitEvent c = new CommitEvent();
                c.put("schema_names", AvroUtils.castListType(data.get("schema_names"), String.class));
                c.put("topic_partitions", AvroUtils.castListType(data.get("topic_partitions"), String.class));
                return c;
            }
        }

        /**
         * Creates a commit event definition with schema names, topic partitions.
         *
         * @param schemaNames the schema names to watch for commits
         * @param topicPartitions the topic partitions to watch for commits
         */
        public CommitEvent(List<String> schemaNames, List<String> topicPartitions) {
            super(avro_schema_commit_event);
            this.put("schema_names", schemaNames);
            this.put("topic_partitions", topicPartitions);
        }

        /**
         * Creates a commit event definition with schema names.
         *
         * @param schemaName the schema to watch for commits
         */
        public CommitEvent(String schemaName) {
            this(Arrays.asList(schemaName), null);
        }

        /**
         * Get the constant Avro Schema for this record
         * @return the Avro schema
         */
        @JsonIgnore
        public Schema getSchema() {
            return super.getSchema();
        }

        /**
         * get the list of loaded schemas
         * @return list of schemas
         */
        @JsonProperty("schema_names")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Schema names whose commits trigger the function.")
        public List<String> getSchemaNames() {
            return AvroUtils.castListType(this.get("schema_names"), String.class);
        }

        /**
         * get the topic partitions loaded
         * @return list of topics
         */
        @JsonProperty("topic_partitions")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Topic partitions whose commits trigger the function.")
        public List<String> getTopicPartitions() {
            return AvroUtils.castListType(this.get("topic_partitions"), String.class);
        }

        /**
         * set schema names
         * @param schemaNames list of schema names
         */
        public void setSchemaNames(List<String> schemaNames) {
            this.put("schema_names", schemaNames);
        }

        public void addSchemaNames(String... schemaNames) {
            List<String> s = getSchemaNames();
            if (s == null) {
                s = new ArrayList<>();
                this.put("schema_names", s);
            }
            s.addAll(Arrays.asList(schemaNames));
        }

        /**
         * set the list of topic partitions
         * @param topicPartitions list of topic partitions
         */
        public void setTopicPartitions(List<String> topicPartitions) {
            this.put("topic_partitions", topicPartitions);
        }

    }

    /**
     * FunctionDataflow tuple
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Function and dataflow names used for a dataflow-completion trigger.")
    public static class FunctionDataflow extends GenericData.Record {

        public FunctionDataflow() {
            super(avro_schema_functiondataflow);
        }

        /**
         * Creates a FunctionDataflow instance with the specified function name and dataflow name.
         * @param functionName the function name
         * @param dataflowName the dataflow name
         */
        public FunctionDataflow(String functionName, String dataflowName) {
            this();
            this.put("function_name", functionName);
            this.put("dataflow_name", dataflowName);
        }

        private static List<FunctionDataflow> from(List<? extends GenericData.Record> data) {
            if (data == null) {
                return null;
            } else {
                List<FunctionDataflow> l = new ArrayList<>();
                for (GenericData.Record o : data) {
                    l.add(FunctionDataflow.from(o));
                }
                return l;
            }
        }

        /**
         * Get the constant Avro Schema for this record
         * @return the Avro schema
         */
        @JsonIgnore
        public Schema getSchema() {
            return super.getSchema();
        }

        /**
         * Gets the function name associated with this FunctionDataflow.
         * @return the function name
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Name of the function to call when the dataflow completes.")
        public String getFunctionName() {
            return AvroUtils.getAvroValue(this, "function_name", String.class);
        }

        /**
         * Sets the function name associated with this FunctionDataflow.
         * @param functionName the function name
         */
        public void setFunctionName(String functionName) {
            this.put("function_name", functionName);
        }

        /**
         * Gets the dataflow name associated with this FunctionDataflow.
         * @return the dataflow name
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Name of the completed dataflow that triggers the function.")
        public String getDataflowName() {
            return AvroUtils.getAvroValue(this, "dataflow_name", String.class);
        }

        /**
         * Sets the dataflow name associated with this FunctionDataflow.
         * @param dataflowName the dataflow name
         */
        public void setDataflowName(String dataflowName) {
            this.put("dataflow_name", dataflowName);
        }

        /**
         * Create the FunctionDataflow instance from an Avro record.
         *
         * @param data the Avro record witht the data
         * @return the Trigger instance
         */
        private static FunctionDataflow from(GenericData.Record data) {
            if (data == null) {
                return null;
            } else if (data instanceof FunctionDataflow t) {
                return t;
            } else {
                FunctionDataflow t = new FunctionDataflow();
                t.setFunctionName(AvroUtils.getAvroValue(data, "function_name", String.class));
                t.setDataflowName(AvroUtils.getAvroValue(data, "dataflow_name", String.class));
                return t;
            }
        }

    }

    /**
     * Dataflow event
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Dataflow and partition parameters for invoking a function.")
    public static class Dataflow extends GenericData.Record {

        /**
         * Creates an empty dataflow trigger configuration.
         */
        public Dataflow() {
            super(avro_schema_dataflow);
        }

        private static List<Dataflow> from(List<? extends GenericData.Record> data) {
            if (data == null) {
                return null;
            } else {
                List<Dataflow> l = new ArrayList<>();
                for (GenericData.Record o : data) {
                    l.add(Dataflow.from(o));
                }
                return l;
            }
        }

        private static Dataflow from(GenericData.Record data) {
            if (data == null) {
                return null;
            } else if (data instanceof Dataflow d) {
                return d;
            } else {
                Dataflow d = new Dataflow();
                d.setDataflowName(AvroUtils.getAvroValue(data, "dataflow_name", String.class));
                d.setDeltaSingleTrigger(AvroUtils.getAvroValue(data, "delta_single_trigger", Boolean.class));
                d.setPartitions(AvroUtils.getAvroListOfInteger(data, "partitions"));
                return d;
            }
        }

        /**
         * Creates a dataflow trigger configuration.
         *
         * @param dataflowName the dataflow name
         * @param deltaSingleTrigger whether delta loads should ignore the partition list
         * @param partitions the partition values to use for the dataflow
         */
        public Dataflow(String dataflowName, Boolean deltaSingleTrigger, List<Integer> partitions) {
            this();
            this.put("dataflow_name", dataflowName);
            this.put("delta_single_trigger", deltaSingleTrigger);
            this.put("partitions", partitions);
        }
        
        /**
         * Get the constant Avro Schema for this record
         * @return the Avro schema
         */
        @JsonIgnore
        public Schema getSchema() {
            return super.getSchema();
        }

        /**
         * Gets the dataflow name passed to the function.
         *
         * @return the dataflow name
         */
        @JsonProperty("dataflow_name")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Dataflow name passed to the function.")
        public String getDataflowName() {
            return AvroUtils.getAvroValue(this, "dataflow_name", String.class);
        }

        /**
         * Sets the dataflow name passed to the function.
         *
         * @param dataflowName the dataflow name
         */
        public void setDataflowName(String dataflowName) {
            this.put("dataflow_name", dataflowName);
        }

        /**
         * Gets whether delta loads should ignore the partition list and only use partitions for initial loads.
         *
         * @return the delta-single-trigger flag
         */
        @JsonProperty("delta_single_trigger")
        @io.swagger.v3.oas.annotations.media.Schema(description = "When true, ignore partitions for delta loads and use them only for initial loads.")
        public Boolean getDeltaSingleTrigger() {
            return AvroUtils.getAvroValue(this, "delta_single_trigger", Boolean.class);
        }

        /**
         * Sets whether delta loads should ignore the partition list and only use partitions for initial loads.
         *
         * @param deltaSingleTrigger the delta-single-trigger flag
         */
        public void setDeltaSingleTrigger(Boolean deltaSingleTrigger) {
            this.put("delta_single_trigger", deltaSingleTrigger);
        }

        /**
         * Get the list of partitions to generate trigger messages for
         * @return list of partitions
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Partition numbers passed to the function for this dataflow.")
        public List<Integer> getPartitions() {
            return AvroUtils.getAvroListOfInteger(this, "partitions");
        }
        /**
         * Sets the partition list used for the dataflow trigger.
         *
         * @param partitions the partition numbers
         */
        public void setPartitions(List<Integer> partitions) {
            this.put("partitions", partitions);
        }

    }
}
