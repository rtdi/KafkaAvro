package io.rtdi.bigdata.kafka.avro.objects;

import java.time.DayOfWeek;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import org.apache.avro.AvroTypeException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;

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
import io.rtdi.bigdata.kafka.avro.datatypes.RecordSchema;
import io.rtdi.bigdata.kafka.avro.recordbuilders.ValueSchema;

/**
 * Stores the information when to call a function.
 */
@io.swagger.v3.oas.annotations.media.Schema(description = "Defines when and how a function is called.")
public class Trigger {
    private String functionName;
    private String functionText;
    private String functionDescription;
    private String endpoint;
    private List<EventSet> events = new ArrayList<>();
    /**
     * The value schema for the trigger definition.
     */
    public static final ValueSchema trigger_schema = new ValueSchema("trigger", "Trigger for a function to be called when certain events occur");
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

        trigger_schema.add("events", new AvroArray(events), "all combinations of dataflow and trigger events", true);
        trigger_schema.add("function_name", AvroString.create(), "an arbitrary name, often the function or container name", false);
        trigger_schema.add("endpoint", AvroString.create(), "the queue name of the function", false)
            .aliases("queuename");
        trigger_schema.add("function_text", AvroNVarchar.create(100), "the non-technical name of the function", true);
        trigger_schema.add("function_description", AvroString.create(), "a description of the function", true);
        trigger_schema.setPrimaryKeys("function_name");
        avro_schema = trigger_schema.createSchema();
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
    }

    /**
     * Creates a trigger definition for a function name and queue name.
     *
     * @param functionName the function name
     * @param endpoint the queue name or other endpoints
     */
    public Trigger(String functionName, String endpoint) {
        this.functionName = functionName;
        this.endpoint = endpoint;
    }

    /**
     * Get the current object as GenericRecord
     * @return GenericRecord
     */
    public GenericData.Record toRecord() {
        GenericData.Record r = new GenericData.Record(avro_schema);
        r.put("events", EventSet.create(events));
        r.put("function_name", this.functionName);
        r.put("endpoint", this.endpoint);
        r.put("function_text", this.functionText);
        r.put("function_description", this.functionDescription);
        return r;
    }

    /**
     * Create a trigger instance from the Avro record data
     * 
     * @param data Avro record
     * @return the Trigger instance
     * @throws AvroTypeException in case the record does not match the structure
     */
    public static Trigger from(GenericData.Record data) throws AvroTypeException {
        Trigger t = new Trigger();
        t.setFunctionName(AvroUtils.getAvroValue(data, "function_name", String.class));
        t.setEndpoint(AvroUtils.getAvroValue(data, "endpoint", String.class));
        t.setFunctionText(AvroUtils.getAvroValue(data, "function_text", String.class));
        t.setFunctionDescription(AvroUtils.getAvroValue(data, "function_description", String.class));
        t.setEvents(EventSet.from(AvroUtils.getAvroListOfRecords(data, "events")));
        return t;
    }

    /**
     * Gets the function name for this trigger definition.
     *
     * @return the function name
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Name identifying the function to call.")
    public String getFunctionName() { return functionName; }

    /**
     * Sets the function name for this trigger definition.
     *
     * @param functionName the function name
     */
    public void setFunctionName(String functionName) { this.functionName = functionName; }

    /**
     * Gets the queue name associated with this trigger definition.
     *
     * @return the queue name
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Queue name or endpoint used to invoke the function.")
    public String getEndpoint() { return endpoint; }

    /**
     * Sets the queue name associated with this trigger definition.
     *
     * @param endpoint the queue name
     */
    public void setEndpoint(String endpoint) { this.endpoint = endpoint; }
    
    /**
     * Gets the non-technical name of the function.
     *
     * @return the function text
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Non-technical name of the function.")
    public String getFunctionText() { return functionText; }

    /**
     * Sets the non-technical name of the function.
     *
     * @param functionText the function text
     */
    public void setFunctionText(String functionText) { this.functionText = functionText; }

    /**
     * Gets the description of the function.
     *
     * @return the function description
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Description of the function.")
    public String getFunctionDescription() { return functionDescription; }

    /**
     * Sets the description of the function.
     *
     * @param functionDescription the function description
     */
    public void setFunctionDescription(String functionDescription) { this.functionDescription = functionDescription; }

    /**
     * get all event sets
     * @return all event sets
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Alternative event configurations that can trigger the function.")
    public List<EventSet> getEvents() { return events; }

    /**
     * Creates and registers a new event set for this trigger definition.
     *
     * @return the newly created event set
     */
    public EventSet addEventSet() {
        EventSet e = new EventSet();
        this.events.add(e);
        return e;
    }

    /**
     * Add this list as event set and update the parent trigger for each
     * @param eventsets list of all eventsets
     */
    public void setEvents(List<EventSet> eventsets) {
        this.events = eventsets;
    }

    /**
     * Returns a readable description of the trigger definition.
     *
     * @return the trigger description
     */
    @Override
    public String toString() { return "Triggers for function " + functionName; }

    /**
     * Returns a hash code based on the function name.
     *
     * @return the hash code for this trigger definition
     */
    @Override
    public int hashCode() { return Objects.hashCode(functionName); }

    @Override
    public boolean equals(Object o) {
        if (o == null) {
            return false;
        } else if (o instanceof Trigger t) {
            return Objects.equals(this.functionName, t.functionName) && 
                Objects.equals(this.endpoint, t.endpoint) &&
                AvroUtils.isEqual(this.events, t.events);
        } else {
            return false;
        }
    }

    	/**
	 * Formats the current schema as pretty-printed Avro JSON.
	 *
	 * @return the schema formatted as Avro JSON
	 */
	public String toAvroJson() {
		return Trigger.trigger_schema.toAvroJson();
	}

    /**
     * Get the constant ValueSchema for the Trigger
     * @return the constant value schema
     */
    @JsonIgnore
    public ValueSchema getValueSchema() {
        return Trigger.trigger_schema;
    }

    /**
     * Get the constant Avro Schema for this record
     * @return the Avro schema
     */
    @JsonIgnore
    public Schema getSchema() {
        return Trigger.avro_schema;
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
	public static Trigger fromRecord(GenericData.Record data) {
        Trigger t = new Trigger();
        t.setFunctionName(AvroUtils.getAvroValue(data, "function_name", String.class));
        t.setEndpoint(AvroUtils.getAvroValue(data, "endpoint", String.class));
        t.setFunctionText(AvroUtils.getAvroValue(data, "function_text", String.class));
        t.setFunctionDescription(AvroUtils.getAvroValue(data, "function_description", String.class));
        t.setEvents(EventSet.from(AvroUtils.castListOfRecords(data.get("events"))));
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
    public static class EventSet {
        private List<Schedule> onSchedule;
        private CommitEvent onCommit;
        private List<FunctionDataflow> onDataflows;
        private List<Dataflow> dataflows;
        private List<String> onSchema;
        private Integer delaySeconds;
        private Integer idleSeconds;

        /**
         * Get the list of schema names that should trigger the function.
         * @return the list of schema names, or {@code null} if none are set
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Schema names whose changes trigger the function.")
        public List<String> getOnSchema() {
            return onSchema;
        }

        /**
         * Sets the list of schema names that should trigger the function.
         * @param onSchema the list of schema names, or {@code null} if none are set
         */
        public void setOnSchema(List<String> onSchema) {
            this.onSchema = onSchema;
        }

        private static List<GenericData.Record> create(List<EventSet> events) {
            if (events == null) {
                return null;
            } else {
                List<GenericData.Record> records = new ArrayList<>();
                for (EventSet e : events) {
                    records.add(e.create());
                }
                return records;
            }
        }

        private GenericData.Record create() {
            GenericData.Record r = new GenericData.Record(avro_schema_eventset);
            r.put("on_commit", CommitEvent.create(this.onCommit));
            r.put("on_schedule", Schedule.create(this.onSchedule));
            r.put("on_dataflows", FunctionDataflow.create(this.onDataflows));
            r.put("dataflows", Dataflow.create(this.dataflows));
            r.put("on_schema", this.onSchema);
            r.put("delay_seconds", this.delaySeconds);
            r.put("idle_seconds", this.idleSeconds);
            return r;
        }

        /**
         * Create the EventSet instance from an Avro record.
         *
         * @param data the Avro record witht the data
         * @return the EventSet instance
         * @throws AvroTypeException if the generic record and the type does not match
         */
        private static EventSet from(GenericData.Record data) throws AvroTypeException {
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

        private static List<EventSet> from(List<?> data) {
            List<EventSet> l = new ArrayList<>();
            for (Object o : data) {
                if (o instanceof GenericData.Record r) {
                    l.add(EventSet.from(r));
                }
            }
            return l;
        }

        /**
         * Gets the list of schedules that should trigger the function.
         * @return the list of schedules, or {@code null} if none are set
         */
        @JsonProperty("on_schedule")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Schedules that trigger the function; all specified schedule fields are combined with AND.")
        public List<Schedule> getOnSchedule() { return onSchedule; }

        /**
         * Gets the commit event that should trigger the function.
         * @return the commit event configuration, or {@code null} if none is set
         */
        @JsonProperty("on_commit")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Commit conditions that trigger the function.")
        public CommitEvent getOnCommit() { return onCommit; }

        /**
         * Gets the list of dataflow names that should trigger the function.
         * @return the list of dataflow names, or {@code null} if none are set
         */
        @JsonProperty("on_dataflows")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Dataflow completions that trigger the function.")
        public List<FunctionDataflow> getOnDataflows() { return onDataflows; }

        /**
         * Gets the list of dataflow trigger configurations.
         * @return the list of dataflow configurations, or {@code null} if none are set
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Dataflow configurations for which to invoke the function.")
        public List<Dataflow> getDataflows() { return dataflows; }
        
        /**
         * Sets the list of schedules that should trigger the function.
         * @param onSchedule the list of schedules, or {@code null} if none are set
         */
        public void setOnSchedule(List<Schedule> onSchedule) {
            this.onSchedule = onSchedule;
        }

        /**
         * Sets the commit event that should trigger the function.
         * @param onCommit the commit event configuration, or {@code null} if none is set
         */
        public void setOnCommit(CommitEvent onCommit) {
            this.onCommit = onCommit;
        }

        /**
         * Sets the list of dataflow names that should trigger the function.
         * @param onDataflows the list of dataflow names, or {@code null} if none are set
         */
        public void setOnDataflows(List<FunctionDataflow> onDataflows) {
            this.onDataflows = onDataflows;
        }

        /**
         * Sets the list of dataflow trigger configurations.
         * @param dataflows the list of dataflow configurations, or {@code null} if none are set
         */
        public void setDataflows(List<Dataflow> dataflows) {
            this.dataflows = dataflows;
        }

        /**
         * Gets the delay in seconds before collecting additional trigger events.
         *
         * @return the delay in seconds
         */
        @JsonProperty("delay_seconds")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Seconds to collect additional trigger events after the first event.")
        public Integer getDelaySeconds() { return delaySeconds; }
        
        /**
         * Gets the idle time in seconds before starting the trigger.
         *
         * @return the idle time in seconds
         */
        @JsonProperty("idle_seconds")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Seconds without a trigger event to wait before starting.")
        public Integer getIdleSeconds() { return idleSeconds; }

        /**
         * set the delay of seconds
         * @param delaySeconds wait this many seconds
         */
        public void setDelaySeconds(Integer delaySeconds) {
            this.delaySeconds = delaySeconds;
        }

        /**
         * set the delay of seconds for which multiple commits are collected
         * @param idleSeconds collect for n seconds
         */
        public void setIdleSeconds(Integer idleSeconds) {
            this.idleSeconds = idleSeconds;
        }

        /**
         * Creates an empty event set.
         */
        public EventSet() {
            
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
            if (this.onSchedule == null) this.onSchedule = new ArrayList<>();
            this.onSchedule.add(s);
        }

        /**
         * Adds a dataflow name that should trigger the function when that dataflow completes.
         *
         * @param functionName the function name
         * @param dataflowName the dataflow name
         */
        public void addDataflowEvent(String functionName, String dataflowName) {
            if (this.onDataflows == null) this.onDataflows = new ArrayList<>();
            this.onDataflows.add(new FunctionDataflow(functionName, dataflowName));
        }

        /**
         * Creates a commit event definition with schema names, topic partitions, and delay settings.
         *
         * @param schemaNames the schema names to watch for commits
          */
        public void addCommitEvent(String... schemaNames) {
            this.onCommit = new CommitEvent(Arrays.asList(schemaNames), null);
        }

        /**
         * Sets the commit-based trigger event.
         *
         * @param schemaNames the schema names that should trigger the event
         * @param topicPartitions the topic partitions to monitor
         */
        public void setCommitEvent(List<String> schemaNames, List<String> topicPartitions) {
            this.onCommit = new CommitEvent(schemaNames, topicPartitions);
        }

        /**
         * Adds a dataflow trigger configuration for a given dataflow and partition list.
         *
         * @param dataflowName the dataflow name
         * @param partitions the partition numbers to use with the dataflow
         * @param delta_single_trigger true, if only the initial load should be triggered once per partition
         */
        public void addDataflow(String dataflowName, Boolean delta_single_trigger, List<Integer> partitions) {
            if (this.dataflows == null) this.dataflows = new ArrayList<>();
            this.dataflows.add(new Dataflow(dataflowName, delta_single_trigger, partitions));
        }

        /**
         * Returns a hash code based on the parent function name.
         *
         * @return the hash code for this event set
         */
        @Override
        public int hashCode() { return 0; }

        @Override
        public boolean equals(Object o) {
            if (o == null) {
                return false;
            } else if (o instanceof EventSet t) {
                return Objects.equals(this.onCommit, t.onCommit) && 
                    AvroUtils.isEqual(this.onSchedule, t.onSchedule) && 
                    AvroUtils.isEqual(this.onDataflows, t.onDataflows) && 
                    AvroUtils.isEqual(this.dataflows, t.dataflows) &&
                    AvroUtils.isEqual(this.onSchema, t.onSchema) &&
                    Objects.equals(this.delaySeconds, t.delaySeconds) &&
                    Objects.equals(this.idleSeconds, t.idleSeconds);
            } else {
                return false;
            }
        }
    }


    /**
     * Schedule based triggers
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "UTC schedule conditions for triggering a function.")
    public static class Schedule {
        private List<String> weekdays;
        private List<Integer> hours;
        private List<Integer> minutes;
        private List<Integer> days;
        private Boolean lastDayOfMonth;
        private List<Integer> months;

        /**
         * Creates an empty schedule.
         */
        public Schedule() {
        }

        private static List<Schedule> from(List<GenericData.Record> data) {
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
         * Create the Schedule instance from an Avro record.
         *
         * @param data the Avro record witht the data
         * @return the Trigger instance
         */
        private static Schedule from(GenericData.Record data) {
            Schedule t = new Schedule();
            t.setWeekdays(AvroUtils.castListType(data.get("weekdays"), String.class));
            t.setHours(AvroUtils.castListType(data.get("hours"), Integer.class));
            t.setMinutes(AvroUtils.castListType(data.get("minutes"), Integer.class));
            t.setDays(AvroUtils.castListType(data.get("days"), Integer.class));
            t.setMonths(AvroUtils.castListType(data.get("months"), Integer.class));
            t.setLastDayOfMonth(AvroUtils.castType(data.get("last_day_of_month"), Boolean.class));
            return t;
        }

        private static List<GenericData.Record> create(List<Schedule> onSchedule) {
            if (onSchedule == null) {
                return null;
            } else {
                List<GenericData.Record> records = new ArrayList<>();
                for (Schedule e : onSchedule) {
                    records.add(e.create());
                }
                return records;
            }
        }

        private GenericData.Record create() {
            GenericData.Record r = new GenericData.Record(avro_schema_schedule);
            r.put("weekdays", this.weekdays);
            r.put("hours", this.hours);
            r.put("minutes", this.minutes);
            r.put("days", this.days);
            r.put("last_day_of_month", this.lastDayOfMonth);
            r.put("months", this.months);
            return r;
         }


        /**
         * get all weeksdays for triger
         * @return list of weekdays
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Weekday names on which the function may run, for example MONDAY.")
        public List<String> getWeekdays() { return weekdays; }

        /**
         * Sets the weekdays included in the schedule.
         *
         * @param weekdays the weekday names
         */
        public void setWeekdays(List<String> weekdays) { this.weekdays = weekdays; }

        /**
         * get all hours of the schedule
         * @return list of hours
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Hours of the day in which the function may run.")
        public List<Integer> getHours() { return hours; }

        /**
         * Sets the hours included in the schedule.
         *
         * @param hours the hour values
         */
        public void setHours(List<Integer> hours) { this.hours = hours; }

        /**
         * get minutes of the schedule
         * @return list of minutes
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Minutes of each selected hour in which the function may run.")
        public List<Integer> getMinutes() { return minutes; }

        /**
         * Sets the minutes included in the schedule.
         *
         * @param minutes the minute values
         */
        public void setMinutes(List<Integer> minutes) { this.minutes = minutes; }

        /**
         * get lsit of days of the schedule
         * @return list of calender days
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Days of the month in which the function may run.")
        public List<Integer> getDays() { return days; }

        /**
         * Sets the day-of-month values included in the schedule.
         *
         * @param days the day values
         */
        public void setDays(List<Integer> days) { this.days = days; }
        /**
         * Gets whether the schedule should include the last day of the month.
         *
         * @return the last-day-of-month flag
         */
        @JsonProperty("last_day_of_month")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Whether to include the last day of each month.")
        public Boolean getLastDayOfMonth() { return lastDayOfMonth; }

        /**
         * Sets whether the schedule should include the last day of the month.
         *
         * @param lastDayOfMonth the last-day-of-month flag
         */
        public void setLastDayOfMonth(Boolean lastDayOfMonth) { this.lastDayOfMonth = lastDayOfMonth; }

        /**
         * get the list of months of the schedule
         * @return list of months
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Months in which the function may run.")
        public List<Integer> getMonths() { return months; }

        /**
         * Sets the months included in the schedule.
         *
         * @param months the month values
         */
        public void setMonths(List<Integer> months) { this.months = months; }

        /**
         * Returns a readable description of the schedule.
         *
         * @return the schedule description
         */
        @Override
        public String toString() { return "Schedule"; }

        @Override
        public int hashCode() { return 0; }

        @Override
        public boolean equals(Object o) {
            if (o == null) {
                return false;
            } else if (o instanceof Schedule t) {
                return Objects.equals(this.lastDayOfMonth, t.lastDayOfMonth) && 
                    AvroUtils.isEqual(this.weekdays, t.weekdays) && 
                    AvroUtils.isEqual(this.hours, t.hours) && 
                    AvroUtils.isEqual(this.minutes, t.minutes) && 
                    AvroUtils.isEqual(this.days, t.days) && 
                    AvroUtils.isEqual(this.months, t.months);
            } else {
                return false;
            }
        }

    }

    /**
     * Commit event
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Filters for commit events that trigger a function.")
    public static class CommitEvent {
        private List<String> schemaNames;
        private List<String> topicPartitions;

        /**
         * Creates an empty commit event.
         */
        public CommitEvent() {
        }

        /**
         * Create a CommitEvent instance from the Avro record
         * @param data avro record
         * @return new CommitEvent instance
         */
        public static CommitEvent from(GenericData.Record data) {
            if (data == null) {
                return null;
            } else {
                CommitEvent c = new CommitEvent();
                c.setSchemaNames(AvroUtils.castListType(data.get("schema_names"), String.class));
                c.setTopicPartitions(AvroUtils.castListType(data.get("topic_partitions"), String.class));
                return c;
            }
        }

        private static GenericData.Record create(CommitEvent onCommit) {
            if (onCommit == null) {
                return null;
            } else {
                return onCommit.create();
            }
        }

        private GenericData.Record create() {
            GenericData.Record r = new GenericData.Record(avro_schema_commit_event);
            r.put("schema_names", this.schemaNames);
            r.put("topic_partitions", this.topicPartitions);
            return r;
        }

        /**
         * Creates a commit event definition with schema names, topic partitions.
         *
         * @param schemaNames the schema names to watch for commits
         * @param topicPartitions the topic partitions to watch for commits
         */
        public CommitEvent(List<String> schemaNames, List<String> topicPartitions) {
            this.schemaNames = schemaNames;
            this.topicPartitions = topicPartitions;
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
         * get the list of loaded schemas
         * @return list of schemas
         */
        @JsonProperty("schema_names")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Schema names whose commits trigger the function.")
        public List<String> getSchemaNames() { return schemaNames; }

        /**
         * get the topic partitions loaded
         * @return list of topics
         */
        @JsonProperty("topic_partitions")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Topic partitions whose commits trigger the function.")
        public List<String> getTopicPartitions() { return topicPartitions; }

        /**
         * set schema names
         * @param schemaNames list of schema names
         */
        public void setSchemaNames(List<String> schemaNames) {
            this.schemaNames = schemaNames;
        }

        /**
         * set the list of topic partitions
         * @param topicPartitions list of topic partitions
         */
        public void setTopicPartitions(List<String> topicPartitions) {
            this.topicPartitions = topicPartitions;
        }

        /**
         * Returns a readable description of the commit event.
         *
         * @return the commit event description
         */
        @Override
        public String toString() { return "CommitEvent: " + schemaNames; }

        @Override
        public int hashCode() { return 0; }

        @Override
        public boolean equals(Object o) {
            if (o == null) {
                return false;
            } else if (o instanceof CommitEvent t) {
                return AvroUtils.isEqual(this.schemaNames, t.schemaNames) && 
                    AvroUtils.isEqual(this.topicPartitions, t.topicPartitions);
            } else {
                return false;
            }
        }
    }

    /**
     * FunctionDataflow tuple
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Function and dataflow names used for a dataflow-completion trigger.")
    public static class FunctionDataflow {
        private String functionName;
        private String dataflowName;

        public FunctionDataflow() {
        }

        /**
         * Creates a FunctionDataflow instance with the specified function name and dataflow name.
         * @param functionName the function name
         * @param dataflowName the dataflow name
         */
        public FunctionDataflow(String functionName, String dataflowName) {
            this.functionName = functionName;
            this.dataflowName = dataflowName;
        }

        /**
         * Gets the function name associated with this FunctionDataflow.
         * @return the function name
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Name of the function to call when the dataflow completes.")
        public String getFunctionName() { return functionName; }

        /**
         * Sets the function name associated with this FunctionDataflow.
         * @param functionName the function name
         */
        public void setFunctionName(String functionName) { this.functionName = functionName; }

        /**
         * Gets the dataflow name associated with this FunctionDataflow.
         * @return the dataflow name
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Name of the completed dataflow that triggers the function.")
        public String getDataflowName() { return dataflowName; }
        /**
         * Sets the dataflow name associated with this FunctionDataflow.
         * @param dataflowName the dataflow name
         */
        public void setDataflowName(String dataflowName) { this.dataflowName = dataflowName; }

        private static List<FunctionDataflow> from(List<GenericData.Record> data) {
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
         * Create the FunctionDataflow instance from an Avro record.
         *
         * @param data the Avro record witht the data
         * @return the Trigger instance
         */
        private static FunctionDataflow from(GenericData.Record data) {
            FunctionDataflow t = new FunctionDataflow();
            t.setFunctionName(AvroUtils.getAvroValue(data, "function_name", String.class));
            t.setDataflowName(AvroUtils.getAvroValue(data, "dataflow_name", String.class));
            return t;
        }

        private static List<GenericData.Record> create(List<FunctionDataflow> onFunctionDataflow) {
            if (onFunctionDataflow == null) {
                return null;
            } else {
                List<GenericData.Record> records = new ArrayList<>();
                for (FunctionDataflow e : onFunctionDataflow) {
                    records.add(e.create());
                }
                return records;
            }
        }

        private GenericData.Record create() {
            GenericData.Record r = new GenericData.Record(avro_schema_functiondataflow);
            r.put("function_name", this.functionName);
            r.put("dataflow_name", this.dataflowName);
            return r;
         }

        @Override
        public int hashCode() { return 0; }

        @Override
        public boolean equals(Object o) {
            if (o == null) {
                return false;
            } else if (o instanceof FunctionDataflow t) {
                return Objects.equals(this.functionName, t.functionName) && 
                    Objects.equals(this.dataflowName, t.dataflowName);
            } else {
                return false;
            }
        }
    }

    /**
     * Dataflow event
     */
    @io.swagger.v3.oas.annotations.media.Schema(description = "Dataflow and partition parameters for invoking a function.")
    public static class Dataflow {
        private String dataflowName;
        private Boolean deltaSingleTrigger;
        private List<Integer> partitions;

        /**
         * Creates an empty dataflow trigger configuration.
         */
        public Dataflow() {
        }

        private static List<Dataflow> from(List<GenericData.Record> data) {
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
            Dataflow d = new Dataflow();
            d.setDataflowName(AvroUtils.getAvroValue(data, "dataflow_name", String.class));
            d.setDeltaSingleTrigger(AvroUtils.getAvroValue(data, "delta_single_trigger", Boolean.class));
            d.setPartitions(AvroUtils.getAvroListOfInteger(data, "partitions"));
            return d;
        }

        private static List<GenericData.Record> create(List<Dataflow> dataflows) {
            if (dataflows == null) {
                return null;
            } else {
                List<GenericData.Record> records = new ArrayList<>();
                for (Dataflow e : dataflows) {
                    records.add(e.create());
                }
                return records;
            }
        }

        private GenericData.Record create() {
            GenericData.Record r = new GenericData.Record(avro_schema_dataflow);
            r.put("dataflow_name", this.dataflowName);
            r.put("delta_single_trigger", this.deltaSingleTrigger);
            r.put("partitions", this.partitions);
            return r;
         }

        /**
         * Creates a dataflow trigger configuration.
         *
         * @param dataflowName the dataflow name
         * @param deltaSingleTrigger whether delta loads should ignore the partition list
         * @param partitions the partition values to use for the dataflow
         */
        public Dataflow(String dataflowName, Boolean deltaSingleTrigger, List<Integer> partitions) {
            this.dataflowName = dataflowName;
            this.deltaSingleTrigger = deltaSingleTrigger;
            this.partitions = partitions;
        }

        /**
         * Gets the dataflow name passed to the function.
         *
         * @return the dataflow name
         */
        @JsonProperty("dataflow_name")
        @io.swagger.v3.oas.annotations.media.Schema(description = "Dataflow name passed to the function.")
        public String getDataflowName() { return dataflowName; }

        /**
         * Sets the dataflow name passed to the function.
         *
         * @param dataflowName the dataflow name
         */
        public void setDataflowName(String dataflowName) { this.dataflowName = dataflowName; }

        /**
         * Gets whether delta loads should ignore the partition list and only use partitions for initial loads.
         *
         * @return the delta-single-trigger flag
         */
        @JsonProperty("delta_single_trigger")
        @io.swagger.v3.oas.annotations.media.Schema(description = "When true, ignore partitions for delta loads and use them only for initial loads.")
        public Boolean getDeltaSingleTrigger() { return deltaSingleTrigger; }

        /**
         * Sets whether delta loads should ignore the partition list and only use partitions for initial loads.
         *
         * @param deltaSingleTrigger the delta-single-trigger flag
         */
        public void setDeltaSingleTrigger(Boolean deltaSingleTrigger) { this.deltaSingleTrigger = deltaSingleTrigger; }

        /**
         * Get the list of partitions to generate trigger messages for
         * @return list of partitions
         */
        @io.swagger.v3.oas.annotations.media.Schema(description = "Partition numbers passed to the function for this dataflow.")
        public List<Integer> getPartitions() { return partitions; }
        /**
         * Sets the partition list used for the dataflow trigger.
         *
         * @param partitions the partition numbers
         */
        public void setPartitions(List<Integer> partitions) { this.partitions = partitions; }

        /**
         * Returns a readable description of the dataflow trigger.
         *
         * @return the dataflow description
         */
        @Override
        public String toString() { return "Dataflow: " + dataflowName; }

        @Override
        public int hashCode() { return 0; }

        @Override
        public boolean equals(Object o) {
            if (o == null) {
                return false;
            } else if (o instanceof Dataflow t) {
                return Objects.equals(this.dataflowName, t.dataflowName) &&
                    Objects.equals(this.deltaSingleTrigger, t.deltaSingleTrigger) && 
                    AvroUtils.isEqual(this.partitions, t.partitions);
            } else {
                return false;
            }
        }
    }
}
