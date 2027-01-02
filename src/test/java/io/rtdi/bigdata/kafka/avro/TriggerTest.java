package io.rtdi.bigdata.kafka.avro;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DayOfWeek;
import java.util.Arrays;

import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.rtdi.bigdata.kafka.avro.objects.Trigger;
import io.rtdi.bigdata.kafka.avro.objects.Trigger.EventSet;

/**
 * Test all operations around Trigger documents
 */
public class TriggerTest {

	/**
	 * Constructor for the test class
	 */
	public TriggerTest() {
	}

	/**
	 * Prepares the test environment before any tests are run.
	 * @throws Exception if something goes wrong
	 */
	@BeforeAll
	public static void setUp() throws Exception {
	}

	/**
	 * Tears down the test environment after all tests are run.
	 * @throws Exception if something goes wrong
	 */
	@AfterAll
	public static void tearDown() throws Exception {
	}

	/**
	 * Run the tests.
	 */
	@Test
	public void test() {
		try {
			Trigger trigger = new Trigger("function1", "queue1");
			EventSet e = trigger.addEventSet();
			e.addSchedule(Arrays.asList(DayOfWeek.MONDAY, DayOfWeek.WEDNESDAY), Arrays.asList(6, 18), Arrays.asList(0, 30), Arrays.asList(1,2,3,4,5,6,7,8,9,10), Arrays.asList(1,4,7,10), true);
			e.addDataflowEvent("previousFunction", "PreviousDF");
			e.addDataflow("thisDF", false, Arrays.asList(0,1,2));
			e.addCommitEvent("Schema1");


			String json = trigger.toRecordJson();
			Trigger trigger2 = Trigger.fromRecordJson(json);

			Path path = Path.of("src/test/resources", "trigger_values.json");
			Files.writeString(path, json);

			assertEquals(trigger2, trigger);

			ObjectMapper om = new ObjectMapper();

			JsonNode json_tree = om.readTree(json);
			path = Path.of("src/test/resources/expected", "trigger_values.json");
			JsonNode expected_tree = om.readTree(path.toFile());
			assertEquals(expected_tree, json_tree, "The built object is different from the expected object");

			// Write the avro record to an avro file
			path = Path.of("src/test/resources", "trigger_values.avro");
			try (DataFileWriter<GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>(trigger.getSchema()))) {
				writer.create(trigger.getSchema(), path.toFile());
				writer.append(trigger);
			}
			try (DataFileReader<GenericRecord> reader = new DataFileReader<>(path.toFile(), new GenericDatumReader<>())) {
				assertEquals(trigger.getSchema(), reader.getSchema());
				GenericRecord record = reader.next();
				assertEquals(0, GenericData.get().compare(trigger, record, trigger.getSchema()));
				assertFalse(reader.hasNext());
				Trigger trigger3 = Trigger.fromRecord(record);
				assertEquals(trigger, trigger3);
			}
		} catch (Exception e) {
			e.printStackTrace();
			fail(e.getMessage());
		}
	}

}
