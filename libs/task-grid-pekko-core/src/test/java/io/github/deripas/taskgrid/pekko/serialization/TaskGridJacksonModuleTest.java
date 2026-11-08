package io.github.deripas.taskgrid.pekko.serialization;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.ClientId;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.ConsumerId;
import io.github.deripas.taskgrid.task.Request;
import io.github.deripas.taskgrid.task.RequestId;
import io.github.deripas.taskgrid.task.Task;
import io.github.deripas.taskgrid.task.TaskId;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TaskGridJacksonModuleTest {
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new TaskGridJacksonModule());

    @Test
    void idsAreStringsInTheJournal() throws Exception {
        final Task task = new Task(new TaskId("abc"), Blob.of(new byte[]{1}), Map.of("kind", "fetch"));
        final RequestId id = new RequestId(new ClientId("pagenator"), new ConsumerId("0"), new ClientTaskId("r-1"));
        final Request request = new Request(id, Map.of("reply-to", "q"));

        final JsonNode taskJson = mapper.readTree(mapper.writeValueAsBytes(task));
        final JsonNode requestJson = mapper.readTree(mapper.writeValueAsBytes(request));

        assertEquals("abc", taskJson.get("id").textValue());
        assertEquals("pagenator", requestJson.get("id").get("client").textValue());
        assertEquals("0", requestJson.get("id").get("consumer").textValue());
        assertEquals("r-1", requestJson.get("id").get("id").textValue());
        assertEquals(task.id(), mapper.readValue(mapper.writeValueAsBytes(task), Task.class).id());
        assertEquals(request, mapper.readValue(mapper.writeValueAsBytes(request), Request.class));
    }
}
