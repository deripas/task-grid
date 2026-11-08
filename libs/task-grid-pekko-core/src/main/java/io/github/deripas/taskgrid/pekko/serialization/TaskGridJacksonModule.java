package io.github.deripas.taskgrid.pekko.serialization;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.deser.std.StdScalarDeserializer;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.ser.std.StdScalarSerializer;
import io.github.deripas.taskgrid.task.Blob;
import io.github.deripas.taskgrid.task.ClientId;
import io.github.deripas.taskgrid.task.ClientTaskId;
import io.github.deripas.taskgrid.task.ConsumerId;
import io.github.deripas.taskgrid.task.TaskId;

import java.io.IOException;
import java.util.function.Function;

/**
 * Jackson for the types of task-grid-core, which know nothing of Jackson: mix-ins and serializers instead of
 * annotations. Registered in {@code pekko.serialization.jackson.jackson-modules} (reference.conf).
 * <p>
 * Part of the journal format: names of the subtypes are not renamed; ids are plain strings.
 */
public final class TaskGridJacksonModule extends SimpleModule {
    public TaskGridJacksonModule() {
        super("task-grid");
        setMixInAnnotation(Blob.class, BlobMixIn.class);
        string(TaskId.class, TaskId::value, TaskId::new);
        string(ClientId.class, ClientId::value, ClientId::new);
        string(ClientTaskId.class, ClientTaskId::value, ClientTaskId::new);
        string(ConsumerId.class, ConsumerId::value, ConsumerId::new);
    }

    /**
     * A wrapper of a string as the string itself.
     */
    private <T> void string(
        Class<T> type,
        Function<T, String> value,
        Function<String, T> wrap
    ) {
        addSerializer(type, new StdScalarSerializer<>(type) {
            @Override
            public void serialize(
                T id,
                JsonGenerator generator,
                SerializerProvider provider
            ) throws IOException {
                generator.writeString(value.apply(id));
            }
        });
        addDeserializer(type, new StdScalarDeserializer<>(type) {
            @Override
            public T deserialize(JsonParser parser, DeserializationContext context) throws IOException {
                return wrap.apply(parser.getValueAsString());
            }
        });
    }

    @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
    @JsonSubTypes({
        @JsonSubTypes.Type(value = Blob.Inline.class, name = "inline"),
        @JsonSubTypes.Type(value = Blob.Ref.class, name = "ref")
    })
    private interface BlobMixIn {
    }
}
